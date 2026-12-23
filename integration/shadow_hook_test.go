//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	htcondor "github.com/htcondor/golang-htcondor"
)

// TestShadowHookAnnotatesJobs runs pelican-man and pelican-shadow-hook in a
// mini pool with a startd that advertises PelicanClientLocation. A stand-in
// https federation serves discovery, the director (origin and object
// endpoints), an origin that answers HEAD with a crc32c Digest, and a separate
// cache that accepts prestage requests and reports a different checksum.
//
//   - Job 1 sees PelicanPreferredCaches, PelicanCachePins and
//     PelicanExpectedChecksums in its job ad; the director saw the EP's
//     location; the cache got a prestage. The cache's differing checksum is
//     counted but does not hold the job, because the cache list ends in "+".
//   - Job 2 runs after the origin stops answering and the checksum TTL has
//     passed: no PelicanExpectedChecksums.
//   - Job 3 runs with pelican-man stopped.
func TestShadowHookAnnotatesJobs(t *testing.T) {
	if runtime.GOOS == "darwin" {
		t.Skip("trusts the stand-in federation through SSL_CERT_FILE, which Go ignores on macOS")
	}
	requireCondorMaster(t)
	if os.Geteuid() == 0 {
		t.Skip("submits as the invoking user; HTCondor refuses jobs from root")
	}

	const originDigest = "crc32c=0a1b2c3d"
	var originBroken atomic.Bool
	var prestages, objectLookups atomic.Int64
	var hintMu sync.Mutex
	var hints []string

	cache := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/pelican/api/v1.0/prestage":
			prestages.Add(1)
			w.Header().Set("Content-Type", "text/plain")
			_, _ = fmt.Fprint(w, "status: queued\nsuccess: ok\n")
		case r.Method == http.MethodHead:
			w.Header().Set("Digest", "crc32c=ffffffff")
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(cache.Close)

	var fed *httptest.Server
	fed = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		const originPrefix = "/director/api/v1.0/director/origin"
		const objectPrefix = "/director/api/v1.0/director/object"
		switch {
		case r.URL.Path == "/.well-known/pelican-configuration":
			_ = json.NewEncoder(w).Encode(map[string]string{"director_endpoint": fed.URL + "/director"})
		case strings.HasPrefix(r.URL.Path, originPrefix):
			origin := fed.URL + "/origin" + strings.TrimPrefix(r.URL.Path, originPrefix)
			w.Header().Set("X-Pelican-Namespace", "namespace=/test, require-token=false")
			w.Header().Set("Link", "<"+origin+">; rel=\"duplicate\"; pri=1; depth=1")
			w.Header().Set("Location", origin+"?"+r.URL.RawQuery)
			w.WriteHeader(http.StatusTemporaryRedirect)
		case strings.HasPrefix(r.URL.Path, objectPrefix):
			objectLookups.Add(1)
			hint := r.Header.Get("X-Pelican-Client-Location")
			hintMu.Lock()
			hints = append(hints, hint)
			hintMu.Unlock()
			target := cache.URL + strings.TrimPrefix(r.URL.Path, objectPrefix)
			w.Header().Set("X-Pelican-Namespace", "namespace=/test, require-token=false")
			w.Header().Set("Link", "<"+target+">; rel=\"duplicate\"; pri=1; depth=1")
			w.Header().Set("Location", target)
			w.Header().Set("X-Pelican-Client-Location-Applied", hint)
			w.WriteHeader(http.StatusTemporaryRedirect)
			if r.Header.Get("X-Pelican-Debug") == "true" {
				_ = json.NewEncoder(w).Encode(map[string]any{"clientInfo": map[string]any{"locationHint": hint}})
			}
		case strings.HasPrefix(r.URL.Path, "/origin/"):
			if originBroken.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.Header().Set("Digest", originDigest)
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(fed.Close)
	// httptest servers share one certificate.
	caFile := filepath.Join(t.TempDir(), "fed-ca.pem")
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: fed.Certificate().Raw}), 0o644); err != nil {
		t.Fatalf("write CA file: %v", err)
	}
	t.Setenv("SSL_CERT_FILE", caFile)

	rootDir := t.TempDir()
	socketDir, err := os.MkdirTemp("/tmp", "shook_")
	if err != nil {
		t.Fatalf("socket dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(socketDir) })
	for _, dir := range []string{"log", "spool", "execute", "run", "lock"} {
		if err := os.MkdirAll(filepath.Join(rootDir, dir), 0o755); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
	}

	managerPath, err := buildPelicanBinary(t, rootDir)
	if err != nil {
		t.Fatalf("build pelican-man: %v", err)
	}
	hookPath := filepath.Join(rootDir, "pelican-shadow-hook")
	build := exec.Command("go", "build", "-o", hookPath, "./cmd/pelican-shadow-hook")
	build.Dir = moduleRoot(t)
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build pelican-shadow-hook: %v\n%s", err, out)
	}
	pluginPath := filepath.Join(rootDir, "osdf_plugin")
	plugin := "#!/bin/sh\n" +
		"if [ \"$1\" = \"-classad\" ]; then\n" +
		"  printf 'MultipleFileSupport = false\\nPluginVersion = \"0.1\"\\nPluginType = \"FileTransfer\"\\nSupportedMethods = \"osdf\"\\n'\n" +
		"  exit 0\n" +
		"fi\n" +
		"echo data > \"$2\"\n"
	if err := os.WriteFile(pluginPath, []byte(plugin), 0o755); err != nil {
		t.Fatalf("write plugin: %v", err)
	}
	jobScript := filepath.Join(rootDir, "copy_ad.sh")
	if err := os.WriteFile(jobScript, []byte("#!/bin/sh\ncp \"$_CONDOR_JOB_AD\" jobad.out\n"), 0o755); err != nil {
		t.Fatalf("write job script: %v", err)
	}

	hookSocket := filepath.Join(socketDir, "hook.sock")
	configPath := filepath.Join(rootDir, "condor_config")
	overrides := map[string]string{
		"PELICAN_MANAGER":                         managerPath,
		"DAEMON_LIST":                             "MASTER, COLLECTOR, SHARED_PORT, NEGOTIATOR, SCHEDD, STARTD, PELICAN_MANAGER",
		"PELICAN_MANAGER_ENFORCEMENT_MODE":        "observing",
		"PELICAN_MANAGER_SANDBOX_VALIDATION":      "off",
		"PELICAN_MANAGER_OSDF_DISCOVERY_URL":      fed.URL,
		"PELICAN_MANAGER_HOOK_SOCKET":             hookSocket,
		"PELICAN_MANAGER_HOOK_REQUEST_RATE":       "20",
		"PELICAN_MANAGER_HOOK_TIME_BUDGET":        "20s",
		"PELICAN_MANAGER_HOOK_CHECKSUM_TTL":       "5s",
		"PELICAN_MANAGER_ADVERTISE_INTERVAL":      "2s",
		"SHADOW_JOB_HOOK_KEYWORD":                 "PELICAN",
		"PELICAN_HOOK_SHADOW_PREPARE_JOB":         hookPath,
		"PELICAN_HOOK_SHADOW_PREPARE_JOB_ARGS":    "-socket " + hookSocket + " -timeout 30s",
		"PELICAN_HOOK_SHADOW_PREPARE_JOB_TIMEOUT": "45",
		"PelicanClientLocation":                   `"lat=43.07,long=-89.4"`,
		"STARTD_ATTRS":                            "$(STARTD_ATTRS) PelicanClientLocation",
		"SYSTEM_JOB_MACHINE_ATTRS":                "PelicanClientLocation PelicanLocalCaches PelicanLocalCachePins",
		"FILETRANSFER_PLUGINS":                    pluginPath,
		"SHADOW_DEBUG":                            "D_FULLDEBUG",
	}
	if err := writeMiniCondorConfig(configPath, rootDir, socketDir,
		filepath.Join(rootDir, "pelican_state.json"), filepath.Join(rootDir, "job_mirror.json"), t, overrides); err != nil {
		t.Fatalf("write condor config: %v", err)
	}
	t.Setenv("CONDOR_CONFIG", configPath)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	condorCmd, err := startCondorMaster(ctx, configPath, rootDir)
	if err != nil {
		t.Fatalf("start condor_master: %v", err)
	}
	t.Cleanup(func() { stopCondorMaster(condorCmd, t) })
	if err := waitForCondor(rootDir, 90*time.Second, t); err != nil {
		printHTCondorLogs(rootDir, t)
		t.Fatalf("condor readiness: %v", err)
	}
	scheddAddr, err := getScheddAddress(rootDir, 30*time.Second)
	if err != nil {
		printHTCondorLogs(rootDir, t)
		t.Fatalf("schedd address: %v", err)
	}
	managerLog := filepath.Join(rootDir, "log", "PelicanManagerLog")
	if err := waitForSocket(hookSocket, 60*time.Second); err != nil {
		printHTCondorLogs(rootDir, t)
		dumpLog(t, managerLog)
		t.Fatalf("hook socket never appeared: %v", err)
	}
	schedd := htcondor.NewSchedd("integration_schedd", scheddAddr)
	const input = "osdf:///test/input/a.txt"

	// --- job 1: annotated --------------------------------------------------
	ad := runHookJob(t, ctx, schedd, rootDir, "job1", jobScript, input)
	if v := adString(ad, "MachineAttrPelicanClientLocation0"); v != "lat=43.07,long=-89.4" {
		t.Errorf("MachineAttrPelicanClientLocation0 = %q", v)
	}
	if v := adString(ad, "PelicanHookStatus"); v != "ok" {
		t.Errorf("PelicanHookStatus = %q (%s)", v, adString(ad, "PelicanHookMessage"))
	}
	cacheHostPort := strings.TrimPrefix(cache.URL, "https://")
	if v := adString(ad, "PelicanPreferredCaches"); v != cache.URL+", +" {
		t.Errorf("PelicanPreferredCaches = %q, want %q", v, cache.URL+", +")
	}
	if v := adString(ad, "PelicanCachePins"); !strings.HasPrefix(v, cacheHostPort+"=sha256/") {
		t.Errorf("PelicanCachePins = %q", v)
	}
	if v := adString(ad, "PelicanExpectedChecksums"); v != input+"=crc32c:0a1b2c3d" {
		t.Errorf("PelicanExpectedChecksums = %q", v)
	}
	if v, _ := ad.EvaluateAttrInt("PelicanHookCacheMismatches"); v != 1 {
		t.Errorf("PelicanHookCacheMismatches = %d, want 1", v)
	}
	if _, ok := ad.EvaluateAttrInt("HookStatusCode"); ok {
		t.Errorf("HookStatusCode set on an advisory cache list")
	}
	if prestages.Load() == 0 {
		t.Errorf("the cache got no prestage request")
	}
	hintMu.Lock()
	seen := append([]string(nil), hints...)
	hintMu.Unlock()
	if len(seen) == 0 || seen[0] != "lat=43.07,long=-89.4" {
		t.Errorf("director saw hints %q", seen)
	}

	// --- job 2: stale checksum is not emitted -------------------------------
	originBroken.Store(true)
	time.Sleep(6 * time.Second)
	ad = runHookJob(t, ctx, schedd, rootDir, "job2", jobScript, input)
	if v, ok := ad.EvaluateAttrString("PelicanExpectedChecksums"); ok {
		t.Errorf("PelicanExpectedChecksums = %q after the origin stopped answering and the TTL passed", v)
	}
	if v := adString(ad, "PelicanPreferredCaches"); v != cache.URL+", +" {
		t.Errorf("job2 PelicanPreferredCaches = %q", v)
	}

	// --- job 3: pelican-man stopped ----------------------------------------
	if out, err := exec.CommandContext(ctx, "condor_off", "-daemon", "PELICAN_MANAGER").CombinedOutput(); err != nil {
		t.Fatalf("condor_off: %v\n%s", err, out)
	}
	deadline := time.Now().Add(60 * time.Second)
	for {
		conn, err := net.DialTimeout("unix", hookSocket, time.Second)
		if err != nil {
			break
		}
		_ = conn.Close()
		if time.Now().After(deadline) {
			dumpLog(t, managerLog)
			t.Fatal("pelican-man did not stop")
		}
		time.Sleep(time.Second)
	}
	ad = runHookJob(t, ctx, schedd, rootDir, "job3", jobScript, input)
	if v := adString(ad, "PelicanHookStatus"); v != "unavailable" {
		t.Errorf("with pelican-man stopped, PelicanHookStatus = %q", v)
	}
	for _, attr := range []string{"PelicanPreferredCaches", "PelicanCachePins", "PelicanExpectedChecksums"} {
		if _, ok := ad.Lookup(attr); ok {
			t.Errorf("with pelican-man stopped, %s is set", attr)
		}
	}
}

// runHookJob submits a job that copies its job ad to its output, waits for
// the job to finish, and returns that ad.
func runHookJob(t *testing.T, ctx context.Context, schedd *htcondor.Schedd, rootDir, name, script, input string) *classad.ClassAd {
	t.Helper()
	dir := filepath.Join(rootDir, name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	submit := fmt.Sprintf("executable = %s\n"+
		"initialdir = %s\n"+
		"transfer_input_files = %s\n"+
		"transfer_output_files = jobad.out\n"+
		"should_transfer_files = YES\n"+
		"when_to_transfer_output = ON_EXIT\n"+
		"log = job.log\n"+
		"queue\n", script, dir, input)
	sctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	clusterStr, err := schedd.Submit(sctx, submit)
	cancel()
	if err != nil {
		printHTCondorLogs(rootDir, t)
		t.Fatalf("submit %s: %v", name, err)
	}
	var cluster int64
	if _, err := fmt.Sscanf(clusterStr, "%d", &cluster); err != nil {
		t.Fatalf("cluster id %q: %v", clusterStr, err)
	}
	out := filepath.Join(dir, "jobad.out")
	deadline := time.Now().Add(180 * time.Second)
	for {
		if data, err := os.ReadFile(out); err == nil && len(data) > 0 {
			ad, err := classad.ParseOld(string(data))
			if err != nil {
				t.Fatalf("%s: parse job ad: %v", name, err)
			}
			return ad
		}
		if st, reason := jobStatus(t, ctx, schedd, cluster); st == 5 {
			printHTCondorLogs(rootDir, t)
			t.Fatalf("%s (job %d) held: %s", name, cluster, reason)
		}
		if time.Now().After(deadline) {
			printHTCondorLogs(rootDir, t)
			dumpLog(t, filepath.Join(rootDir, "log", "PelicanManagerLog"))
			t.Fatalf("%s (job %d) produced no job ad", name, cluster)
		}
		time.Sleep(time.Second)
	}
}

func adString(ad *classad.ClassAd, attr string) string {
	v, _ := ad.EvaluateAttrString(attr)
	return v
}
