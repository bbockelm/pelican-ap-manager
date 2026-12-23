//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	htcondor "github.com/htcondor/golang-htcondor"
)

// TestSandboxValidationHoldsMissingInput runs pelican-man under a real
// condor_master against a stand-in https federation (discovery, director,
// origin and cache in one httptest server, reached through
// PELICAN_MANAGER_OSDF_DISCOVERY_URL and trusted through SSL_CERT_FILE). Two
// idle jobs: one whose osdf:// input does not exist, one whose input exists at
// the origin. The cache answers 404 for everything. No startd, so neither job
// can run.
//
// Observing mode must report the missing input (two 404s at least
// PELICAN_MANAGER_SANDBOX_CONFIRM_DELAY apart) and leave both jobs idle;
// after a reconfigure to enforcing mode the job with the missing input is held
// with a reason naming the URL, and the other stays idle.
func TestSandboxValidationHoldsMissingInput(t *testing.T) {
	if runtime.GOOS == "darwin" {
		t.Skip("trusts the stand-in federation through SSL_CERT_FILE, which Go ignores on macOS")
	}
	requireCondorMaster(t)
	if os.Geteuid() == 0 {
		t.Skip("submits as the invoking user; HTCondor refuses jobs from root")
	}

	var objectReads, cacheReads atomic.Int64
	var fed *httptest.Server
	fed = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/.well-known/pelican-configuration":
			_ = json.NewEncoder(w).Encode(map[string]string{"director_endpoint": fed.URL + "/director"})
		case strings.HasPrefix(r.URL.Path, "/director/api/v1.0/director/origin/"):
			origin := fed.URL + "/origin" + strings.TrimPrefix(r.URL.Path, "/director/api/v1.0/director/origin")
			w.Header().Set("X-Pelican-Namespace", "namespace=/test, require-token=false")
			w.Header().Set("Link", "<"+origin+">; rel=\"duplicate\"; pri=1; depth=1")
			w.Header().Set("Location", origin+"?"+r.URL.RawQuery)
			w.WriteHeader(http.StatusTemporaryRedirect)
		case strings.HasPrefix(r.URL.Path, "/director/"):
			// Object endpoint or bare path: a cache.
			w.Header().Set("X-Pelican-Namespace", "namespace=/test, require-token=false")
			w.Header().Set("Location", fed.URL+"/cache"+strings.TrimPrefix(r.URL.Path, "/director"))
			w.WriteHeader(http.StatusTemporaryRedirect)
		case strings.HasPrefix(r.URL.Path, "/cache/"):
			cacheReads.Add(1)
			w.WriteHeader(http.StatusNotFound)
		case strings.HasPrefix(r.URL.Path, "/origin/"):
			objectReads.Add(1)
			if strings.HasSuffix(r.URL.Path, "/missing.txt") {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte("x"))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(fed.Close)
	caFile := filepath.Join(t.TempDir(), "fed-ca.pem")
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: fed.Certificate().Raw}), 0o644); err != nil {
		t.Fatalf("write CA file: %v", err)
	}
	// condor_master passes its environment to pelican-man.
	t.Setenv("SSL_CERT_FILE", caFile)

	rootDir := t.TempDir()
	socketDir, err := os.MkdirTemp("/tmp", "pelsbv_")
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
	configPath := filepath.Join(rootDir, "condor_config")
	overrides := map[string]string{
		"PELICAN_MANAGER": managerPath,
		// No startd: the jobs must stay idle for the checker to look at them.
		"DAEMON_LIST":                          "MASTER, COLLECTOR, SHARED_PORT, NEGOTIATOR, SCHEDD, PELICAN_MANAGER",
		"PELICAN_MANAGER_ENFORCEMENT_MODE":     "observing",
		"PELICAN_MANAGER_SANDBOX_VALIDATION":   "observing",
		"PELICAN_MANAGER_OSDF_DISCOVERY_URL":   fed.URL,
		"PELICAN_MANAGER_SANDBOX_REQUEST_RATE": "20",
		// A missing object is held after two 404s at least this far apart.
		"PELICAN_MANAGER_SANDBOX_CONFIRM_DELAY": "3s",
		"PELICAN_MANAGER_ADVERTISE_INTERVAL":    "2s",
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
	if err := waitForLogFile(managerLog, 60*time.Second); err != nil {
		printHTCondorLogs(rootDir, t)
		t.Fatalf("pelican-man did not start: %v", err)
	}

	schedd := htcondor.NewSchedd("integration_schedd", scheddAddr)
	missing := submitURLJob(t, ctx, schedd, rootDir, "osdf:///test/missing.txt")
	present := submitURLJob(t, ctx, schedd, rootDir, "osdf:///test/present.txt")
	t.Logf("missing-input job %d, present-input job %d", missing, present)

	// --- observing: reported, not held ---------------------------------------
	if err := waitForLogLine(managerLog, fmt.Sprintf("would hold job %d.0", missing), 120*time.Second); err != nil {
		dumpLog(t, managerLog)
		t.Fatalf("observing mode never reported the missing input: %v", err)
	}
	if log := readFileString(t, managerLog); strings.Contains(log, fmt.Sprintf("would hold job %d.0", present)) {
		t.Errorf("observing mode would hold the job whose input exists")
	}
	// Give an erroneous hold a few cycles to happen before asserting it did not.
	time.Sleep(5 * time.Second)
	for _, cluster := range []int64{missing, present} {
		if st, reason := jobStatus(t, ctx, schedd, cluster); st != 1 {
			t.Fatalf("observing mode: job %d status %d (%s), want idle", cluster, st, reason)
		}
	}
	if objectReads.Load() == 0 {
		t.Fatal("the stand-in origin was never read")
	}

	// --- enforcing: held ----------------------------------------------------
	if err := appendConfigOverride(configPath, "PELICAN_MANAGER_SANDBOX_VALIDATION", "enforcing"); err != nil {
		t.Fatalf("append config: %v", err)
	}
	if out, err := exec.CommandContext(ctx, "condor_reconfig").CombinedOutput(); err != nil {
		t.Fatalf("condor_reconfig: %v\n%s", err, out)
	}

	deadline := time.Now().Add(120 * time.Second)
	var st int64
	var reason string
	for time.Now().Before(deadline) {
		st, reason = jobStatus(t, ctx, schedd, missing)
		if st == 5 {
			break
		}
		time.Sleep(time.Second)
	}
	if st != 5 {
		dumpLog(t, managerLog)
		t.Fatalf("enforcing mode: missing-input job status %d, want held", st)
	}
	if !strings.Contains(reason, "pelican-man: input osdf:///test/missing.txt does not exist (no origin had it at ") || !strings.Contains(reason, " or at ") {
		t.Errorf("HoldReason = %q", reason)
	}
	if st, reason := jobStatus(t, ctx, schedd, present); st != 1 {
		t.Errorf("enforcing mode: present-input job status %d (%s), want idle", st, reason)
	}
	if n := cacheReads.Load(); n != 0 {
		t.Errorf("the stand-in cache was read %d times; only origins may be consulted", n)
	}

	// The summary ad reports the hold.
	infoPath := filepath.Join(rootDir, "spool", "pelican_info.json")
	deadline = time.Now().Add(30 * time.Second)
	for {
		if held := infoHeldTotal(infoPath); held >= 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("PelicanSandboxValidation ad in %s never reported a hold", infoPath)
		}
		time.Sleep(time.Second)
	}
}

// submitURLJob submits one job with a single URL input.
func submitURLJob(t *testing.T, ctx context.Context, schedd *htcondor.Schedd, workDir, inputURL string) int64 {
	t.Helper()
	submit := fmt.Sprintf("executable = /bin/true\n"+
		"initialdir = %s\n"+
		"transfer_input_files = %s\n"+
		"should_transfer_files = YES\n"+
		"when_to_transfer_output = ON_EXIT\n"+
		"transfer_executable = False\n"+
		"queue\n", workDir, inputURL)
	sctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	clusterStr, err := schedd.Submit(sctx, submit)
	if err != nil {
		printHTCondorLogs(workDir, t)
		t.Fatalf("submit %s: %v", inputURL, err)
	}
	var cluster int64
	if _, err := fmt.Sscanf(clusterStr, "%d", &cluster); err != nil {
		t.Fatalf("cluster id %q: %v", clusterStr, err)
	}
	return cluster
}

// jobStatus returns a job's JobStatus and HoldReason.
func jobStatus(t *testing.T, ctx context.Context, schedd *htcondor.Schedd, cluster int64) (int64, string) {
	t.Helper()
	qctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	ads, err := schedd.Query(qctx, fmt.Sprintf("ClusterId == %d", cluster), []string{"JobStatus", "HoldReason"})
	if err != nil || len(ads) == 0 {
		return -1, fmt.Sprint(err)
	}
	st, _ := ads[0].EvaluateAttrInt("JobStatus")
	reason, _ := ads[0].EvaluateAttrString("HoldReason")
	return st, reason
}

// infoHeldTotal reads ValidationHeldTotal from the info file's
// PelicanSandboxValidation ad, or -1.
func infoHeldTotal(path string) int64 {
	data, err := os.ReadFile(path)
	if err != nil {
		return -1
	}
	var ads []map[string]any
	if json.Unmarshal(data, &ads) != nil {
		return -1
	}
	for _, ad := range ads {
		if ad["MyType"] == "PelicanSandboxValidation" {
			if v, ok := ad["ValidationHeldTotal"].(float64); ok {
				return int64(v)
			}
		}
	}
	return -1
}
