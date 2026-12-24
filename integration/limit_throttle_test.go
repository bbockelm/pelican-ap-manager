//go:build integration

package integration

import (
	"context"
	"fmt"
	"math"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	htcondor "github.com/htcondor/golang-htcondor"
)

// Throttle scenario parameters. The window is long relative to the
// observation so the bound is tight: two tokens at the start, one more every
// 30 seconds.
const (
	throttleRate      = 2
	throttleWindow    = 60 * time.Second
	throttleJobs      = 10
	throttleSlots     = 8
	throttleObserve   = 90 * time.Second
	throttleSiteValue = "SITE_A"
)

// TestStaticLimitThrottlesStarts runs jobs against each kind of static rule and
// checks that the schedd actually holds them back: no more jobs start in the
// observation period than the rule's token bucket allows, the starts are
// spaced, and the schedd's own counters show skipped jobs.
//
// The pool is configured the way an OSPool access point is: the startd
// advertises GLIDEIN_ResourceName, the schedd copies it into job ads with
// SYSTEM_JOB_MACHINE_ATTRS, and PELICAN_MANAGER_SITE_ATTRIBUTE names the
// job-ad copy, as the shipped configuration does.
//
// Every create-or-renew of a startup limit refills its token bucket in some
// schedds. pelican-man rewrites a limit only when its rule changes or its
// lease is due, so with the lease taken from STARTUP_LIMIT_MAX_EXPIRATION no
// rewrite happens during the observation, though the daemon reconciles every
// few seconds. The test checks that the limit's expiry did not move.
func TestStaticLimitThrottlesStarts(t *testing.T) {
	requireCondorMaster(t)
	if os.Geteuid() == 0 {
		t.Skip("HTCondor refuses job submission from root")
	}

	me, err := user.Current()
	if err != nil {
		t.Fatalf("current user: %v", err)
	}

	scenarios := []struct {
		name      string
		rule      string
		limitName string
		// inputs, when set, are transfer_input_files URLs for every job.
		inputs string
		// monitoring adds a site rule no machine can match and checks how it
		// is reported.
		monitoring bool
	}{
		{
			name: "site",
			// Lower case: the site comparison is case-insensitive.
			rule:       fmt.Sprintf("site=%s rate=%d window=%s", strings.ToLower(throttleSiteValue), throttleRate, throttleWindow),
			limitName:  "pelican_static_throttled",
			monitoring: true,
		},
		{
			name:      "user",
			rule:      fmt.Sprintf("user=%s rate=%d window=%s", me.Username, throttleRate, throttleWindow),
			limitName: "pelican_static_throttled",
		},
		{
			name:      "sources",
			rule:      fmt.Sprintf("sources=osdf:///ospool/ligo rate=%d window=%s", throttleRate, throttleWindow),
			limitName: "pelican_static_throttled",
			// The first URL is outside the rule's prefix; the second is the
			// same namespace spelled as a pelican:// URL against the OSDF
			// federation.
			inputs: "osdf:///ospool/other/data/a.txt, pelican://osg-htc.org/ospool/ligo/data/b.txt",
		},
	}

	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			rules := map[string]string{
				"PELICAN_MANAGER_RATE_RULES":          "throttled",
				"PELICAN_MANAGER_RATE_RULE_THROTTLED": sc.rule,
			}
			if sc.monitoring {
				rules["PELICAN_MANAGER_RATE_RULES"] = "throttled, nowhere"
				rules["PELICAN_MANAGER_RATE_RULE_NOWHERE"] = "site=NOWHERE rate=1"
			}
			pool := startThrottlePool(t, rules)

			limit := waitForLiveLimit(t, pool, sc.limitName)
			t.Logf("installed limit %s: rate=%d/%ds expression=%s", limit.Name, limit.RateCount, limit.RateWindow, limit.Expression)
			if sc.monitoring {
				assertLimitMonitoring(t, pool, limit)
			}

			submitted := time.Now()
			cluster := submitThrottleJobs(t, pool, sc.inputs)
			starts := observeStarts(t, pool, cluster, submitted)

			assertThrottled(t, pool, limit, starts)
		})
	}
}

// throttlePool is a running mini pool plus a pelican-man started by the test.
type throttlePool struct {
	rootDir       string
	configPath    string
	scheddAddr    string
	collectorAddr string
	managerBin    string
	managerLog    string
}

// startThrottlePool brings up a pool with throttleSlots slots advertising
// GLIDEIN_ResourceName, then starts pelican-man once the schedd is reachable
// so its first advertise cycle installs the rules.
func startThrottlePool(t *testing.T, rules map[string]string) *throttlePool {
	t.Helper()

	rootDir := t.TempDir()
	socketDir, err := os.MkdirTemp("/tmp", "pelthr_")
	if err != nil {
		t.Fatalf("socket dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(socketDir) })

	pluginPath := filepath.Join(rootDir, "fake_osdf_plugin")
	if err := os.WriteFile(pluginPath, []byte(fakeOSDFPlugin), 0o755); err != nil {
		t.Fatalf("write fake plugin: %v", err)
	}

	overrides := map[string]string{
		// Static slots, so one negotiation cycle can hand out throttleSlots
		// matches.
		"NUM_CPUS":                  fmt.Sprint(throttleSlots),
		"MEMORY":                    fmt.Sprint(throttleSlots * 512),
		"SLOT_TYPE_1":               "cpus=1",
		"SLOT_TYPE_1_PARTITIONABLE": "False",
		"NUM_SLOTS_TYPE_1":          fmt.Sprint(throttleSlots),
		// What an OSPool glidein advertises, and what an OSPool AP copies into
		// its job ads.
		"GLIDEIN_ResourceName":     fmt.Sprintf("%q", throttleSiteValue),
		"STARTD_ATTRS":             "$(STARTD_ATTRS) GLIDEIN_ResourceName",
		"SYSTEM_JOB_MACHINE_ATTRS": "GLIDEIN_ResourceName",
		// As shipped in packaging/99-pelican-manager.conf.
		"PELICAN_MANAGER_SITE_ATTRIBUTE":   "MachineAttrGLIDEIN_ResourceName0",
		"PELICAN_MANAGER_ENFORCEMENT_MODE": "observing",
		// The lease, and so the renewal at two thirds of it, comes from the
		// schedd's ceiling; the mini pool's own PELICAN_MANAGER_LIMIT_LEASE
		// is cleared.
		"STARTUP_LIMIT_MAX_EXPIRATION": "1800",
		"PELICAN_MANAGER_LIMIT_LEASE":  "",
		// Serves osdf:// and pelican:// inputs without a network.
		"FILETRANSFER_PLUGINS": pluginPath,
	}
	for k, v := range rules {
		overrides[k] = v
	}

	configPath := filepath.Join(rootDir, "condor_config")
	statePath := filepath.Join(rootDir, "pelican_state.json")
	mirrorPath := filepath.Join(rootDir, "job_mirror.json")
	if err := writeMiniCondorConfig(configPath, rootDir, socketDir, statePath, mirrorPath, t, overrides); err != nil {
		t.Fatalf("write condor config: %v", err)
	}
	t.Setenv("CONDOR_CONFIG", configPath)

	managerBin, err := buildPelicanBinary(t, rootDir)
	if err != nil {
		t.Fatalf("build pelican-man: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	condorCmd, err := startCondorMaster(ctx, configPath, rootDir)
	if err != nil {
		t.Fatalf("start condor_master: %v", err)
	}
	t.Cleanup(func() { stopCondorMaster(condorCmd, t) })

	if err := waitForCondor(rootDir, 90*time.Second, t); err != nil {
		printHTCondorLogs(rootDir, t)
		t.Fatalf("condor readiness: %v", err)
	}
	collectorAddr, err := discoverCollectorAddress(rootDir, 30*time.Second)
	if err != nil {
		printHTCondorLogs(rootDir, t)
		t.Fatalf("collector address: %v", err)
	}
	collectorHostPort := stripHostPort(collectorAddr)
	for _, macro := range []string{"COLLECTOR_HOST", "PELICAN_MANAGER_COLLECTOR_HOST"} {
		if err := appendConfigOverride(configPath, macro, collectorHostPort); err != nil {
			t.Fatalf("write %s override: %v", macro, err)
		}
	}
	scheddAddr, err := getScheddAddress(rootDir, 30*time.Second)
	if err != nil {
		printHTCondorLogs(rootDir, t)
		t.Fatalf("schedd address: %v", err)
	}

	pool := &throttlePool{
		rootDir:       rootDir,
		configPath:    configPath,
		scheddAddr:    scheddAddr,
		collectorAddr: collectorAddr,
		managerBin:    managerBin,
		managerLog:    filepath.Join(rootDir, "log", "PelicanManagerLog"),
	}
	waitForSiteSlots(t, pool)

	stdout, err := os.Create(filepath.Join(rootDir, "pelican-man.out"))
	if err != nil {
		t.Fatalf("pelican-man output file: %v", err)
	}
	t.Cleanup(func() { _ = stdout.Close() })

	pmCtx, pmCancel := context.WithCancel(ctx)
	pm := exec.CommandContext(pmCtx, managerBin)
	pm.Env = append(os.Environ(),
		"CONDOR_CONFIG="+configPath,
		"_CONDOR_DAEMON_NAME=PELICAN_MANAGER",
	)
	pm.Stdout = stdout
	pm.Stderr = stdout
	if err := pm.Start(); err != nil {
		pmCancel()
		t.Fatalf("start pelican-man: %v", err)
	}
	t.Cleanup(func() {
		pmCancel()
		_ = pm.Wait()
	})
	return pool
}

// fakeOSDFPlugin is a single-file transfer plugin that writes a placeholder for
// every osdf:// or pelican:// URL it is asked for.
const fakeOSDFPlugin = `#!/bin/sh
if [ "$1" = "-classad" ]; then
	echo 'MultipleFileSupport = false'
	echo 'PluginVersion = "0.1"'
	echo 'PluginType = "FileTransfer"'
	echo 'SupportedMethods = "osdf,pelican"'
	exit 0
fi
echo "placeholder for $1" > "$2"
`

// waitForSiteSlots waits until the collector holds every slot, each carrying
// the site attribute; otherwise the first negotiation cycle sees fewer slots
// and starts fewer jobs whether or not anything throttles them.
func waitForSiteSlots(t *testing.T, pool *throttlePool) {
	t.Helper()

	collector := htcondor.NewCollector(stripHostPort(pool.collectorAddr))
	constraint := fmt.Sprintf("GLIDEIN_ResourceName =?= %q", throttleSiteValue)
	deadline := time.Now().Add(60 * time.Second)
	seen := 0
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		ads, _, err := collector.QueryAdsWithOptions(ctx, htcondor.StartdAdType, constraint,
			&htcondor.QueryOptions{Limit: -1, Projection: []string{"Name", "GLIDEIN_ResourceName"}})
		cancel()
		if err == nil {
			seen = len(ads)
			if seen >= throttleSlots {
				return
			}
		}
		time.Sleep(time.Second)
	}
	printHTCondorLogs(pool.rootDir, t)
	t.Fatalf("collector shows %d slots with GLIDEIN_ResourceName = %q, want %d", seen, throttleSiteValue, throttleSlots)
}

// liveLimit returns the named limit if the schedd holds it and its lease has
// not passed. The schedd reaps expired limits lazily, so an entry in the
// listing is not proof the limit is in force.
func liveLimit(ctx context.Context, pool *throttlePool, name string) (*htcondor.StartupLimit, error) {
	schedd := htcondor.NewSchedd("integration_schedd", pool.scheddAddr)
	limits, err := schedd.QueryStartupLimits(ctx, "", "")
	if err != nil {
		return nil, err
	}
	for _, l := range limits {
		if l.Name == name && time.Until(time.Unix(l.ExpiresAt, 0)) > 0 {
			return l, nil
		}
	}
	return nil, nil
}

func waitForLiveLimit(t *testing.T, pool *throttlePool, name string) *htcondor.StartupLimit {
	t.Helper()

	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		l, err := liveLimit(ctx, pool, name)
		cancel()
		if err == nil && l != nil {
			return l
		}
		time.Sleep(time.Second)
	}
	dumpLog(t, pool.managerLog)
	printHTCondorLogs(pool.rootDir, t)
	t.Fatalf("limit %s was never in force in the schedd", name)
	return nil
}

// submitThrottleJobs queues throttleJobs short jobs in one cluster.
func submitThrottleJobs(t *testing.T, pool *throttlePool, inputs string) int64 {
	t.Helper()

	submitDir := filepath.Join(pool.rootDir, "submit")
	if err := os.MkdirAll(submitDir, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", submitDir, err)
	}
	transferInput := ""
	if inputs != "" {
		transferInput = "transfer_input_files = " + inputs + "\n"
	}
	submit := fmt.Sprintf(
		"executable = /bin/sleep\n"+
			"arguments = 5\n"+
			"transfer_executable = false\n"+
			"should_transfer_files = YES\n"+
			"when_to_transfer_output = ON_EXIT\n"+
			"%s"+
			"initialdir = %s\n"+
			"output = out.$(Process)\n"+
			"error = err.$(Process)\n"+
			"log = jobs.log\n"+
			"request_cpus = 1\n"+
			"request_memory = 64\n"+
			"request_disk = 1024\n"+
			"leave_in_queue = True\n"+
			"queue %d\n",
		transferInput, submitDir, throttleJobs)

	schedd := htcondor.NewSchedd("integration_schedd", pool.scheddAddr)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	clusterStr, err := schedd.Submit(ctx, submit)
	if err != nil {
		printHTCondorLogs(pool.rootDir, t)
		t.Fatalf("submit: %v", err)
	}
	var cluster int64
	if _, err := fmt.Sscanf(clusterStr, "%d", &cluster); err != nil {
		t.Fatalf("parse cluster id %q: %v", clusterStr, err)
	}
	return cluster
}

// jobStart is one job's first start, as the schedd recorded it.
type jobStart struct {
	proc int64
	at   time.Time
}

// observeStarts waits for the first job of the cluster to start, then for
// throttleObserve more, and returns every start recorded up to then, in order.
func observeStarts(t *testing.T, pool *throttlePool, cluster int64, submitted time.Time) []jobStart {
	t.Helper()

	var first time.Time
	deadline := submitted.Add(2 * time.Minute)
	for time.Now().Before(deadline) {
		starts := queryStarts(t, pool, cluster)
		if len(starts) > 0 {
			first = starts[0].at
			break
		}
		time.Sleep(time.Second)
	}
	if first.IsZero() {
		dumpLog(t, pool.managerLog)
		printHTCondorLogs(pool.rootDir, t)
		t.Fatalf("no job of cluster %d started within 2m of submission", cluster)
	}

	time.Sleep(time.Until(first.Add(throttleObserve)))

	var inWindow []jobStart
	for _, s := range queryStarts(t, pool, cluster) {
		if !s.at.After(first.Add(throttleObserve)) {
			inWindow = append(inWindow, s)
		}
	}
	offsets := make([]string, len(inWindow))
	for i, s := range inWindow {
		offsets[i] = fmt.Sprintf("%d.%d@+%ds", cluster, s.proc, int(s.at.Sub(first).Seconds()))
	}
	t.Logf("%d of %d jobs started within %s of the first start: %s",
		len(inWindow), throttleJobs, throttleObserve, strings.Join(offsets, " "))
	return inWindow
}

// queryStarts returns the cluster's jobs that have started, by start time.
func queryStarts(t *testing.T, pool *throttlePool, cluster int64) []jobStart {
	t.Helper()

	schedd := htcondor.NewSchedd("integration_schedd", pool.scheddAddr)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	ads, err := schedd.Query(ctx, fmt.Sprintf("ClusterId == %d", cluster),
		[]string{"ProcId", "JobStartDate", "JobCurrentStartDate", "JobStatus", "HoldReason"})
	if err != nil {
		t.Fatalf("query cluster %d: %v", cluster, err)
	}
	var starts []jobStart
	for _, ad := range ads {
		proc, _ := ad.EvaluateAttrInt("ProcId")
		if reason, ok := ad.EvaluateAttrString("HoldReason"); ok && reason != "" {
			t.Fatalf("job %d.%d is held: %s", cluster, proc, reason)
		}
		at, ok := ad.EvaluateAttrInt("JobStartDate")
		if !ok {
			at, ok = ad.EvaluateAttrInt("JobCurrentStartDate")
		}
		if !ok || at <= 0 {
			continue
		}
		starts = append(starts, jobStart{proc: proc, at: time.Unix(at, 0)})
	}
	sort.Slice(starts, func(i, j int) bool { return starts[i].at.Before(starts[j].at) })
	return starts
}

// assertThrottled checks the starts against the token bucket and the schedd's
// counters for the limit.
func assertThrottled(t *testing.T, pool *throttlePool, installed *htcondor.StartupLimit, starts []jobStart) {
	t.Helper()
	limitName := installed.Name

	// The bucket starts full and refills at rate/window. Starts are recorded
	// at whole seconds, so one more refill is allowed for rounding.
	refills := int(math.Ceil(throttleObserve.Seconds() * throttleRate / throttleWindow.Seconds()))
	bound := throttleRate + refills
	if len(starts) > bound {
		t.Errorf("%d jobs started within %s; the limit allows at most %d (rate %d per %s)",
			len(starts), throttleObserve, bound, throttleRate, throttleWindow)
	}

	// Past the initial tokens, the next start waits for a refill.
	if len(starts) > throttleRate {
		gap := starts[throttleRate].at.Sub(starts[0].at)
		minGap := throttleWindow / throttleRate / 2
		if gap < minGap {
			t.Errorf("start %d came %s after the first; a refill takes %s",
				throttleRate+1, gap, throttleWindow/throttleRate)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	limit, err := liveLimit(ctx, pool, limitName)
	if err != nil {
		t.Fatalf("query limit %s: %v", limitName, err)
	}
	if limit == nil {
		t.Fatalf("limit %s is no longer in force", limitName)
	}
	t.Logf("schedd counters for %s: allowed=%d skipped=%d matches_ignored=%d expression=%s",
		limit.Name, limit.JobsAllowed, limit.JobsSkipped, limit.MatchesIgnored, limit.Expression)
	// A rewrite moves the expiry; the lease is far from due.
	if limit.ExpiresAt != installed.ExpiresAt {
		t.Errorf("limit %s was rewritten during the observation: ExpiresAt moved from %d to %d",
			limitName, installed.ExpiresAt, limit.ExpiresAt)
	}
	if lease := time.Until(time.Unix(limit.ExpiresAt, 0)); lease < 20*time.Minute {
		t.Errorf("limit %s expires in %s; want the lease from STARTUP_LIMIT_MAX_EXPIRATION (30m)", limitName, lease.Truncate(time.Second))
	}
	if limit.JobsAllowed == 0 {
		t.Errorf("limit %s allowed no jobs: its expression matched none of them", limitName)
	}
	if limit.JobsSkipped == 0 && limit.MatchesIgnored == 0 {
		t.Errorf("limit %s skipped no jobs and ignored no matches", limitName)
	}

	if t.Failed() {
		dumpLog(t, pool.managerLog)
	}
}

// assertLimitMonitoring checks that a site rule's installed expression and the
// collector's verdict on it are visible: on the PelicanLimit ad, in the log,
// and from the inspection commands. "throttled" matches the pool's machines;
// "nowhere" names a site none advertises.
func assertLimitMonitoring(t *testing.T, pool *throttlePool, throttled *htcondor.StartupLimit) {
	t.Helper()

	const nowhereWarning = `no machine ad has GLIDEIN_ResourceName = "NOWHERE"`

	collector := htcondor.NewCollector(stripHostPort(pool.collectorAddr))
	ads := map[string]map[string]string{}
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) && len(ads) < 2 {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		found, _, err := collector.QueryAdsWithOptions(ctx, "PelicanLimit", `Origin == "static"`,
			&htcondor.QueryOptions{Limit: -1, Projection: []string{"RuleName", "StaticLimitExpression", "StaticLimitWarning", "StaticLimitActive", "StaticLimitError"}})
		cancel()
		if err == nil {
			for _, ad := range found {
				name, _ := ad.EvaluateAttrString("RuleName")
				expr, _ := ad.EvaluateAttrString("StaticLimitExpression")
				warning, _ := ad.EvaluateAttrString("StaticLimitWarning")
				active, _ := ad.EvaluateAttrBool("StaticLimitActive")
				limitErr, _ := ad.EvaluateAttrString("StaticLimitError")
				ads[name] = map[string]string{"expr": expr, "warning": warning, "active": fmt.Sprint(active), "error": limitErr}
			}
		}
		if len(ads) < 2 {
			time.Sleep(2 * time.Second)
		}
	}
	t.Logf("static PelicanLimit ads: %v", ads)

	if got := ads["throttled"]["expr"]; got != throttled.Expression {
		t.Errorf("StaticLimitExpression for throttled = %q, want the schedd's %q", got, throttled.Expression)
	}
	if !strings.Contains(throttled.Expression, "TARGET.GLIDEIN_ResourceName") {
		t.Errorf("installed expression %q does not test the machine attribute GLIDEIN_ResourceName", throttled.Expression)
	}
	for _, name := range []string{"throttled", "nowhere"} {
		if ads[name]["active"] != "true" || ads[name]["error"] != "" {
			t.Errorf("%s: StaticLimitActive = %s, StaticLimitError = %q; want an installed limit",
				name, ads[name]["active"], ads[name]["error"])
		}
	}
	if w := ads["throttled"]["warning"]; w != "" {
		t.Errorf("throttled matches the pool's machines but its ad warns %q", w)
	}
	if w := ads["nowhere"]["warning"]; w != nowhereWarning {
		t.Errorf("StaticLimitWarning for nowhere = %q, want %q", w, nowhereWarning)
	}

	// The log quotes the message, escaping its inner quotes.
	logged := false
	for _, line := range strings.Split(readFileString(t, pool.managerLog), "\n") {
		if strings.Contains(line, "level=ERROR") && strings.Contains(line, "static rule nowhere: no machine ad has GLIDEIN_ResourceName") {
			logged = true
			break
		}
	}
	if !logged {
		t.Errorf("PelicanManagerLog has no error-level line reporting %q", nowhereWarning)
	}

	run := func(args ...string) string {
		t.Helper()
		cmd := exec.Command(pool.managerBin, args...)
		cmd.Env = append(os.Environ(), "CONDOR_CONFIG="+pool.configPath)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("pelican-man %v: %v\n%s", args, err, out)
		}
		return string(out)
	}
	limits := run("-limits")
	t.Logf("pelican-man -limits:\n%s", limits)
	if !strings.Contains(limits, throttled.Expression) {
		t.Errorf("-limits does not show the full expression %q", throttled.Expression)
	}
	rules := run("-rules")
	t.Logf("pelican-man -rules:\n%s", rules)
	if !strings.Contains(rules, "nowhere: "+nowhereWarning) {
		t.Errorf("-rules does not report %q for nowhere", nowhereWarning)
	}
	if !strings.Contains(rules, `(TARGET.GLIDEIN_ResourceName == "site_a") =?= true`) {
		t.Errorf("-rules does not show the site clause on the machine attribute")
	}
}
