package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"log/slog"
	"os"
	"sort"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/bbockelm/pelican-ap-manager/internal/condor"
	"github.com/bbockelm/pelican-ap-manager/internal/config"
	"github.com/bbockelm/pelican-ap-manager/internal/daemon"
	"github.com/bbockelm/pelican-ap-manager/internal/ratelimit"
	"github.com/bbockelm/pelican-ap-manager/internal/store"
	condorconfig "github.com/htcondor/golang-htcondor/config"
)

// The inspection commands exist because HTCondor ships no way to see this.
// Startup limits live inside the schedd and are reachable only over its
// qmgmt command socket -- there is no condor_q or condor_status option that
// lists them -- so without these an admin has no way to answer "is my rule
// actually in force?" short of reading the daemon log.
//
// Both are read-only, take the same configuration the daemon does, and are
// meant to be run on the AP.

// quietLogging silences the library logging that would otherwise bury a
// one-screen report under CEDAR's per-connection security chatter. Warnings and
// errors still reach stderr, so a real problem is not hidden -- only the
// successful handshake narration is dropped.
//
// -debug brings the full stream back, for when the report itself is the thing
// misbehaving. Deliberately a flag rather than PELICAN_MANAGER_DEBUG: that macro
// configures the daemon's log, and a site that has turned it up should not find
// its command-line tools unusable as a side effect.
func quietLogging(debug bool) {
	if debug {
		return
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn})))
	// golang-htcondor's libraries also write through the standard logger when no
	// daemon logger is configured, which is the case for a command-line tool.
	log.SetOutput(io.Discard)
}

// report is a writer that remembers its first failure, so a command can print a
// table without checking every call and still notice a closed stdout (`| head`)
// once, at the end.
type report struct {
	w   io.Writer
	err error
}

func newReport(w io.Writer) *report { return &report{w: w} }

func (r *report) Write(p []byte) (int, error) {
	if r.err != nil {
		return len(p), nil
	}
	n, err := r.w.Write(p)
	r.err = err
	return n, err
}

func (r *report) printf(format string, a ...any) {
	if r.err != nil {
		return
	}
	_, r.err = fmt.Fprintf(r.w, format, a...)
}

func (r *report) println(a ...any) {
	if r.err != nil {
		return
	}
	_, r.err = fmt.Fprintln(r.w, a...)
}

// reportLimits prints the startup limits the schedd currently holds: what is
// actually throttling jobs right now, whoever installed it.
func reportLimits(ctx context.Context, condorCfg *condorconfig.Config, w io.Writer, allTags, debug bool) error {
	quietLogging(debug)
	out := newReport(w)

	cfg, err := config.LoadFrom(condorCfg)
	if err != nil {
		return fmt.Errorf("loading configuration: %w", err)
	}

	client, err := condor.NewClient(cfg.CollectorHost, cfg.ScheddName, cfg.SiteAttribute)
	if err != nil {
		return fmt.Errorf("building condor client: %w", err)
	}

	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	schedd, err := client.LocateSchedd(ctx)
	if err != nil {
		return fmt.Errorf("%w\n\nCheck PELICAN_MANAGER_COLLECTOR_HOST (%s) and PELICAN_MANAGER_SCHEDD_NAME (%q)",
			err, cfg.CollectorHost, cfg.ScheddName)
	}

	// An empty tag returns every limit in the schedd, including any installed by
	// something other than this daemon -- which is what an admin asking "what is
	// throttling my jobs" wants to see. --mine narrows it to ours.
	tag := ""
	if !allTags {
		tag = limitTagFor(cfg)
	}

	limits, err := schedd.QueryStartupLimits(ctx, "", tag)
	if err != nil {
		return fmt.Errorf("querying startup limits from schedd %s: %w", schedd.Name(), err)
	}

	if len(limits) == 0 {
		out.printf("No startup limits installed in schedd %s.\n", schedd.Name())
		if !allTags {
			out.printf("(Showing only limits tagged %q; pass -limits-all to see every limit.)\n", tag)
		}
		return out.err
	}

	sort.Slice(limits, func(i, j int) bool { return limits[i].Name < limits[j].Name })

	// The schedd records when it last discarded a match because of a limit,
	// but not when it last skipped a job; pelican-man notes that itself, from
	// the skip count growing between its polls, and publishes it.
	status, statusErr := readInfoStatus(cfg.InfoPath)

	out.printf("Startup limits in schedd %s:\n\n", schedd.Name())
	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "NAME\tRATE\tALLOWED\tSKIPPED\tLAST SKIP\tLAST IGNORED\tEXPIRES\tEXPRESSION")
	for _, l := range limits {
		window := time.Duration(l.RateWindow) * time.Second
		rate := fmt.Sprintf("%d/%s", l.RateCount, window)
		if l.RateCount == 0 {
			// A zero rate counts matching starts without blocking any.
			rate = "monitor only"
		}
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%d\t%d\t%s\t%s\t%s\t%s\n",
			nameOrUUID(l.Name, l.UUID), rate, l.JobsAllowed, l.JobsSkipped,
			lastSkipText(l.JobsSkipped, status.lastHit, l.UUID),
			relativeTime(l.LastIgnored), untilTime(l.ExpiresAt), truncate(l.Expression, 60))
	}
	if err := tw.Flush(); err != nil {
		return err
	}

	out.printf("\nSKIPPED counts the times this limit held a job back. LAST SKIP is when pelican-man last saw\n")
	out.printf("that count grow; it checks once a cycle, and shows - for a limit it does not track.\n")
	out.printf("LAST IGNORED is when the schedd last discarded a negotiator match because of the limit.\n")
	out.printf("pelican-man requests a %s lease and renews at two thirds of the lease the schedd grants.\n", cfg.LimitLease)
	if statusErr == nil {
		for _, w := range status.leaseWarnings {
			out.printf("Lease: %s\n", w)
		}
	}

	out.printf("\nExpressions, as the schedd evaluates them (MY is the job, TARGET the matched machine):\n")
	for _, l := range limits {
		out.printf("  %s\n    %s\n", nameOrUUID(l.Name, l.UUID), l.Expression)
	}
	return out.err
}

// reportRules prints the rule set from the store: what this daemon intends,
// including rules that observing mode is deliberately not enforcing. Reading it
// next to -limits is how an admin tells "the daemon has not decided that yet"
// apart from "the daemon decided but is not enforcing it".
func reportRules(ctx context.Context, condorCfg *condorconfig.Config, w io.Writer, debug bool) error {
	quietLogging(debug)
	out := newReport(w)

	cfg, err := config.LoadFrom(condorCfg)
	if err != nil {
		return fmt.Errorf("loading configuration: %w", err)
	}

	rs, desc, err := store.Open(store.Options{
		DBAddress: cfg.RuleDBAddress,
		DBTable:   cfg.RuleDBTable,
		FilePath:  cfg.RuleStorePath,
		Config:    condorCfg,
	})
	if err != nil {
		return fmt.Errorf("opening the rate rule store: %w", err)
	}
	defer func() { _ = rs.Close() }()

	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	rules, err := rs.ListRules(ctx)
	if err != nil {
		return fmt.Errorf("reading the rate rule store (%s): %w", desc, err)
	}

	mode := cfg.EnforcementMode
	out.printf("Rate rules in %s\nEnforcement mode: %s\n\n", desc, mode)

	if len(rules) == 0 {
		out.println("No rules stored.")
		return out.err
	}

	now := time.Now()
	status, infoErr := readInfoStatus(cfg.InfoPath)
	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "NAME\tORIGIN\tRATE\tINSTALLED\tSELECTOR\tSTATUS\tNOTE")
	for _, r := range rules {
		st := ruleStatus(r, mode, now)
		installed := "-"
		if ad, ok := status.static[r.Name]; ok && st == statusEnforced {
			switch {
			case !ad.active:
				st = statusFailed
			case ad.rate != r.RateCount || ad.window != r.Window():
				// The schedd holds an older rate: the update was refused or
				// has not been pushed yet.
				st = statusStale
			}
			if ad.active {
				installed = rateText(ad.rate, ad.window)
			}
		}
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			r.Name, r.Origin, rateText(r.RateCount, r.Window()), installed, selectorOf(r), st, r.Note)
	}
	if err := tw.Flush(); err != nil {
		return err
	}

	out.printf("\nINSTALLED is the rate the schedd holds, from the daemon's last cycle (%s); run -limits to confirm.\n", cfg.InfoPath)
	out.printf("%s: the schedd holds no limit for the rule. %s: it holds an older rate.\n", statusFailed, statusStale)
	if infoErr != nil {
		out.printf("Install status unknown: %v\n", infoErr)
	}
	for _, w := range status.leaseWarnings {
		out.printf("Lease: %s\n", w)
	}
	var errs []string
	for _, r := range rules {
		if ad, ok := status.static[r.Name]; ok && ad.err != "" {
			errs = append(errs, fmt.Sprintf("  %s: %s", r.Name, ad.err))
		}
	}
	if len(errs) > 0 {
		out.printf("\nRefused by the schedd:\n%s\n", strings.Join(errs, "\n"))
	}
	if mode == ratelimit.ModeObserving {
		out.printf("Observing mode withholds dynamic rules; set PELICAN_MANAGER_ENFORCEMENT_MODE = enforcing to apply them.\n")
	}

	out.printf("\nsite= matches machine attribute TARGET.%s (PELICAN_MANAGER_SITE_ATTRIBUTE = %s).\n",
		ratelimit.MachineSiteAttribute(cfg.SiteAttribute), cfg.SiteAttribute)
	out.printf("\nExpressions:\n")
	for _, r := range rules {
		out.printf("  %s\n    %s\n", r.Name, r.ClassAdExpression(cfg.SiteAttribute))
	}

	reportSiteWarnings(ctx, out, cfg, rules)
	return out.err
}

// reportSiteWarnings asks the collector whether each site-scoped rule can match
// any machine, and prints the ones that cannot.
func reportSiteWarnings(ctx context.Context, out *report, cfg *config.Config, rules []ratelimit.Rule) {
	var checked []ratelimit.Rule
	for _, r := range rules {
		if !r.Disabled {
			checked = append(checked, r)
		}
	}
	client, err := condor.NewClient(cfg.CollectorHost, cfg.ScheddName, cfg.SiteAttribute)
	if err != nil {
		out.printf("\nSite check skipped: %v\n", err)
		return
	}
	probe, ok := client.(condor.StartdProber)
	if !ok {
		return
	}
	warnings, err := daemon.CheckSiteRules(ctx, probe, cfg.SiteAttribute, checked)
	if err != nil {
		out.printf("\nSite check skipped: collector %s: %v\n", cfg.CollectorHost, err)
		return
	}
	if len(warnings) == 0 {
		return
	}
	out.printf("\nWarnings (from the collector's machine ads):\n")
	for _, r := range checked {
		if w, ok := warnings[r.Name]; ok {
			out.printf("  %s: %s\n", r.Name, w)
		}
	}
}

// infoStatus is what the daemon's info file says about its static limits.
type infoStatus struct {
	// static is each static rule's ad, by rule name.
	static map[string]staticAdStatus
	// lastHit is when pelican-man last saw each limit hold a job back, by
	// the limit's UUID, from the static (StaticLimitLastHit) and per-pair
	// (ControlLimitLastHit) ads.
	lastHit map[string]int64
	// leaseWarnings are the distinct StaticLimitLeaseWarning values.
	leaseWarnings []string
}

// staticAdStatus is what a static PelicanLimit ad says about its limit.
type staticAdStatus struct {
	active bool
	rate   int
	window time.Duration
	err    string
}

// readInfoStatus reads the daemon's info file for its static limit ads.
func readInfoStatus(path string) (infoStatus, error) {
	st := infoStatus{static: map[string]staticAdStatus{}, lastHit: map[string]int64{}}
	if path == "" {
		return st, fmt.Errorf("PELICAN_MANAGER_INFO_PATH is not set")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return st, err
	}
	var ads []map[string]any
	if err := json.Unmarshal(data, &ads); err != nil {
		return st, fmt.Errorf("%s: %w", path, err)
	}
	seen := map[string]bool{}
	for _, ad := range ads {
		for _, attrs := range [][2]string{
			{"StaticLimitUUID", "StaticLimitLastHit"},
			{"ControlLimitUUID", "ControlLimitLastHit"},
		} {
			uuid, _ := ad[attrs[0]].(string)
			hit, _ := ad[attrs[1]].(float64)
			if uuid != "" && hit > 0 {
				st.lastHit[uuid] = int64(hit)
			}
		}
		if ad["MyType"] != "PelicanLimit" || ad["Origin"] != string(ratelimit.OriginStatic) {
			continue
		}
		if w, _ := ad["StaticLimitLeaseWarning"].(string); w != "" && !seen[w] {
			seen[w] = true
			st.leaseWarnings = append(st.leaseWarnings, w)
		}
		name, _ := ad["RuleName"].(string)
		active, _ := ad["StaticLimitActive"].(bool)
		rate, _ := ad["StaticRateLimit"].(float64)
		window, _ := ad["StaticRateWindow"].(float64)
		reason, _ := ad["StaticLimitError"].(string)
		st.static[name] = staticAdStatus{
			active: active,
			rate:   int(rate),
			window: time.Duration(window) * time.Second,
			err:    reason,
		}
	}
	sort.Strings(st.leaseWarnings)
	return st, nil
}

// Status words used by reportRules.
const (
	statusFailed   = "FAILED"
	statusStale    = "STALE"
	statusEnforced = "enforced"
	statusObserved = "observed"
	statusDisabled = "disabled"
	statusExpired  = "expired"
)

func ruleStatus(r ratelimit.Rule, mode ratelimit.Mode, now time.Time) string {
	switch {
	case r.Disabled:
		return statusDisabled
	case !r.ExpiresAt.IsZero() && !now.Before(r.ExpiresAt):
		return statusExpired
	case !mode.Enforces(r.Origin):
		return statusObserved
	default:
		return statusEnforced
	}
}

// selectorOf renders a rule's scope in the same vocabulary the configuration
// uses, so what is printed can be pasted back into a rule body.
func selectorOf(r ratelimit.Rule) string {
	if r.Expression != "" {
		return "expr=" + truncate(r.Expression, 40)
	}
	var parts []string
	if r.User != "" {
		parts = append(parts, "user="+r.User)
	}
	if r.Site != "" {
		parts = append(parts, "site="+r.Site)
	}
	if len(r.Sources) > 0 {
		parts = append(parts, "sources="+strings.Join(r.Sources, ","))
	}
	if len(parts) == 0 {
		return "(any job)"
	}
	return strings.Join(parts, " ")
}

// limitTagFor mirrors how the running daemon tags the limits it installs (see
// Service.ensureLimitManager): the schedd name, else the hostname.
func limitTagFor(cfg *config.Config) string {
	if cfg.ScheddName != "" {
		return cfg.ScheddName
	}
	if hostname, err := os.Hostname(); err == nil {
		return hostname
	}
	return "pelican-man"
}

func nameOrUUID(name, uuid string) string {
	if name != "" {
		return name
	}
	return uuid
}

// lastSkipText renders when pelican-man last saw a limit hold a job back:
// never for a limit that has skipped nothing, - for one it does not track.
func lastSkipText(skipped int64, lastHit map[string]int64, uuid string) string {
	if skipped == 0 {
		return "never"
	}
	hit, ok := lastHit[uuid]
	if !ok {
		return "-"
	}
	return relativeTime(hit)
}

func relativeTime(unix int64) string {
	if unix <= 0 {
		return "never"
	}
	d := time.Since(time.Unix(unix, 0)).Truncate(time.Second)
	if d < 0 {
		return "just now"
	}
	return d.String() + " ago"
}

// rateText renders a rate for the tables.
func rateText(count int, window time.Duration) string {
	if count == 0 {
		return "monitor only"
	}
	return fmt.Sprintf("%d/%s", count, window)
}

// untilTime renders a Unix expiry as time remaining.
func untilTime(unix int64) string {
	if unix <= 0 {
		return "-"
	}
	d := time.Until(time.Unix(unix, 0)).Truncate(time.Second)
	if d <= 0 {
		return "expired"
	}
	return "in " + d.String()
}

func truncate(s string, max int) string {
	s = strings.Join(strings.Fields(s), " ")
	if len(s) <= max {
		return s
	}
	return s[:max-1] + "…"
}
