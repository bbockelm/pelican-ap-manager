package statuspage

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/PelicanPlatform/classad/classad"
)

// Ad types the page reads, as pelican-man publishes them.
const (
	typeManager    = "PelicanManager"
	typeLimit      = "PelicanLimit"
	typeValidation = "PelicanSandboxValidation"
	typeSandbox    = "PelicanSandbox"
	typeHook       = "PelicanShadowHook"
)

// adProjection is every attribute the page reads from the PelicanManager,
// PelicanLimit, PelicanSandboxValidation and PelicanShadowHook ads.
var adProjection = []string{
	"MyType",
	// PelicanManager
	"PelicanManagerVersion", "DaemonStartTime", "LastAdvertiseTime", "AdvertiseInterval",
	"RateLimitMode", "SandboxValidationMode", "ShadowHookMode",
	// PelicanLimit
	"Origin", "RuleName", "RuleExpression", "RuleSources", "User", "Site", "RuleExpiresAt",
	"StaticLimitExpression", "StaticRateLimit", "StaticRateWindow", "StaticLimitActive",
	"StaticLimitLeaseGranted", "StaticLimitHitCount", "StaticLimitJobsAllowed", "StaticLimitJobsSkipped",
	"StaticLimitLastHit", "StaticLimitError", "StaticLimitWarning", "StaticLimitLeaseWarning",
	"SiteAttributeWarning",
	"ControlRateLimit", "ControlRateWindow", "ControlLimitActive", "ControlLimitHitCount",
	"ControlLimitJobsAllowed", "ControlLimitJobsSkipped", "ControlLimitLastHit",
	// PelicanSandboxValidation
	"ValidationMode", "ValidationLastCycle", "ValidationRequestRate",
	"ValidationJobsEvaluated", "ValidationJobsReady", "ValidationJobsNotReady", "ValidationJobsUnknown",
	"ValidationWouldHoldNotFound", "ValidationWouldHoldDenied",
	"ValidationInputsOK", "ValidationInputsNotFound", "ValidationInputsDenied", "ValidationInputsError",
	"ValidationInputsPending", "ValidationInputsUnknown",
	"ValidationHeldTotal", "ValidationHoldFailuresTotal", "ValidationDirectorQueriesTotal",
	"ValidationProbesTotal", "ValidationRateLimitedTotal", "ValidationTransientErrorsTotal",
	"ValidationRecentHolds",
	// PelicanShadowHook
	"HookLastAnswerTime", "HookRequestRate", "HookTimeBudget", "HookLatencySamples",
	"HookLatencyP50Seconds", "HookLatencyP90Seconds", "HookLatencyMaxSeconds",
	"HookAnswersOKTotal", "HookAnswersPartialTotal", "HookAnswersFailedTotal", "HookAnswersDeniedTotal",
	"HookAnswersUnknownJobTotal", "HookAnswersErrorTotal",
	"HookRequestsTotal", "HookInputsTotal", "HookChecksumsReportedTotal", "HookChecksumsObtainedTotal",
	"HookChecksumLookupsFailedTotal", "HookCacheMismatchesTotal", "HookCachesChosenTotal",
	"HookPinsCapturedTotal", "HookPrestagesStartedTotal", "HookPrestagesDoneTotal",
	"HookPrestagesSkippedTotal", "HookBudgetExpiredTotal", "HookOutboundRequestsTotal",
	"HookRateLimitedTotal", "HookHintNotHonoredTotal",
}

// sandboxProjection is what the page reads from PelicanSandbox ads, which
// also carry each sandbox's file list.
var sandboxProjection = []string{
	"MyType", "Name", "SandboxName",
	"ValidationState", "ValidationObjectsChecked", "ValidationCheckedAt", "ValidationError",
}

// page is everything the template renders.
type page struct {
	Schedd      string
	GeneratedAt timeCell
	// QueryError is set when the ads could not be read.
	QueryError string

	Manager    *managerView
	Limits     []limitRow
	Validation *validationView
	Sandboxes  []sandboxRow
	Holds      []holdRow
	Hook       *hookView
}

// timeCell is a timestamp as shown, with its Unix value for sorting.
type timeCell struct {
	Unix int64
	Text string
	Ago  string
}

func (t timeCell) Set() bool { return t.Unix != 0 }

// countCell is an optional count: absent attributes render as a dash.
type countCell struct {
	Value int64
	OK    bool
}

type managerView struct {
	Version        string
	Started        timeCell
	LastAdvertise  timeCell
	Interval       int64
	Stale          bool
	RateLimitMode  string
	ValidationMode string
	HookMode       string
}

type problem struct {
	Level string // "error" or "warning"
	Text  string
}

type limitRow struct {
	Name      string
	Kind      string // "static" or "dynamic"
	Match     string
	ScheddExp string
	Rate      int64
	Window    int64
	Installed bool
	Expires   timeCell
	Lease     countCell
	Matched   countCell
	Allowed   countCell
	Skipped   countCell
	LastHit   timeCell
	Problems  []problem
}

type kv struct {
	Name  string
	Value string
	Sort  string
}

type validationView struct {
	Mode      string
	LastCycle timeCell
	Jobs      []kv
	Inputs    []kv
	Activity  []kv
}

type sandboxRow struct {
	Name     string
	State    string
	Severity int
	Objects  int64
	Checked  timeCell
	Error    string
}

type holdRow struct {
	At       timeCell
	Jobs     string
	JobCount int64
	Held     int64
	Reason   string
	// Failure describes a failed call's category; empty when it succeeded.
	Failure string
}

type hookView struct {
	LastAnswer timeCell
	Answers    []kv
	Work       []kv
	Latency    []kv
	Config     []kv
}

// buildPage turns ads into the page. now is when the page is built.
func buildPage(schedd string, ads, sandboxes []*classad.ClassAd, now time.Time) *page {
	p := &page{Schedd: schedd, GeneratedAt: stamp(now.Unix(), now)}
	for _, ad := range ads {
		switch str(ad, "MyType") {
		case typeManager:
			if p.Manager == nil {
				p.Manager = managerFrom(ad, now)
			}
		case typeLimit:
			if row, ok := limitFrom(ad, now); ok {
				p.Limits = append(p.Limits, row)
			}
		case typeValidation:
			if p.Validation == nil {
				p.Validation = validationFrom(ad, now)
				p.Holds = holdsFrom(ad, now)
			}
		case typeHook:
			if p.Hook == nil {
				p.Hook = hookFrom(ad, now)
			}
		}
	}
	sort.SliceStable(p.Limits, func(i, j int) bool {
		if p.Limits[i].Kind != p.Limits[j].Kind {
			return p.Limits[i].Kind > p.Limits[j].Kind // static first
		}
		return p.Limits[i].Name < p.Limits[j].Name
	})
	for _, ad := range sandboxes {
		if row, ok := sandboxFrom(ad, now); ok {
			p.Sandboxes = append(p.Sandboxes, row)
		}
	}
	sort.SliceStable(p.Sandboxes, func(i, j int) bool {
		if p.Sandboxes[i].Severity != p.Sandboxes[j].Severity {
			return p.Sandboxes[i].Severity > p.Sandboxes[j].Severity
		}
		return p.Sandboxes[i].Name < p.Sandboxes[j].Name
	})
	return p
}

func managerFrom(ad *classad.ClassAd, now time.Time) *managerView {
	m := &managerView{
		Version:        str(ad, "PelicanManagerVersion"),
		Started:        stamp(integer(ad, "DaemonStartTime"), now),
		LastAdvertise:  stamp(integer(ad, "LastAdvertiseTime"), now),
		Interval:       integer(ad, "AdvertiseInterval"),
		RateLimitMode:  str(ad, "RateLimitMode"),
		ValidationMode: str(ad, "SandboxValidationMode"),
		HookMode:       str(ad, "ShadowHookMode"),
	}
	if m.LastAdvertise.Set() && m.Interval > 0 {
		m.Stale = now.Sub(time.Unix(m.LastAdvertise.Unix, 0)) > 3*time.Duration(m.Interval)*time.Second
	}
	return m
}

// limitFrom reads a PelicanLimit ad. Observation ads for a (user, site) pair
// with no limit are not rows.
func limitFrom(ad *classad.ClassAd, now time.Time) (limitRow, bool) {
	var r limitRow
	if str(ad, "Origin") == "static" {
		r = limitRow{
			Name:      str(ad, "RuleName"),
			Kind:      "static",
			Match:     ruleMatch(ad),
			ScheddExp: str(ad, "StaticLimitExpression"),
			Rate:      integer(ad, "StaticRateLimit"),
			Window:    integer(ad, "StaticRateWindow"),
			Installed: boolean(ad, "StaticLimitActive"),
			Expires:   stamp(integer(ad, "RuleExpiresAt"), now),
			Lease:     count(ad, "StaticLimitLeaseGranted"),
			Matched:   count(ad, "StaticLimitHitCount"),
			Allowed:   count(ad, "StaticLimitJobsAllowed"),
			Skipped:   count(ad, "StaticLimitJobsSkipped"),
			LastHit:   stamp(integer(ad, "StaticLimitLastHit"), now),
		}
		r.Problems = problems(ad,
			"StaticLimitError", "error",
			"StaticLimitWarning", "warning",
			"StaticLimitLeaseWarning", "warning",
			"SiteAttributeWarning", "warning")
		return r, true
	}
	if _, ok := ad.Lookup("ControlRateLimit"); !ok {
		return r, false
	}
	user, site := str(ad, "User"), str(ad, "Site")
	r = limitRow{
		Name:      user + " @ " + site,
		Kind:      "dynamic",
		Match:     fmt.Sprintf("user=%s site=%s", user, site),
		Rate:      integer(ad, "ControlRateLimit"),
		Window:    integer(ad, "ControlRateWindow"),
		Installed: boolean(ad, "ControlLimitActive"),
		Matched:   count(ad, "ControlLimitHitCount"),
		Allowed:   count(ad, "ControlLimitJobsAllowed"),
		Skipped:   count(ad, "ControlLimitJobsSkipped"),
		LastHit:   stamp(integer(ad, "ControlLimitLastHit"), now),
	}
	r.Problems = problems(ad, "SiteAttributeWarning", "warning")
	return r, true
}

// ruleMatch describes a static rule's selectors the way they are written.
func ruleMatch(ad *classad.ClassAd) string {
	if e := str(ad, "RuleExpression"); e != "" {
		return "expr=" + e
	}
	var parts []string
	for _, f := range []struct{ key, attr string }{{"user", "User"}, {"site", "Site"}, {"sources", "RuleSources"}} {
		if v := str(ad, f.attr); v != "" {
			parts = append(parts, f.key+"="+v)
		}
	}
	if len(parts) == 0 {
		return "all jobs"
	}
	return strings.Join(parts, " ")
}

// problems lists the attributes present among (attr, level) pairs.
func problems(ad *classad.ClassAd, pairs ...string) []problem {
	var out []problem
	for i := 0; i+1 < len(pairs); i += 2 {
		if v := str(ad, pairs[i]); v != "" {
			out = append(out, problem{Level: pairs[i+1], Text: v})
		}
	}
	return out
}

func validationFrom(ad *classad.ClassAd, now time.Time) *validationView {
	v := &validationView{
		Mode:      str(ad, "ValidationMode"),
		LastCycle: stamp(integer(ad, "ValidationLastCycle"), now),
	}
	v.Jobs = kvs(ad,
		"Idle jobs with Pelican inputs", "ValidationJobsEvaluated",
		"Ready", "ValidationJobsReady",
		"Not ready", "ValidationJobsNotReady",
		"Undecided", "ValidationJobsUnknown",
		"Would hold: object not found", "ValidationWouldHoldNotFound",
		"Would hold: credential denied", "ValidationWouldHoldDenied")
	v.Inputs = kvs(ad,
		"ok", "ValidationInputsOK",
		"not-found", "ValidationInputsNotFound",
		"denied", "ValidationInputsDenied",
		"error", "ValidationInputsError",
		"pending", "ValidationInputsPending",
		"unknown", "ValidationInputsUnknown")
	v.Activity = kvs(ad,
		"Jobs held", "ValidationHeldTotal",
		"Failed hold calls", "ValidationHoldFailuresTotal",
		"Director queries", "ValidationDirectorQueriesTotal",
		"Origin reads", "ValidationProbesTotal",
		"Checks deferred by the request rate", "ValidationRateLimitedTotal",
		"Transient failures", "ValidationTransientErrorsTotal")
	if r, ok := classad.GetAs[float64](ad, "ValidationRequestRate"); ok {
		v.Activity = append(v.Activity, kv{Name: "Request rate (per second)", Value: trimFloat(r), Sort: trimFloat(r)})
	}
	return v
}

func holdsFrom(ad *classad.ClassAd, now time.Time) []holdRow {
	recs, ok := classad.GetAs[[]*classad.ClassAd](ad, "ValidationRecentHolds")
	if !ok {
		return nil
	}
	rows := make([]holdRow, 0, len(recs))
	for _, rec := range recs {
		if rec == nil {
			continue
		}
		row := holdRow{
			At:       stamp(integer(rec, "Time"), now),
			Jobs:     str(rec, "Jobs"),
			JobCount: integer(rec, "JobCount"),
			Held:     integer(rec, "Held"),
			Reason:   str(rec, "Reason"),
			Failure:  holdFailureText(str(rec, "Failure")),
		}
		if listed := int64(len(strings.Fields(row.Jobs))); row.JobCount > listed {
			row.Jobs += fmt.Sprintf(" and %d more", row.JobCount-listed)
		}
		rows = append(rows, row)
	}
	return rows
}

// holdFailureTexts describe the categories pelican-man publishes for a failed
// hold call; the error itself is in pelican-man's log.
var holdFailureTexts = map[string]string{
	"locate-failed": "could not locate the schedd",
	"denied":        "the schedd refused the hold",
	"nothing-held":  "no job matched; they started or changed meanwhile",
	"timeout":       "timed out",
	"error":         "failed; see pelican-man's log",
}

// holdFailureText describes a failure category, or returns it as is when it
// is not one this page knows.
func holdFailureText(category string) string {
	if text, ok := holdFailureTexts[category]; ok {
		return text
	}
	return category
}

// stateSeverity orders validation states, most severe highest.
var stateSeverity = map[string]int{"not-found": 6, "denied": 5, "error": 4, "pending": 3, "unknown": 2, "ok": 1}

func sandboxFrom(ad *classad.ClassAd, now time.Time) (sandboxRow, bool) {
	state := str(ad, "ValidationState")
	if state == "" {
		return sandboxRow{}, false
	}
	name := str(ad, "SandboxName")
	if name == "" {
		name = str(ad, "Name")
	}
	return sandboxRow{
		Name:     name,
		State:    state,
		Severity: stateSeverity[state],
		Objects:  integer(ad, "ValidationObjectsChecked"),
		Checked:  stamp(integer(ad, "ValidationCheckedAt"), now),
		Error:    str(ad, "ValidationError"),
	}, true
}

func hookFrom(ad *classad.ClassAd, now time.Time) *hookView {
	h := &hookView{LastAnswer: stamp(integer(ad, "HookLastAnswerTime"), now)}
	h.Answers = kvs(ad,
		"ok", "HookAnswersOKTotal",
		"partial", "HookAnswersPartialTotal",
		"failed", "HookAnswersFailedTotal",
		"denied", "HookAnswersDeniedTotal",
		"unknown-job", "HookAnswersUnknownJobTotal",
		"error", "HookAnswersErrorTotal")
	h.Work = kvs(ad,
		"Requests", "HookRequestsTotal",
		"Inputs prepared", "HookInputsTotal",
		"Checksums reported", "HookChecksumsReportedTotal",
		"Origin checksums obtained", "HookChecksumsObtainedTotal",
		"Checksum lookups failed", "HookChecksumLookupsFailedTotal",
		"Cache checksum mismatches", "HookCacheMismatchesTotal",
		"Caches chosen", "HookCachesChosenTotal",
		"Cache pins captured", "HookPinsCapturedTotal",
		"Prestages started", "HookPrestagesStartedTotal",
		"Prestages done", "HookPrestagesDoneTotal",
		"Prestages skipped", "HookPrestagesSkippedTotal",
		"Answers past the time budget", "HookBudgetExpiredTotal",
		"Outbound requests", "HookOutboundRequestsTotal",
		"Outbound requests not made (rate limit)", "HookRateLimitedTotal",
		"Location hints not honored", "HookHintNotHonoredTotal")
	h.Latency = kvs(ad, "Answers measured", "HookLatencySamples")
	for _, f := range []struct{ name, attr string }{
		{"Median", "HookLatencyP50Seconds"}, {"90th percentile", "HookLatencyP90Seconds"}, {"Longest", "HookLatencyMaxSeconds"},
	} {
		if s, ok := classad.GetAs[float64](ad, f.attr); ok {
			h.Latency = append(h.Latency, kv{Name: f.name, Value: seconds(s), Sort: strconv.FormatFloat(s, 'f', 6, 64)})
		}
	}
	if r, ok := classad.GetAs[float64](ad, "HookRequestRate"); ok {
		h.Config = append(h.Config, kv{Name: "Outbound request rate (per second)", Value: trimFloat(r), Sort: trimFloat(r)})
	}
	if b := count(ad, "HookTimeBudget"); b.OK {
		h.Config = append(h.Config, kv{Name: "Time budget", Value: seconds(float64(b.Value)), Sort: strconv.FormatInt(b.Value, 10)})
	}
	return h
}

// kvs reads (label, attribute) pairs of integer attributes; absent ones are
// left out.
func kvs(ad *classad.ClassAd, pairs ...string) []kv {
	var out []kv
	for i := 0; i+1 < len(pairs); i += 2 {
		c := count(ad, pairs[i+1])
		if !c.OK {
			continue
		}
		n := strconv.FormatInt(c.Value, 10)
		out = append(out, kv{Name: pairs[i], Value: n, Sort: n})
	}
	return out
}

func str(ad *classad.ClassAd, name string) string {
	v, _ := classad.GetAs[string](ad, name)
	return v
}

func integer(ad *classad.ClassAd, name string) int64 {
	v, _ := classad.GetAs[int64](ad, name)
	return v
}

func count(ad *classad.ClassAd, name string) countCell {
	v, ok := classad.GetAs[int64](ad, name)
	return countCell{Value: v, OK: ok}
}

func boolean(ad *classad.ClassAd, name string) bool {
	v, _ := classad.GetAs[bool](ad, name)
	return v
}

// stamp formats a Unix time; zero is unset.
func stamp(unix int64, now time.Time) timeCell {
	if unix <= 0 {
		return timeCell{}
	}
	t := time.Unix(unix, 0).UTC()
	return timeCell{Unix: unix, Text: t.Format("2006-01-02 15:04:05 UTC"), Ago: ago(now.Sub(t))}
}

// ago renders a duration relative to now: "5m ago", "in 2h".
func ago(d time.Duration) string {
	suffix := " ago"
	prefix := ""
	if d < 0 {
		d, suffix, prefix = -d, "", "in "
	}
	switch {
	case d < time.Minute:
		return fmt.Sprintf("%s%ds%s", prefix, int(d.Seconds()), suffix)
	case d < time.Hour:
		return fmt.Sprintf("%s%dm%s", prefix, int(d.Minutes()), suffix)
	case d < 48*time.Hour:
		return fmt.Sprintf("%s%dh%s", prefix, int(d.Hours()), suffix)
	default:
		return fmt.Sprintf("%s%dd%s", prefix, int(d.Hours()/24), suffix)
	}
}

func seconds(s float64) string {
	switch {
	case s < 1:
		return fmt.Sprintf("%.0f ms", s*1000)
	case s < 120:
		return fmt.Sprintf("%.1f s", s)
	default:
		return (time.Duration(s) * time.Second).String()
	}
}

func trimFloat(f float64) string {
	return strconv.FormatFloat(f, 'f', -1, 64)
}

// windowText renders a rate window in seconds.
func windowText(sec int64) string {
	if sec <= 0 {
		return "—"
	}
	return (time.Duration(sec) * time.Second).String()
}
