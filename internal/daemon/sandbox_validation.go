package daemon

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/bbockelm/pelican-ap-manager/internal/condor"
	"github.com/bbockelm/pelican-ap-manager/internal/config"
	"github.com/bbockelm/pelican-ap-manager/internal/jobqueue"
	"github.com/bbockelm/pelican-ap-manager/internal/sandboxcheck"
	"github.com/htcondor/cedar/security"
	htcondor "github.com/htcondor/golang-htcondor"
	htcondorlogging "github.com/htcondor/golang-htcondor/logging"
)

// SetSandboxChecker installs the input validator. It runs on its own timer at
// the poll interval, reading the job mirror the poll loop keeps current.
func (s *Service) SetSandboxChecker(c *sandboxcheck.Checker, sv config.SandboxValidation) {
	s.ruleMu.Lock()
	s.sandbox = c
	s.sandboxCfg = sv
	s.ruleMu.Unlock()
	s.logSandboxConfig(sv)
}

func (s *Service) sandboxChecker() *sandboxcheck.Checker {
	s.ruleMu.RLock()
	defer s.ruleMu.RUnlock()
	return s.sandbox
}

// NewSandboxChecker builds the input validator from configuration. Holds go
// through client's schedd.
func NewSandboxChecker(sv config.SandboxValidation, client condor.CondorClient, log *htcondorlogging.Logger) *sandboxcheck.Checker {
	prober, creds := sandboxSources(sv)
	return sandboxcheck.New(sv.Config, prober, creds, ScheddHolder{Client: client}, CheckerLogger{Log: log})
}

func sandboxSources(sv config.SandboxValidation) (*sandboxcheck.Prober, sandboxcheck.CredentialSource) {
	var creds sandboxcheck.CredentialSource
	if sv.CredentialDir != "" {
		creds = sandboxcheck.NewOAuthCredDir(sv.CredentialDir)
	}
	return sandboxcheck.NewProber(sv.OSDFDiscoveryURL, sv.Federations), creds
}

// ReconfigureSandbox applies a reloaded sandbox-validation configuration.
func (s *Service) ReconfigureSandbox(sv config.SandboxValidation) {
	checker := s.sandboxChecker()
	if checker == nil {
		return
	}
	checker.SetConfig(sv.Config)
	s.ruleMu.Lock()
	prev := s.sandboxCfg
	s.sandboxCfg = sv
	s.ruleMu.Unlock()
	if sv.OSDFDiscoveryURL != prev.OSDFDiscoveryURL || sv.CredentialDir != prev.CredentialDir ||
		strings.Join(sv.Federations, ",") != strings.Join(prev.Federations, ",") {
		checker.SetSources(sandboxSources(sv))
	}
	s.logSandboxConfig(sv)
}

// logSandboxConfig states the validation settings in force.
func (s *Service) logSandboxConfig(sv config.SandboxValidation) {
	creds := sv.CredentialDir
	if creds == "" {
		creds = "none (SEC_CREDENTIAL_DIRECTORY_OAUTH unset; protected namespaces are not checked)"
	}
	s.Printf("sandbox validation: mode=%s holds=%s request_rate=%g/s probe=%v ttl=%s confirm_delay=%s hold_limit=%d osdf_discovery=%s federations=%s credentials=%s",
		sv.Mode, holdScope(sv.Config), sv.RequestRate, sv.Probe, sv.TTL, sv.ConfirmDelay, sv.HoldLimit, sv.OSDFDiscoveryURL, strings.Join(sv.Federations, ","), creds)
}

// holdScope says whose jobs the configuration holds.
func holdScope(cfg sandboxcheck.Config) string {
	switch {
	case cfg.Mode != sandboxcheck.ModeEnforcing:
		return "none"
	case len(cfg.EnforceUsers) == 0:
		return "all-owners"
	default:
		return "only-owners:" + strings.Join(cfg.EnforceUsers, ",")
	}
}

// runSandboxValidation validates idle jobs' inputs every poll interval until
// ctx ends. Network checks can be slow, so they stay off the poll loop.
func (s *Service) runSandboxValidation(ctx context.Context) {
	ticker := time.NewTicker(s.pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.validateSandboxesOnce(ctx)
		}
	}
}

// validateSandboxesOnce runs one validation cycle over the current queue.
func (s *Service) validateSandboxesOnce(ctx context.Context) {
	checker := s.sandboxChecker()
	if checker == nil || s.jobs == nil || checker.Config().Mode == sandboxcheck.ModeOff {
		return
	}
	// Bounded so a federation that stops answering cannot wedge the loop.
	cctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	checker.Cycle(cctx, sandboxJobs(s.jobs.Snapshot()))
}

// sandboxJobs converts the job mirror into the checker's view.
func sandboxJobs(snapshot map[jobqueue.Key]jobqueue.JobInfo) []sandboxcheck.Job {
	jobs := make([]sandboxcheck.Job, 0, len(snapshot))
	for k, j := range snapshot {
		var qdate time.Time
		if j.QDate > 0 {
			qdate = time.Unix(j.QDate, 0)
		}
		jobs = append(jobs, sandboxcheck.Job{
			ID:             sandboxcheck.JobID{Cluster: k.ClusterID, Proc: k.ProcID},
			Status:         j.JobStatus,
			Owner:          j.Owner,
			QDate:          qdate,
			TransferInput:  j.TransferInput,
			ContainerImage: j.ContainerImage,
			OAuthServices:  j.OAuthServicesNeeded,
			LastHoldReason: j.LastHoldReason,
		})
	}
	return jobs
}

// sandboxValidationAttrs adds the validation state of a sandbox's objects to
// its PelicanSandbox ad: the most severe state among the objects checked in
// the last cycle. Sandboxes none of whose objects belong to an idle job are
// left without the attributes.
func sandboxValidationAttrs(ad map[string]any, paths []string, states map[string]sandboxcheck.URLState) {
	if len(states) == 0 {
		return
	}
	var worst *sandboxcheck.URLState
	var worstURL string
	checked := 0
	for _, p := range paths {
		key, ok := sandboxObjectKey(p)
		if !ok {
			continue
		}
		st, ok := states[key]
		if !ok {
			continue
		}
		checked++
		if worst == nil || st.State.Severity() > worst.State.Severity() {
			st := st
			worst, worstURL = &st, key
		}
	}
	if worst == nil {
		return
	}
	ad["ValidationState"] = string(worst.State)
	ad["ValidationObjectsChecked"] = checked
	if !worst.CheckedAt.IsZero() {
		ad["ValidationCheckedAt"] = worst.CheckedAt.Unix()
	}
	if worst.State != sandboxcheck.StateOK && worst.Detail != "" {
		ad["ValidationError"] = fmt.Sprintf("%s: %s", worstURL, worst.Detail)
	}
}

// sandboxObjectKey maps a sandbox object path (normalizeSandboxObject's form)
// to the checker's URL key. An osdf:///ns/obj URL is recorded as /ns/obj.
func sandboxObjectKey(p string) (string, bool) {
	if in, ok := sandboxcheck.ParseInputURL(p); ok {
		return in.Key, true
	}
	if len(p) > 0 && p[0] == '/' {
		if in, ok := sandboxcheck.ParseInputURL("osdf://" + p); ok {
			return in.Key, true
		}
	}
	return "", false
}

// buildSandboxValidationAds returns the PelicanSandboxValidation ad: the
// checker's summary for this schedd.
func (s *Service) buildSandboxValidationAds() []map[string]any {
	checker := s.sandboxChecker()
	if checker == nil {
		return nil
	}
	st := checker.Stats()
	cfg := checker.Config()
	name := s.sandboxValidationAdName()
	ad := map[string]any{
		"Name":                             name,
		"MyType":                           "PelicanSandboxValidation",
		"UpdateSequenceNumber":             s.getNextSequence(name),
		"DaemonStartTime":                  s.startTime.Unix(),
		"ScheddName":                       s.advertisedSchedd(),
		"ValidationMode":                   string(st.Mode),
		"ValidationProbe":                  cfg.Probe,
		"ValidationRequestRate":            cfg.RequestRate,
		"ValidationConfirmDelay":           int64(cfg.ConfirmDelay / time.Second),
		"ValidationJobsEvaluated":          st.JobsEvaluated,
		"ValidationJobsReady":              st.JobsReady,
		"ValidationJobsNotReady":           st.JobsNotReady,
		"ValidationJobsUnknown":            st.JobsUnknown,
		"ValidationWouldHoldNotFound":      st.WouldHoldNotFound,
		"ValidationWouldHoldDenied":        st.WouldHoldDenied,
		"ValidationWouldHoldOwners":        st.WouldHoldOwners,
		"ValidationWouldHoldTopOwners":     ownerCountAds(st.WouldHoldTopOwners),
		"ValidationNotEnforcedJobs":        st.NotEnforcedJobs,
		"ValidationWouldHoldNotFoundTotal": st.WouldHoldNotFoundTotal,
		"ValidationWouldHoldDeniedTotal":   st.WouldHoldDeniedTotal,
		"ValidationNotEnforcedTotal":       st.NotEnforcedTotal,
		"ValidationHeldNotFoundTotal":      st.HeldNotFoundTotal,
		"ValidationHeldDeniedTotal":        st.HeldDeniedTotal,
		"ValidationHeldTotal":              st.HeldTotal,
		"ValidationHoldFailuresTotal":      st.HoldFailuresTotal,
		"ValidationDirectorQueriesTotal":   st.DirectorQueriesTotal,
		"ValidationProbesTotal":            st.ProbesTotal,
		"ValidationRateLimitedTotal":       st.RateLimitedTotal,
		"ValidationTransientErrorsTotal":   st.TransientTotal,
	}
	if !st.LastCycle.IsZero() {
		ad["ValidationLastCycle"] = st.LastCycle.Unix()
	}
	if len(cfg.EnforceUsers) > 0 {
		ad["ValidationEnforceUsers"] = strings.Join(cfg.EnforceUsers, ",")
	}
	if len(st.RecentHolds) > 0 {
		ad["ValidationRecentHolds"] = recentHoldAds(st.RecentHolds)
	}
	for _, state := range []sandboxcheck.State{sandboxcheck.StateOK, sandboxcheck.StateNotFound,
		sandboxcheck.StateDenied, sandboxcheck.StateError, sandboxcheck.StatePending, sandboxcheck.StateUnknown} {
		ad["ValidationInputs"+stateAttrSuffix(state)] = st.InputStates[state]
	}
	return []map[string]any{ad}
}

// ownerCountAds renders the per-owner would-hold counts as a list of nested
// ads.
func ownerCountAds(owners []sandboxcheck.OwnerCount) []map[string]any {
	out := make([]map[string]any, len(owners))
	for i, o := range owners {
		out[i] = map[string]any{"Owner": o.Owner, "Jobs": o.Jobs, "NotFound": o.NotFound, "Denied": o.Denied}
	}
	return out
}

// recentHoldAds renders hold records as nested ads for
// ValidationRecentHolds.
func recentHoldAds(holds []sandboxcheck.HoldRecord) []map[string]any {
	out := make([]map[string]any, 0, len(holds))
	for _, h := range holds {
		ids := make([]string, len(h.Jobs))
		for i, id := range h.Jobs {
			ids[i] = id.String()
		}
		rec := map[string]any{
			"Time":     h.At.Unix(),
			"Jobs":     strings.Join(ids, " "),
			"JobCount": h.JobCount,
			"Held":     h.Held,
			"Reason":   h.Reason,
		}
		if h.Failure != "" {
			rec["Failure"] = h.Failure
		}
		out = append(out, rec)
	}
	return out
}

func stateAttrSuffix(s sandboxcheck.State) string {
	switch s {
	case sandboxcheck.StateOK:
		return "OK"
	case sandboxcheck.StateNotFound:
		return "NotFound"
	case sandboxcheck.StateDenied:
		return "Denied"
	case sandboxcheck.StateError:
		return "Error"
	case sandboxcheck.StatePending:
		return "Pending"
	default:
		return "Unknown"
	}
}

func (s *Service) sandboxValidationAdName() string {
	schedd := s.advertisedSchedd()
	if schedd == "" {
		schedd = "local"
	}
	return "pelican-sandbox-validation@" + sanitizeLabel(schedd)
}

// ScheddHolder holds jobs through the schedd the client locates.
type ScheddHolder struct {
	Client condor.CondorClient
}

// HoldJobs implements sandboxcheck.Holder. The schedd sets HoldReasonCode 1
// (JobHeldByUser) on holds made with ACT_ON_JOBS; the reason string carries
// the cause. Errors wrap the sandboxcheck sentinel for their category.
func (h ScheddHolder) HoldJobs(ctx context.Context, constraint, reason string) (int, error) {
	schedd, err := h.Client.LocateSchedd(ctx)
	if err != nil {
		return 0, fmt.Errorf("%w: %w", sandboxcheck.ErrLocateSchedd, err)
	}
	res, err := schedd.HoldJobs(ctx, constraint, reason)
	if err != nil {
		return 0, classifyHoldError(err)
	}
	return res.Success, nil
}

// classifyHoldError wraps a failed hold's error in the sandboxcheck sentinel
// for its category.
func classifyHoldError(err error) error {
	var refused *htcondor.JobActionRefusedError
	var authz *security.AuthorizationError
	switch {
	case errors.Is(err, htcondor.ErrNoJobsMatched):
		return fmt.Errorf("%w: %w", sandboxcheck.ErrNothingHeld, err)
	case errors.As(err, &refused) && refused.Results != nil && refused.Results.PermissionDenied > 0,
		errors.As(err, &authz) && authz.ReturnCode == "DENIED", htcondor.IsDaemonFallbackRefused(err):
		return fmt.Errorf("%w: %w", sandboxcheck.ErrHoldDenied, err)
	}
	return err
}

// CheckerLogger adapts the daemon log for the checker.
type CheckerLogger struct {
	Log *htcondorlogging.Logger
}

// Infof implements sandboxcheck.Logger.
func (l CheckerLogger) Infof(format string, args ...any) {
	if l.Log != nil {
		l.Log.Infof(htcondorlogging.DestinationGeneral, format, args...)
	}
}

// Debugf implements sandboxcheck.Logger.
func (l CheckerLogger) Debugf(format string, args ...any) {
	if l.Log != nil {
		l.Log.Debugf(htcondorlogging.DestinationGeneral, format, args...)
	}
}
