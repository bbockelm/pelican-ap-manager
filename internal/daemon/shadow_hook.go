package daemon

import (
	"context"
	"fmt"
	"strings"

	"github.com/bbockelm/pelican-ap-manager/internal/condor"
	"github.com/bbockelm/pelican-ap-manager/internal/config"
	"github.com/bbockelm/pelican-ap-manager/internal/hookapi"
	"github.com/bbockelm/pelican-ap-manager/internal/jobqueue"
	"github.com/bbockelm/pelican-ap-manager/internal/sandboxcheck"
	"github.com/bbockelm/pelican-ap-manager/internal/shadowhook"
	"github.com/htcondor/golang-htcondor/droppriv"
)

// StartShadowHook serves the shadow-hook API on its socket until ctx ends.
// It shares the sandbox validator's federation allowlist, OSDF discovery URL
// and credential directory, but has its own caches and rate limit.
func (s *Service) StartShadowHook(ctx context.Context, hc hookapi.Config, sv config.SandboxValidation) {
	if hc.Socket == "" {
		s.Printf("shadow hook API disabled (PELICAN_MANAGER_HOOK_SOCKET is empty)")
		return
	}
	prober, creds := sandboxSources(sv)
	prep := hookapi.NewPreparer(ctx, hc, prober, creds, s.jobVerdict, CheckerLogger{Log: s.logger})
	srv := hookapi.NewServer(prep, ShadowHookJobs{Mirror: s.jobs, Client: s.condor}, lookupUID, CheckerLogger{Log: s.logger})
	s.ruleMu.Lock()
	s.shadowHook = prep
	s.shadowHookSocket = hc.Socket
	s.ruleMu.Unlock()
	s.logShadowHookConfig(hc)
	go func() {
		if err := srv.Serve(ctx, hc.Socket); err != nil {
			s.Printf("shadow hook API on %s stopped: %v", hc.Socket, err)
		}
	}()
}

// ReconfigureShadowHook applies a reloaded configuration. A new socket path
// takes effect at the next restart.
func (s *Service) ReconfigureShadowHook(hc hookapi.Config, sv config.SandboxValidation, prev config.SandboxValidation) {
	s.ruleMu.RLock()
	prep, socket := s.shadowHook, s.shadowHookSocket
	s.ruleMu.RUnlock()
	if prep == nil {
		return
	}
	if hc.Socket != socket {
		s.Printf("PELICAN_MANAGER_HOOK_SOCKET changed to %q; still serving %s until restart", hc.Socket, socket)
	}
	prep.SetConfig(hc)
	if sv.OSDFDiscoveryURL != prev.OSDFDiscoveryURL || sv.CredentialDir != prev.CredentialDir ||
		strings.Join(sv.Federations, ",") != strings.Join(prev.Federations, ",") {
		prep.SetSources(sandboxSources(sv))
	}
	s.logShadowHookConfig(hc)
}

func (s *Service) logShadowHookConfig(hc hookapi.Config) {
	s.Printf("shadow hook API: socket=%s request_rate=%g/s budget=%s caches=%d checksum_ttl=%s location_attrs=%s max_prestages=%d",
		hc.Socket, hc.RequestRate, hc.Budget, hc.Caches, hc.ChecksumTTL, strings.Join(hc.LocationAttrs, ","), hc.MaxPrestages)
}

func (s *Service) jobVerdict(id sandboxcheck.JobID) (sandboxcheck.JobVerdict, bool) {
	if c := s.sandboxChecker(); c != nil {
		return c.LastIdleVerdict(id)
	}
	return sandboxcheck.JobVerdict{}, false
}

func lookupUID(ctx context.Context, name string) (int, error) {
	info, err := droppriv.LookupUser(ctx, name)
	if err != nil {
		return -1, err
	}
	return int(info.UID), nil
}

// ShadowHookJobs finds jobs for the hook API: in the job mirror, else with a
// schedd query for the one job.
type ShadowHookJobs struct {
	Mirror *jobqueue.Mirror
	Client condor.CondorClient
}

var shadowHookJobProjection = []string{
	"ClusterId", "ProcId", "Owner", "OsUser", "TransferInput", "ContainerImage", "OAuthServicesNeeded",
}

// Job implements hookapi.JobSource.
func (j ShadowHookJobs) Job(ctx context.Context, id sandboxcheck.JobID) (hookapi.Job, bool, error) {
	if j.Mirror != nil {
		if info, ok := j.Mirror.Get(jobqueue.Key{ClusterID: id.Cluster, ProcID: id.Proc}); ok {
			return hookapi.Job{
				ID:             id,
				Owner:          info.Owner,
				OsUser:         info.OsUser,
				TransferInput:  info.TransferInput,
				ContainerImage: info.ContainerImage,
				OAuthServices:  info.OAuthServicesNeeded,
			}, true, nil
		}
	}
	if j.Client == nil {
		return hookapi.Job{}, false, nil
	}
	ads, err := j.Client.QueryJobs(ctx, fmt.Sprintf("ClusterId == %d && ProcId == %d", id.Cluster, id.Proc), shadowHookJobProjection)
	if err != nil {
		return hookapi.Job{}, false, err
	}
	if len(ads) == 0 {
		return hookapi.Job{}, false, nil
	}
	ad := ads[0]
	job := hookapi.Job{ID: id}
	job.Owner, _ = ad.EvaluateAttrString("Owner")
	job.OsUser, _ = ad.EvaluateAttrString("OsUser")
	job.TransferInput, _ = ad.EvaluateAttrString("TransferInput")
	job.ContainerImage, _ = ad.EvaluateAttrString("ContainerImage")
	job.OAuthServices, _ = ad.EvaluateAttrString("OAuthServicesNeeded")
	return job, true, nil
}

// buildShadowHookAds returns the PelicanShadowHook ad: the hook API's
// counters since start.
func (s *Service) buildShadowHookAds() []map[string]any {
	s.ruleMu.RLock()
	prep := s.shadowHook
	s.ruleMu.RUnlock()
	if prep == nil {
		return nil
	}
	st := prep.Stats()
	cfg := prep.Config()
	schedd := s.scheddName
	if schedd == "" {
		schedd = "local"
	}
	name := "pelican-shadow-hook@" + sanitizeLabel(schedd)
	ad := map[string]any{
		"Name":                       name,
		"MyType":                     "PelicanShadowHook",
		"UpdateSequenceNumber":       s.getNextSequence(name),
		"DaemonStartTime":            s.startTime.Unix(),
		"ScheddName":                 s.scheddName,
		"HookRequestRate":            cfg.RequestRate,
		"HookTimeBudget":             int64(cfg.Budget.Seconds()),
		"HookRequestsTotal":          st.Requests,
		"HookDeniedTotal":            st.Denied,
		"HookBudgetExpiredTotal":     st.BudgetExpired,
		"HookCachesChosenTotal":      st.CachesChosen,
		"HookPinsCapturedTotal":      st.PinsCaptured,
		"HookChecksumsObtainedTotal": st.ChecksumsObtained,
		"HookPrestagesStartedTotal":  st.PrestagesStarted,
		"HookPrestagesDoneTotal":     st.PrestagesCompleted,
		"HookPrestagesSkippedTotal":  st.PrestagesSkipped,
		"HookCacheMismatchesTotal":   st.CacheMismatches,
		"HookFailuresIssuedTotal":    st.FailuresIssued,
		"HookRateLimitedTotal":       st.RateLimited,
		"HookOutboundRequestsTotal":  st.OutboundRequests,
		"HookHintNotHonoredTotal":    st.HintNotHonored,

		"HookAnswersOKTotal":             st.Answers[shadowhook.StatusOK],
		"HookAnswersPartialTotal":        st.Answers[shadowhook.StatusPartial],
		"HookAnswersFailedTotal":         st.Answers[shadowhook.StatusFailed],
		"HookAnswersDeniedTotal":         st.Answers[shadowhook.StatusDenied],
		"HookAnswersUnknownJobTotal":     st.Answers[shadowhook.StatusUnknownJob],
		"HookAnswersErrorTotal":          st.Answers[shadowhook.StatusError],
		"HookInputsTotal":                st.Inputs,
		"HookChecksumsReportedTotal":     st.ChecksumsReported,
		"HookChecksumLookupsFailedTotal": st.ChecksumLookupsFailed,
		"HookLatencySamples":             st.LatencySamples,
	}
	if !st.LastAnswer.IsZero() {
		ad["HookLastAnswerTime"] = st.LastAnswer.Unix()
	}
	if st.LatencySamples > 0 {
		ad["HookLatencyP50Seconds"] = st.LatencyP50.Seconds()
		ad["HookLatencyP90Seconds"] = st.LatencyP90.Seconds()
		ad["HookLatencyMaxSeconds"] = st.LatencyMax.Seconds()
	}
	return []map[string]any{ad}
}
