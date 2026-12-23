package jobqueue

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/bbockelm/pelican-ap-manager/internal/condor"
	"github.com/htcondor/golang-htcondor/classadlog"
	htcondorlogging "github.com/htcondor/golang-htcondor/logging"
)

// Key uniquely identifies a job in the queue.
type Key struct {
	ClusterID int64
	ProcID    int64
}

// JobInfo is a whitelisted view of a job ad.
type JobInfo struct {
	Owner               string
	TransferInput       string
	TransferOutput      string
	TransferInputRemaps string
	Cmd                 string
	Args                string
	Iwd                 string
	GlobalJobID         string
	JobStatus           int64
	EnteredCurrentState int64
	// QDate is the submission time (Unix seconds).
	QDate int64
	// OAuthServicesNeeded lists the job's OAuth credentials.
	OAuthServicesNeeded string
	// ContainerImage may be a Pelican URL transferred like an input.
	ContainerImage string
	// LastHoldReason survives a release; it tells whether pelican-man held
	// the job before.
	LastHoldReason string
	// OsUser is the account the job runs as.
	OsUser string
}

// Mirror maintains an in-memory snapshot of the schedd job queue.
type Mirror struct {
	mu               sync.RWMutex
	jobs             map[Key]JobInfo
	reader           *classadlog.Reader
	client           condor.CondorClient
	projection       []string
	logger           *htcondorlogging.Logger
	logPath          string
	logMissingLogged bool
	logDirLogged     bool
	logInitErrLogged bool
	logEmptyLogged   bool
}

var defaultProjection = []string{
	"ClusterId",
	"ProcId",
	"Owner",
	"TransferInput",
	"TransferOutput",
	"TransferInputRemaps",
	"Cmd",
	"Args",
	"Iwd",
	"GlobalJobId",
	"JobStatus",
	"EnteredCurrentStatus",
	"QDate",
	"OAuthServicesNeeded",
	"ContainerImage",
	"LastHoldReason",
	"OsUser",
}

// NewMirror constructs a mirror using the job queue log when available; otherwise it falls back to schedd polling.
func NewMirror(jobQueueLogPath string, client condor.CondorClient, logger *htcondorlogging.Logger) (*Mirror, error) {
	m := &Mirror{
		jobs:       make(map[Key]JobInfo),
		client:     client,
		projection: defaultProjection,
		logger:     logger,
		logPath:    jobQueueLogPath,
	}

	if err := m.tryInitLogReader(); err != nil {
		return nil, err
	}

	if m.reader == nil && jobQueueLogPath == "" {
		m.note("job queue log path not set; using schedd polling")
	}

	return m, nil
}

// mirrorServedJobs is implemented by a client that can answer job queries from
// an htcondordb mirror. Optional: a plain schedd client does not implement it,
// and the log is then the preferred source as before.
type mirrorServedJobs interface {
	CanServeJobs(ctx context.Context) bool
}

// Sync refreshes the in-memory job snapshot.
//
// Source order is: the htcondordb mirror when it is current, then the schedd's
// job_queue.log read directly, then a schedd query.
//
// The mirror goes first on purpose, even though reading the log locally avoids a
// network hop. scheddsync is already tailing that same file into the database,
// so preferring the mirror means one process on the access point parses
// job_queue.log rather than two -- and the one that does it is the one built for
// it, with a durable cursor and gap detection. When the mirror is behind, or
// there is no database, the local read is still there.
func (m *Mirror) Sync(ctx context.Context) error {
	if served, ok := m.client.(mirrorServedJobs); ok && served.CanServeJobs(ctx) {
		ads, err := m.client.QueryJobs(ctx, "true", m.projection)
		if err == nil {
			m.ingest(ads)
			return nil
		}
		// The client falls back to the schedd internally, so an error here is
		// both sources having failed. Fall through to the log, which may still
		// be readable.
		m.note("job query failed at both the mirror and the schedd: %v", err)
	}

	if m.reader == nil {
		if err := m.tryInitLogReader(); err != nil {
			m.note("job queue log init error: %v", err)
		}
	}

	if m.reader != nil {
		if err := m.reader.Poll(ctx); err != nil {
			return fmt.Errorf("poll job queue log: %w", err)
		}
		if ads := m.logJobs(); len(ads) > 0 {
			m.ingest(ads)
			return nil
		}
		if !m.logEmptyLogged {
			m.note("job queue log returned no ads; falling back to schedd polling")
			m.logEmptyLogged = true
		}
	}

	ads, err := m.client.QueryJobs(ctx, "true", m.projection)
	if err != nil {
		return fmt.Errorf("schedd job query: %w", err)
	}
	m.ingest(ads)
	return nil
}

// logJobs returns the log's job ads, each projected onto m.projection with
// its cluster ad's attributes filled in.
//
// It does not use Reader.Query: golang-htcondor's classadlog evaluates a
// constraint as an attribute name, so any constraint other than "" matches no
// ad, and Query has no notion of the cluster ad a proc ad chains to. In a
// job_queue.log the cluster ad ("0<cluster>.-1") holds the attributes shared by
// the cluster's procs -- Owner always, and depending on the HTCondor version
// ClusterId, Cmd, TransferInput, QDate and more -- and the proc ad
// ("<cluster>.<proc>") only what differs.
func (m *Mirror) logJobs() []*classad.ClassAd {
	keys := m.reader.GetAllKeys()
	clusters := map[int64]*classad.ClassAd{}
	type procKey struct {
		key           string
		cluster, proc int64
	}
	var procs []procKey
	for _, k := range keys {
		cluster, proc, ok := parseLogKey(k)
		switch {
		case !ok || cluster <= 0:
			// The header ad "0.0", user records "0.<n>" and anything else.
		case proc == -1:
			if ad := m.reader.GetClassAd(k); ad != nil {
				clusters[cluster] = ad
			}
		case proc >= 0:
			procs = append(procs, procKey{key: k, cluster: cluster, proc: proc})
		}
	}
	ads := make([]*classad.ClassAd, 0, len(procs))
	for _, p := range procs {
		procAd := m.reader.GetClassAd(p.key)
		if procAd == nil {
			continue
		}
		clusterAd := clusters[p.cluster]
		ad := classad.New()
		for _, attr := range m.projection {
			if expr, ok := procAd.Lookup(attr); ok {
				ad.InsertExpr(attr, expr)
			} else if clusterAd != nil {
				if expr, ok := clusterAd.Lookup(attr); ok {
					ad.InsertExpr(attr, expr)
				}
			}
		}
		// The key is authoritative for the job's id.
		ad.InsertAttr("ClusterId", p.cluster)
		ad.InsertAttr("ProcId", p.proc)
		ads = append(ads, ad)
	}
	return ads
}

// parseLogKey splits a job_queue.log key "<cluster>.<proc>". Cluster ads are
// written with a leading zero ("01.-1"); private cluster ads have proc -2.
func parseLogKey(k string) (cluster, proc int64, ok bool) {
	c, p, found := strings.Cut(k, ".")
	if !found {
		return 0, 0, false
	}
	cluster, err := strconv.ParseInt(c, 10, 64)
	if err != nil {
		return 0, 0, false
	}
	proc, err = strconv.ParseInt(p, 10, 64)
	if err != nil {
		return 0, 0, false
	}
	return cluster, proc, true
}

// Snapshot returns a copy of the current job map.
func (m *Mirror) Snapshot() map[Key]JobInfo {
	m.mu.RLock()
	defer m.mu.RUnlock()

	out := make(map[Key]JobInfo, len(m.jobs))
	for k, v := range m.jobs {
		out[k] = v
	}
	return out
}

// Get returns one job from the current snapshot.
func (m *Mirror) Get(k Key) (JobInfo, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	j, ok := m.jobs[k]
	return j, ok
}

// Close releases any resources held by the log reader.
func (m *Mirror) Close() error {
	if m.reader != nil {
		return m.reader.Close()
	}
	return nil
}

func (m *Mirror) ingest(ads []*classad.ClassAd) {
	updates := make(map[Key]JobInfo, len(ads))
	for _, ad := range ads {
		key, info, ok := jobInfoFromAd(ad)
		if !ok {
			continue
		}
		updates[key] = info
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	m.jobs = updates
}

func jobInfoFromAd(ad *classad.ClassAd) (Key, JobInfo, bool) {
	cluster, ok := ad.EvaluateAttrInt("ClusterId")
	if !ok {
		return Key{}, JobInfo{}, false
	}
	proc, ok := ad.EvaluateAttrInt("ProcId")
	if !ok {
		return Key{}, JobInfo{}, false
	}

	owner, _ := ad.EvaluateAttrString("Owner")
	transferInput, _ := ad.EvaluateAttrString("TransferInput")
	transferOutput, _ := ad.EvaluateAttrString("TransferOutput")
	transferInputRemaps, _ := ad.EvaluateAttrString("TransferInputRemaps")
	cmd, _ := ad.EvaluateAttrString("Cmd")
	args, _ := ad.EvaluateAttrString("Args")
	iwd, _ := ad.EvaluateAttrString("Iwd")
	globalJobID, _ := ad.EvaluateAttrString("GlobalJobId")
	jobStatus, _ := ad.EvaluateAttrInt("JobStatus")
	enteredCurrent, _ := ad.EvaluateAttrInt("EnteredCurrentStatus")
	qdate, _ := ad.EvaluateAttrInt("QDate")
	oauthServices, _ := ad.EvaluateAttrString("OAuthServicesNeeded")
	containerImage, _ := ad.EvaluateAttrString("ContainerImage")
	lastHoldReason, _ := ad.EvaluateAttrString("LastHoldReason")
	osUser, _ := ad.EvaluateAttrString("OsUser")

	info := JobInfo{
		Owner:               owner,
		TransferInput:       transferInput,
		TransferOutput:      transferOutput,
		TransferInputRemaps: transferInputRemaps,
		Cmd:                 cmd,
		Args:                args,
		Iwd:                 iwd,
		GlobalJobID:         globalJobID,
		JobStatus:           jobStatus,
		EnteredCurrentState: enteredCurrent,
		QDate:               qdate,
		OAuthServicesNeeded: oauthServices,
		ContainerImage:      containerImage,
		LastHoldReason:      lastHoldReason,
		OsUser:              osUser,
	}

	return Key{ClusterID: cluster, ProcID: proc}, info, true
}

func (m *Mirror) note(format string, args ...any) {
	if m.logger == nil {
		return
	}
	msg := fmt.Sprintf(format, args...)
	msg = strings.TrimSpace(msg)
	m.logger.Infof(htcondorlogging.DestinationGeneral, "job mirror: %s", msg)
}

func (m *Mirror) tryInitLogReader() error {
	if m.reader != nil || m.logPath == "" {
		return nil
	}

	info, err := os.Stat(m.logPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if !m.logMissingLogged {
				m.note("job queue log %s missing; using schedd polling", m.logPath)
				m.logMissingLogged = true
			}
			return nil
		}
		return fmt.Errorf("stat job queue log: %w", err)
	}

	if info.IsDir() {
		if !m.logDirLogged {
			m.note("job queue log path %s is a directory; using schedd polling", m.logPath)
			m.logDirLogged = true
		}
		return nil
	}

	reader, err := classadlog.NewReader(m.logPath)
	if err != nil {
		if !m.logInitErrLogged {
			m.note("create job queue reader: %v", err)
			m.logInitErrLogged = true
		}
		return nil
	}

	m.reader = reader
	m.note("job queue log enabled at %s", m.logPath)
	return nil
}
