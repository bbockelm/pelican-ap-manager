package hookapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/bbockelm/pelican-ap-manager/internal/sandboxcheck"
	"github.com/bbockelm/pelican-ap-manager/internal/shadowhook"
)

// JobSource finds a job in the queue.
type JobSource interface {
	// Job returns the queued job; ok is false when it is not in the queue.
	Job(ctx context.Context, id sandboxcheck.JobID) (job Job, ok bool, err error)
}

// UIDLookup maps a user name to its uid.
type UIDLookup func(ctx context.Context, user string) (int, error)

// Server serves the hook API on a Unix socket. A caller is identified by the
// socket's peer credentials and may ask only about jobs whose Owner (or
// OsUser) is its own account; root and the account pelican-man runs as may
// ask about any job.
type Server struct {
	prep      *Preparer
	jobs      JobSource
	lookupUID UIDLookup
	log       Logger

	// selfUID is the account pelican-man runs as.
	selfUID int
	// peerUID reads a connection's peer uid; replaced in tests.
	peerUID func(net.Conn) (int, bool)

	mu      sync.Mutex
	perUID  map[int]int
	total   int
	waiting int
	// freed is closed, and replaced, whenever a slot is released.
	freed chan struct{}
}

// NewServer builds a Server.
func NewServer(prep *Preparer, jobs JobSource, lookupUID UIDLookup, log Logger) *Server {
	return &Server{
		prep:      prep,
		jobs:      jobs,
		lookupUID: lookupUID,
		log:       log,
		selfUID:   os.Geteuid(),
		peerUID:   socketPeerUID,
		perUID:    map[int]int{},
		freed:     make(chan struct{}),
	}
}

type peerKey struct{}

type peer struct {
	uid int
	ok  bool
}

// Serve listens on the socket at path until ctx ends, then removes it. The
// socket is mode 0666: every local account may connect, and authorization
// is by peer credentials.
func (s *Server) Serve(ctx context.Context, path string) error {
	if fi, err := os.Lstat(path); err == nil {
		if fi.Mode()&fs.ModeSocket == 0 {
			return fmt.Errorf("%s exists and is not a socket", path)
		}
		_ = os.Remove(path)
	}
	ln, err := (&net.ListenConfig{}).Listen(ctx, "unix", path)
	if err != nil {
		return err
	}
	if err := os.Chmod(path, 0o666); err != nil {
		_ = ln.Close()
		return err
	}
	srv := &http.Server{
		Handler:           s.Handler(),
		ReadHeaderTimeout: readTimeout,
		ReadTimeout:       readTimeout,
		IdleTimeout:       idleTimeout,
		ConnContext: func(c context.Context, conn net.Conn) context.Context {
			uid, ok := s.peerUID(conn)
			return context.WithValue(c, peerKey{}, peer{uid: uid, ok: ok})
		},
	}
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(ln) }()
	select {
	case <-ctx.Done():
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = srv.Shutdown(sctx)
		cancel()
		_ = os.Remove(path)
		return nil
	case err := <-errc:
		_ = os.Remove(path)
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}

// Handler returns the API's HTTP handler.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+shadowhook.PreparePath, s.handlePrepare)
	return mux
}

func (s *Server) handlePrepare(w http.ResponseWriter, r *http.Request) {
	arrived := time.Now()
	s.prep.stats.requests.Add(1)
	answer := func(code int, resp shadowhook.Response) {
		writeJSON(w, code, resp)
		now := time.Now()
		s.prep.stats.answered(resp.Status, now.Sub(arrived), now)
	}
	p, _ := r.Context().Value(peerKey{}).(peer)
	if !p.ok {
		s.prep.stats.denied.Add(1)
		answer(http.StatusForbidden, shadowhook.Response{Status: shadowhook.StatusDenied, Message: "peer credentials unavailable"})
		return
	}

	// The body is read before a slot is taken; the server's ReadTimeout
	// bounds it.
	var req shadowhook.Request
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		answer(http.StatusBadRequest, shadowhook.Response{Status: shadowhook.StatusError, Message: "unreadable request"})
		return
	}

	// Answer by the budget, counted from arrival, and before the hook's own
	// deadline.
	deadline := arrived.Add(max(s.prep.Config().Budget-answerMargin, answerMargin))
	if req.DeadlineUnixMilli > 0 {
		if d := time.UnixMilli(req.DeadlineUnixMilli).Add(-hookMargin); d.Before(deadline) {
			deadline = d
		}
	}
	ctx, cancel := context.WithDeadline(r.Context(), deadline)
	defer cancel()

	if !s.acquire(ctx, p.uid) {
		s.prep.stats.budgetExpired.Add(1)
		answer(http.StatusServiceUnavailable, shadowhook.Response{Status: shadowhook.StatusError, Message: "no free slot before the deadline"})
		return
	}
	defer s.release(p.uid)

	id := sandboxcheck.JobID{Cluster: req.Cluster, Proc: req.Proc}
	job, ok, err := s.jobs.Job(ctx, id)
	switch {
	case err != nil:
		s.logf("shadow hook: looking up job %s: %v", id, err)
		answer(http.StatusServiceUnavailable, shadowhook.Response{Status: shadowhook.StatusError, Message: "job lookup failed"})
		return
	case !ok:
		answer(http.StatusNotFound, shadowhook.Response{Status: shadowhook.StatusUnknownJob, Message: fmt.Sprintf("job %s is not in the queue", id)})
		return
	}
	if !s.authorized(ctx, p.uid, job) {
		s.prep.stats.denied.Add(1)
		s.logf("shadow hook: uid %d may not ask about job %s (owner %s)", p.uid, id, job.Owner)
		answer(http.StatusForbidden, shadowhook.Response{Status: shadowhook.StatusDenied, Message: fmt.Sprintf("job %s is not yours", id)})
		return
	}
	answer(http.StatusOK, s.prep.Prepare(ctx, job, req.EP))
}

// authorized reports whether uid may ask about job.
func (s *Server) authorized(ctx context.Context, uid int, job Job) bool {
	if uid == 0 || uid == s.selfUID {
		return true
	}
	for _, name := range []string{job.Owner, job.OsUser} {
		if name == "" || s.lookupUID == nil {
			continue
		}
		if u, err := s.lookupUID(ctx, name); err == nil && u == uid {
			return true
		}
	}
	return false
}

// acquire takes a slot for uid, waiting until ctx ends. It refuses at once
// when maxWaiting requests are already waiting.
func (s *Server) acquire(ctx context.Context, uid int) bool {
	s.mu.Lock()
	queued := false
	defer func() {
		if queued {
			s.waiting--
		}
		s.mu.Unlock()
	}()
	for {
		if s.total < maxConcurrent && s.perUID[uid] < maxConcurrentPerUID {
			s.total++
			s.perUID[uid]++
			return true
		}
		if !queued {
			if s.waiting >= maxWaiting {
				return false
			}
			s.waiting++
			queued = true
		}
		freed := s.freed
		s.mu.Unlock()
		select {
		case <-freed:
			s.mu.Lock()
		case <-ctx.Done():
			s.mu.Lock()
			return false
		}
	}
}

func (s *Server) release(uid int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.total--
	if s.perUID[uid]--; s.perUID[uid] <= 0 {
		delete(s.perUID, uid)
	}
	close(s.freed)
	s.freed = make(chan struct{})
}

func (s *Server) logf(format string, args ...any) {
	if s.log != nil {
		s.log.Infof(format, args...)
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
