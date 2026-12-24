package hookapi

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/bbockelm/pelican-ap-manager/internal/sandboxcheck"
	"github.com/bbockelm/pelican-ap-manager/internal/shadowhook"
)

type fakeJobs map[sandboxcheck.JobID]Job

func (f fakeJobs) Job(_ context.Context, id sandboxcheck.JobID) (Job, bool, error) {
	j, ok := f[id]
	return j, ok, nil
}

func TestServerAuthorizesByPeerCredentials(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "shook-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "h.sock")

	me := os.Getuid()
	jobs := fakeJobs{
		{Cluster: 1}: {ID: sandboxcheck.JobID{Cluster: 1}, Owner: "alice"},
		{Cluster: 2}: {ID: sandboxcheck.JobID{Cluster: 2}, Owner: "bob"},
		{Cluster: 3}: {ID: sandboxcheck.JobID{Cluster: 3}, Owner: "bob", OsUser: "alice"},
	}
	lookup := func(_ context.Context, name string) (int, error) {
		switch name {
		case "alice":
			return me, nil
		case "bob":
			return me + 1, nil
		}
		return -1, errors.New("no such user")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	prep := NewPreparer(ctx, testConfig(), sandboxcheck.NewProber("https://fed.invalid", nil), nil, nil, nil)
	srv := NewServer(prep, jobs, lookup, nil)
	srv.selfUID = -5 // the test is neither root nor pelican-man's account
	if me == 0 {
		t.Skip("root may ask about any job")
	}
	served := make(chan error, 1)
	go func() { served <- srv.Serve(ctx, sock) }()
	waitForSocket(t, sock)
	if fi, err := os.Stat(sock); err != nil || fi.Mode().Perm() != 0o666 {
		t.Errorf("socket mode %v, %v", fi.Mode(), err)
	}

	call := func(cluster int64) shadowhook.Response {
		cctx, ccancel := context.WithTimeout(ctx, 5*time.Second)
		defer ccancel()
		resp, err := shadowhook.Call(cctx, sock, shadowhook.Request{Cluster: cluster})
		if err != nil {
			t.Fatalf("call: %v", err)
		}
		return resp
	}
	if r := call(1); r.Status != shadowhook.StatusOK {
		t.Errorf("own job: %s (%s)", r.Status, r.Message)
	}
	if r := call(2); r.Status != shadowhook.StatusDenied {
		t.Errorf("another user's job: %s, want denied", r.Status)
	}
	if r := call(3); r.Status != shadowhook.StatusOK {
		t.Errorf("job running as the caller (OsUser): %s", r.Status)
	}
	if r := call(4); r.Status != shadowhook.StatusUnknownJob {
		t.Errorf("missing job: %s", r.Status)
	}
	if st := prep.Stats(); st.Denied != 1 || st.Requests != 4 {
		t.Errorf("stats %+v", st)
	}

	// pelican-man's own account may ask about any job.
	srv.selfUID = me
	if r := call(2); r.Status != shadowhook.StatusOK {
		t.Errorf("pelican-man's account: %s", r.Status)
	}

	cancel()
	if err := <-served; err != nil {
		t.Errorf("Serve: %v", err)
	}
	if _, err := os.Stat(sock); !os.IsNotExist(err) {
		t.Errorf("socket left behind: %v", err)
	}
}

func TestServeRefusesNonSocketPath(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "shook-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	path := filepath.Join(dir, "file")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(nil, fakeJobs{}, nil, nil)
	if err := srv.Serve(context.Background(), path); err == nil {
		t.Error("Serve replaced a regular file")
	}
}

func waitForSocket(t *testing.T, path string) {
	t.Helper()
	for i := 0; i < 200; i++ {
		if fi, err := os.Stat(path); err == nil && fi.Mode()&os.ModeSocket != 0 && fi.Mode().Perm() == 0o666 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("socket %s never appeared", path)
}
