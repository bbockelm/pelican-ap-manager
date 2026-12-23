package hookapi

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/bbockelm/pelican-ap-manager/internal/sandboxcheck"
	"github.com/bbockelm/pelican-ap-manager/internal/shadowhook"
)

func serveHookAPI(t *testing.T, f *fakeFed, cfg Config, n int) (string, context.CancelFunc) {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "shook-srv-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "h.sock")
	jobs := fakeJobs{}
	for i := 0; i < n; i++ {
		id := sandboxcheck.JobID{Cluster: int64(i + 1)}
		jobs[id] = Job{ID: id, Owner: "alice", TransferInput: fmt.Sprintf("osdf:///test/obj%d", i)}
	}
	me := os.Getuid()
	lookup := func(context.Context, string) (int, error) { return me, nil }
	ctx, cancel := context.WithCancel(context.Background())
	srv := NewServer(f.preparer(t, cfg), jobs, lookup, nil)
	srv.selfUID = -5
	go func() { _ = srv.Serve(ctx, sock) }()
	waitForSocket(t, sock)
	return sock, cancel
}

// TestBurstFromOneUserIsServed: 40 shadows of one user start at once (one
// user's cluster matching). Requests beyond the per-user limit wait for a
// slot rather than being refused, and every job gets caches.
func TestBurstFromOneUserIsServed(t *testing.T) {
	f := newFakeFed(t)
	f.set(func(f *fakeFed) { f.directorDelay = 500 * time.Millisecond })
	cfg := testConfig()
	sock, cancel := serveHookAPI(t, f, cfg, 40)
	defer cancel()

	var wg sync.WaitGroup
	var mu sync.Mutex
	statuses := map[string]int{}
	withCaches := 0
	for i := 0; i < 40; i++ {
		wg.Go(func() {
			ctx, c := context.WithTimeout(context.Background(), 20*time.Second)
			defer c()
			resp, err := shadowhook.Call(ctx, sock, shadowhook.Request{Cluster: int64(i + 1), EP: locationEP("ip=128.104.1.1")})
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				statuses["call error"]++
				return
			}
			statuses[resp.Status]++
			if len(resp.Caches) > 0 {
				withCaches++
			}
		})
	}
	wg.Wait()
	t.Logf("statuses %v; %d of 40 jobs got caches", statuses, withCaches)
	if withCaches < 40 {
		t.Errorf("%d of 40 simultaneous starts of one user got no preparation (refused: %d)", 40-withCaches, statuses[shadowhook.StatusError])
	}
}

// TestStalledBodyDoesNotHoldASlot: connections that send headers but not
// the body must not lock their user's hooks out.
func TestStalledBodyDoesNotHoldASlot(t *testing.T) {
	f := newFakeFed(t)
	sock, cancel := serveHookAPI(t, f, testConfig(), 1)
	defer cancel()
	for i := 0; i < maxConcurrentPerUID; i++ {
		c, err := net.Dial("unix", sock)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = c.Close() }()
		_, _ = fmt.Fprintf(c, "POST %s HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n{", shadowhook.PreparePath)
	}
	time.Sleep(12 * time.Second) // past ReadHeaderTimeout
	ctx, c := context.WithTimeout(context.Background(), 5*time.Second)
	defer c()
	resp, err := shadowhook.Call(ctx, sock, shadowhook.Request{Cluster: 1})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Status != shadowhook.StatusOK {
		t.Errorf("after 12s of stalled bodies, a real hook request got %s: %s", resp.Status, resp.Message)
	}
}

// TestIdleConnectionsAreClosed: a kept-alive connection that goes idle after
// a request is closed, so local accounts cannot hold descriptors open.
func TestIdleConnectionsAreClosed(t *testing.T) {
	f := newFakeFed(t)
	sock, cancel := serveHookAPI(t, f, testConfig(), 1)
	defer cancel()
	c, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	req := "GET /nothing HTTP/1.1\r\nHost: x\r\n\r\n"
	buf := make([]byte, 4096)
	_, _ = fmt.Fprint(c, req)
	if _, err := c.Read(buf); err != nil {
		t.Fatal(err)
	}
	time.Sleep(15 * time.Second) // idle past ReadHeaderTimeout
	_ = c.SetDeadline(time.Now().Add(2 * time.Second))
	_, _ = fmt.Fprint(c, req)
	if n, err := c.Read(buf); err == nil {
		t.Errorf("connection idle 15s still served a request (%q): idle connections are never reaped", string(buf[:12]))
		_ = n
	}
}
