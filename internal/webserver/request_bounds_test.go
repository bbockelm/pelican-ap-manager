package webserver

import (
	"bufio"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// unreadBodyAnswered sends request headers announcing a body, sends none of
// it, and requires the server's refusal within many limits. The sandbox
// handler refuses the bad token without reading the body, so the server
// discards the body after the handler returns and then sends the refusal.
func unreadBodyAnswered(t *testing.T, head string) {
	t.Helper()
	ts, _, _ := sandboxTestServer(t, 0, testProgress)
	c := dialTestServer(t, ts)
	if _, err := io.WriteString(c, head); err != nil {
		t.Fatal(err)
	}
	wait := 20 * testProgress
	_ = c.SetReadDeadline(time.Now().Add(wait))
	resp, err := http.ReadResponse(bufio.NewReader(c), nil)
	if err != nil {
		t.Fatalf("no answer within %v: %v", wait, err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status %d, want %d", resp.StatusCode, http.StatusUnauthorized)
	}
}

func TestUnreadBodyIsDiscardedWithinLimit(t *testing.T) {
	unreadBodyAnswered(t, "PUT /sandboxes/1.0/output HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer not-a-token\r\nContent-Length: 1000\r\n\r\n")
}

func TestUnreadChunkedBodyIsDiscardedWithinLimit(t *testing.T) {
	unreadBodyAnswered(t, "PUT /sandboxes/1.0/output HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer not-a-token\r\nTransfer-Encoding: chunked\r\n\r\n")
}

// With Expect: 100-continue, a handler that refuses without reading answers
// at once.
func TestUnreadBodyWithExpectContinueIsAnswered(t *testing.T) {
	ts, _, _ := sandboxTestServer(t, 0, testProgress)
	c := dialTestServer(t, ts)
	req := "PUT /sandboxes/1.0/output HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer not-a-token\r\nContent-Length: 1000\r\nExpect: 100-continue\r\n\r\n"
	if _, err := io.WriteString(c, req); err != nil {
		t.Fatal(err)
	}
	_ = c.SetReadDeadline(time.Now().Add(20 * testProgress))
	resp, err := http.ReadResponse(bufio.NewReader(c), nil)
	if err != nil {
		t.Fatalf("no answer: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Errorf("status %d, want %d", resp.StatusCode, http.StatusUnauthorized)
	}
}

// A body that keeps arriving, but below the minimum rate, is ended.
func TestTrickledBodyIsCutOff(t *testing.T) {
	done := make(chan error, 1)
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, err := io.Copy(io.Discard, r.Body)
		done <- err
		w.WriteHeader(http.StatusNoContent)
	})
	ts := startTimeoutServer(t, h, testProgress)
	c := dialTestServer(t, ts)

	const n = 15
	if _, err := fmt.Fprintf(c, "PUT /x HTTP/1.1\r\nHost: x\r\nContent-Length: %d\r\n\r\n", n); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	go func() {
		// One byte every 0.8 limits: each read gets data before its deadline.
		for range n {
			time.Sleep(testProgress * 8 / 10)
			if _, err := c.Write([]byte{'a'}); err != nil {
				return
			}
		}
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatalf("the server accepted a %d-byte body trickled over %v", n, time.Since(start))
		}
	case <-time.After(10 * testProgress):
		t.Fatalf("the server still reads a trickled body after %v", time.Since(start))
	}
}

// The write deadline left at the end of one request must not apply to the
// next request's "100 Continue" on the same connection.
func TestExpectContinueOnReusedConnection(t *testing.T) {
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			time.Sleep(testProgress / 2)
			n, err := io.Copy(io.Discard, r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			_, _ = fmt.Fprintf(w, "read %d", n)
			return
		}
		_, _ = io.WriteString(w, "ok")
	})
	ts := startTimeoutServer(t, h, testProgress)
	c := dialTestServer(t, ts)
	br := bufio.NewReader(c)

	if _, err := io.WriteString(c, "GET /a HTTP/1.1\r\nHost: x\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()

	time.Sleep(testProgress * 8 / 10)
	if _, err := io.WriteString(c, "PUT /b HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\nExpect: 100-continue\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	_ = c.SetReadDeadline(time.Now().Add(10 * testProgress))
	resp, err = http.ReadResponse(br, nil)
	if err != nil {
		t.Fatalf("no 100 Continue on a reused connection: %v", err)
	}
	if resp.StatusCode != http.StatusContinue {
		t.Fatalf("status %d, want 100", resp.StatusCode)
	}
}

// A connection hijacked on its second request must not inherit the first
// request's write deadline.
func TestHijackOnReusedConnection(t *testing.T) {
	errc := make(chan error, 1)
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/ws" {
			_, _ = io.WriteString(w, "ok")
			return
		}
		conn, bw, err := http.NewResponseController(w).Hijack()
		if err != nil {
			errc <- err
			return
		}
		defer func() { _ = conn.Close() }()
		_, _ = bw.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: x\r\nConnection: Upgrade\r\n\r\n")
		_ = bw.Flush()
		time.Sleep(testProgress)
		_, err = conn.Write([]byte("frame"))
		errc <- err
	})
	ts := startTimeoutServer(t, h, testProgress)
	c := dialTestServer(t, ts)
	br := bufio.NewReader(c)
	if _, err := io.WriteString(c, "GET /a HTTP/1.1\r\nHost: x\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	time.Sleep(testProgress / 2)
	if _, err := io.WriteString(c, "GET /ws HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: x\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	if err := <-errc; err != nil {
		t.Fatalf("write on a hijacked reused connection failed: %v", err)
	}
}

// An event stream that is quiet for several limits between events, flushing
// through http.ResponseController as golang-htcondor does, keeps working.
func TestQuietEventStreamContinues(t *testing.T) {
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rc := http.NewResponseController(w)
		w.Header().Set("Content-Type", "text/event-stream")
		for i := range 3 {
			if _, err := fmt.Fprintf(w, "data: %d\n\n", i); err != nil {
				return
			}
			if err := rc.Flush(); err != nil {
				return
			}
			time.Sleep(3 * testProgress)
		}
	})
	ts := startTimeoutServer(t, h, testProgress)
	resp, err := ts.Client().Get(ts.URL + "/events")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	if err != nil || !strings.Contains(string(b), "data: 2") {
		t.Fatalf("stream %q, err %v", b, err)
	}
}

// On the Unix socket every sandbox request reads the peer's credentials; the
// progress deadlines must still fire afterwards.
func TestUnixSocketDeadlineAfterPeerCredentials(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "pwdl-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "s.sock")
	ul, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	// Borrow httptest's certificate.
	cert := httptest.NewUnstartedServer(nil)
	cert.StartTLS()
	tlsCfg := cert.TLS.Clone()
	cert.Close()

	readErr := make(chan error, 1)
	logger := createTestLogger(t)
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if uid, _ := getSocketCredentials(r, logger); uid != os.Getuid() {
			t.Errorf("peer uid %d, want %d", uid, os.Getuid())
		}
		_, err := io.Copy(io.Discard, r.Body)
		readErr <- err
	})
	srv := newHTTPServer(h, httpTimeouts{header: testProgress, progress: testProgress, idle: time.Minute})
	srv.TLSConfig = tlsCfg
	go func() { _ = srv.Serve(tls.NewListener(ul, tlsCfg)) }()

	c, err := tls.Dial("unix", sock, &tls.Config{InsecureSkipVerify: true}) //nolint:gosec // test server's own certificate
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(c, "PUT /sandboxes/1.0/output HTTP/1.1\r\nHost: x\r\nContent-Length: 1000\r\n\r\nabc"); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-readErr:
		_ = c.Close()
		_ = srv.Close()
		if err == nil {
			t.Fatal("reading a body cut off mid-way returned no error")
		}
	case <-time.After(20 * testProgress):
		// Unblock the server before failing; srv.Close alone would wait.
		_ = c.Close()
		err := <-readErr
		_ = srv.Close()
		t.Fatalf("a peer that stopped mid-body on the Unix socket was not cut off after %v (read: %v)", 20*testProgress, err)
	}
}
