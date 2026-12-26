package webserver

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/tls"
	"errors"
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

	"github.com/klauspost/compress/zstd"
)

// testProgress is the limit for tests where the peer stalls or the handler
// waits: short, since nothing has to keep moving within it.
const testProgress = 250 * time.Millisecond

// steadyLimit is the limit for tests where a transfer must keep moving within
// it. Long enough that a loaded test machine pausing a goroutine does not look
// like a stalled peer; each such transfer is paced to take at least three
// times as long.
const steadyLimit = time.Second

// startTimeoutServer serves handler over TLS with the production server
// settings and progress as the header and progress limits.
func startTimeoutServer(t *testing.T, handler http.Handler, progress time.Duration) *httptest.Server {
	t.Helper()
	ts := httptest.NewUnstartedServer(nil)
	ts.Config = newHTTPServer(handler, httpTimeouts{header: progress, progress: progress, idle: time.Minute})
	ts.StartTLS()
	t.Cleanup(ts.Close)
	return ts
}

// sandboxTestServer registers one job whose Iwd holds a file of the given size
// and serves the real sandbox routes for it. It returns the server, the job's
// token and its Iwd.
func sandboxTestServer(t *testing.T, inputSize int, progress time.Duration) (*httptest.Server, string, string) {
	t.Helper()
	db, err := NewDB(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("NewDB: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	iwd := t.TempDir()
	if inputSize > 0 {
		if err := os.WriteFile(filepath.Join(iwd, "big.bin"), randomBytes(t, inputSize), 0o644); err != nil {
			t.Fatalf("write input: %v", err)
		}
	}
	user := getTestUsername(t)
	jobAd := fmt.Sprintf(`[ ClusterId = 1; ProcId = 0; Iwd = %q; Owner = %q; OsUser = %q; TransferExecutable = false; TransferInput = "big.bin"; TransferOutput = "job.out" ]`,
		iwd, user, user)
	token, _, err := db.RegisterJob("1.0", jobAd, user, os.Geteuid(), os.Getegid())
	if err != nil {
		t.Fatalf("RegisterJob: %v", err)
	}

	handlers := NewHandlers(db, createTestLogger(t), "", "localhost:0")
	ts := startTimeoutServer(t, newMux(handlers, nil, createTestLogger(t)), progress)
	return ts, token, iwd
}

func randomBytes(t *testing.T, n int) []byte {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("rand: %v", err)
	}
	return b
}

// inputSize is larger than the socket buffers between client and server, so
// the server is still writing while the client reads.
const inputSize = 16 << 20

func getInput(t *testing.T, ts *httptest.Server, token string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, ts.URL+"/sandboxes/1.0/input", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	// zstd, so compression is cheap and the test measures the transfer.
	req.Header.Set("Accept-Encoding", "zstd")
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatalf("GET input: %v", err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET input: status %d", resp.StatusCode)
	}
	return resp
}

// pacedReader waits pause, then reads up to chunk bytes, filling as much of
// them as the stream allows: steady progress, slower than the server can
// produce.
type pacedReader struct {
	r     io.Reader
	chunk int
	pause time.Duration
}

func (p *pacedReader) Read(b []byte) (int, error) {
	time.Sleep(p.pause)
	if len(b) > p.chunk {
		b = b[:p.chunk]
	}
	n := 0
	for n < len(b) {
		m, err := p.r.Read(b[n:])
		n += m
		if err != nil {
			if err == io.EOF && n > 0 {
				return n, nil // the next read reports EOF
			}
			return n, err
		}
	}
	return n, nil
}

// A client that downloads an input sandbox steadily but slowly must receive
// all of it, however long the whole download takes.
func TestSlowInputDownloadCompletes(t *testing.T) {
	ts, token, _ := sandboxTestServer(t, inputSize, steadyLimit)

	start := time.Now()
	resp := getInput(t, ts, token)
	// At most 64 KiB every 15ms: at least 3.8s for the whole sandbox, with
	// each pause a small fraction of the limit.
	slow := &pacedReader{r: resp.Body, chunk: 64 << 10, pause: 15 * time.Millisecond}
	zr, err := zstd.NewReader(slow)
	if err != nil {
		t.Fatal(err)
	}
	defer zr.Close()
	tr := tar.NewReader(zr)
	hdr, err := tr.Next()
	if err != nil {
		t.Fatalf("tar: %v", err)
	}
	n, err := io.Copy(io.Discard, tr)
	if err != nil {
		t.Fatalf("download of %s cut off after %d bytes and %v: %v", hdr.Name, n, time.Since(start), err)
	}
	if n != inputSize {
		t.Fatalf("got %d bytes of %s, want %d", n, hdr.Name, inputSize)
	}
	if elapsed := time.Since(start); elapsed < 3*steadyLimit {
		t.Fatalf("download took %v; the test needs it to outlast the %v limit", elapsed, steadyLimit)
	}
}

// A client that stops reading must still be cut off.
func TestStalledInputDownloadIsCutOff(t *testing.T) {
	ts, token, _ := sandboxTestServer(t, inputSize, testProgress)

	resp := getInput(t, ts, token)
	if _, err := io.ReadFull(resp.Body, make([]byte, 64<<10)); err != nil {
		t.Fatalf("first read: %v", err)
	}
	time.Sleep(6 * testProgress)

	_, err := io.Copy(io.Discard, resp.Body)
	if err == nil {
		t.Fatal("a client that stopped reading for longer than the limit received the whole sandbox")
	}
}

// outputTarball returns a gzip-compressed tarball holding job.out.
func outputTarball(t *testing.T, content []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	if err := tw.WriteHeader(&tar.Header{Name: "job.out", Mode: 0o644, Size: int64(len(content))}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write(content); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// putOutput uploads body and returns the response or the transport error.
func putOutput(ts *httptest.Server, token string, body io.Reader) (*http.Response, error) {
	req, err := http.NewRequest(http.MethodPut, ts.URL+"/sandboxes/1.0/output", body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Encoding", "gzip")
	return ts.Client().Do(req)
}

// A client that uploads an output sandbox steadily but slowly must have all of
// it accepted, however long the whole upload takes.
func TestSlowOutputUploadCompletes(t *testing.T) {
	ts, token, iwd := sandboxTestServer(t, 0, steadyLimit)

	content := randomBytes(t, 1<<20)
	tarball := outputTarball(t, content)

	pr, pw := io.Pipe()
	t.Cleanup(func() { _ = pw.Close() })
	go func() {
		// 40 pieces 90ms apart: 3.6s in all, with each pause a small
		// fraction of the limit.
		const pieces = 40
		step := (len(tarball) + pieces - 1) / pieces
		for off := 0; off < len(tarball); off += step {
			time.Sleep(90 * time.Millisecond)
			end := min(off+step, len(tarball))
			if _, err := pw.Write(tarball[off:end]); err != nil {
				pw.CloseWithError(err)
				return
			}
		}
		_ = pw.Close()
	}()

	start := time.Now()
	resp, err := putOutput(ts, token, pr)
	if err != nil {
		t.Fatalf("upload cut off after %v: %v", time.Since(start), err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(resp.Body)
		t.Fatalf("upload cut off after %v: status %d: %s", time.Since(start), resp.StatusCode, msg)
	}
	if elapsed := time.Since(start); elapsed < 3*steadyLimit {
		t.Fatalf("upload took %v; the test needs it to outlast the %v limit", elapsed, steadyLimit)
	}
	got, err := os.ReadFile(filepath.Join(iwd, "job.out"))
	if err != nil {
		t.Fatalf("read extracted output: %v", err)
	}
	if !bytes.Equal(got, content) {
		t.Fatalf("extracted job.out is %d bytes, want %d", len(got), len(content))
	}
}

// A client that stops sending its upload must still be cut off.
func TestStalledOutputUploadIsCutOff(t *testing.T) {
	ts, token, _ := sandboxTestServer(t, 0, testProgress)

	tarball := outputTarball(t, randomBytes(t, 1<<20))
	// A raw connection, so the client is exactly as stalled as the test says:
	// the headers and half the body, then nothing.
	conn := dialTestServer(t, ts)
	head := fmt.Sprintf("PUT /sandboxes/1.0/output HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer %s\r\nContent-Encoding: gzip\r\nContent-Length: %d\r\n\r\n",
		token, len(tarball))
	if _, err := io.WriteString(conn, head); err != nil {
		t.Fatalf("write headers: %v", err)
	}
	if _, err := conn.Write(tarball[:len(tarball)/2]); err != nil {
		t.Fatalf("write body: %v", err)
	}

	if err := conn.SetReadDeadline(time.Now().Add(20 * testProgress)); err != nil {
		t.Fatal(err)
	}
	reply, err := io.ReadAll(conn)
	if isTimeout(err) {
		t.Fatal("the server still waits on an upload that stopped sending")
	}
	if strings.HasPrefix(string(reply), "HTTP/1.1 200") {
		t.Fatalf("a stalled upload was reported as successful: %q", reply)
	}
}

func dialTestServer(t *testing.T, ts *httptest.Server) *tls.Conn {
	t.Helper()
	conn, err := tls.Dial("tcp", ts.Listener.Addr().String(), ts.Client().Transport.(*http.Transport).TLSClientConfig)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func isTimeout(err error) bool {
	var ne interface{ Timeout() bool }
	return errors.As(err, &ne) && ne.Timeout()
}

// A client that never finishes sending its request headers is cut off.
func TestStalledRequestHeadersAreCutOff(t *testing.T) {
	ts, _, _ := sandboxTestServer(t, 0, testProgress)

	conn := dialTestServer(t, ts)
	if _, err := io.WriteString(conn, "GET /sandboxes/1.0/input HTTP/1.1\r\nHost: x\r\n"); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(20 * testProgress)); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Read(make([]byte, 1)); isTimeout(err) {
		t.Fatal("the server still waits on request headers that stopped arriving")
	}
}

// The handler under /api/ (golang-htcondor's) has long-polls that answer only
// after a wait, handlers that write part of a response, work, and return, and
// handlers that read the whole request and then work. None of them stalls the
// client, so none may be cut off.
func TestQuietHandlerIsNotCutOff(t *testing.T) {
	wait := 4 * testProgress
	cases := map[string]http.HandlerFunc{
		"answers after a wait": func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(wait)
			_, _ = io.WriteString(w, "done")
		},
		"writes, waits, returns": func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.WriteString(w, "do")
			time.Sleep(wait)
			_, _ = io.WriteString(w, "ne")
		},
		"writes, returns after a wait": func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.WriteString(w, "done")
			time.Sleep(wait)
		},
		"reads the body, then works": func(w http.ResponseWriter, r *http.Request) {
			// ReadAll, then one more read past the end, as decoders do.
			_, _ = io.ReadAll(r.Body)
			_, _ = r.Body.Read(make([]byte, 1))
			time.Sleep(wait)
			if err := r.Context().Err(); err != nil {
				_, _ = io.WriteString(w, err.Error())
				return
			}
			_, _ = io.WriteString(w, "done")
		},
	}
	for name, h := range cases {
		t.Run(name, func(t *testing.T) {
			ts := startTimeoutServer(t, h, testProgress)
			resp, err := ts.Client().Post(ts.URL, "text/plain", strings.NewReader("request"))
			if err != nil {
				t.Fatalf("POST: %v", err)
			}
			defer func() { _ = resp.Body.Close() }()
			body, err := io.ReadAll(resp.Body)
			if err != nil || strings.TrimSpace(string(body)) != "done" {
				t.Fatalf("got %q, %v; want \"done\"", body, err)
			}
		})
	}
}

// smallBufferListener shrinks each accepted connection's send buffer, so a
// write cannot complete into the kernel ahead of the reader.
type smallBufferListener struct{ net.Listener }

func (l smallBufferListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if tc, ok := c.(*net.TCPConn); ok {
		_ = tc.SetWriteBuffer(64 << 10)
	}
	return c, err
}

// One Write of a large buffer to a client that reads steadily, but takes
// longer than the limit to read all of it, must be delivered whole.
func TestLargeWriteToSteadyReaderCompletes(t *testing.T) {
	const size = 8 << 20
	payload := randomBytes(t, size)
	ts := httptest.NewUnstartedServer(nil)
	ts.Listener = smallBufferListener{ts.Listener}
	ts.Config = newHTTPServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(payload)
	}), httpTimeouts{header: steadyLimit, progress: steadyLimit, idle: time.Minute})
	ts.StartTLS()
	t.Cleanup(ts.Close)

	tr := ts.Client().Transport.(*http.Transport).Clone()
	tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := (&net.Dialer{}).DialContext(ctx, network, addr)
		if tc, ok := c.(*net.TCPConn); ok {
			_ = tc.SetReadBuffer(64 << 10)
		}
		return c, err
	}
	client := &http.Client{Transport: tr}
	t.Cleanup(tr.CloseIdleConnections)

	start := time.Now()
	resp, err := client.Get(ts.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	// At most 32 KiB every 10ms: at least 2.5s for the payload, with each
	// pause a small fraction of the limit.
	n, err := drain(&pacedReader{r: resp.Body, chunk: 32 << 10, pause: 10 * time.Millisecond}, 32<<10)
	if err != nil {
		t.Fatalf("response cut off after %d bytes and %v: %v", n, time.Since(start), err)
	}
	if n != size {
		t.Fatalf("got %d bytes, want %d", n, size)
	}
	if elapsed := time.Since(start); elapsed < 2*steadyLimit {
		t.Fatalf("download took %v; the test needs it to outlast the %v limit", elapsed, steadyLimit)
	}
}

// drain reads r to the end in reads of bufSize, which io.Copy into
// io.Discard would split into smaller ones.
func drain(r io.Reader, bufSize int) (int64, error) {
	buf := make([]byte, bufSize)
	var n int64
	for {
		m, err := r.Read(buf)
		n += int64(m)
		if err == io.EOF {
			return n, nil
		}
		if err != nil {
			return n, err
		}
	}
}
