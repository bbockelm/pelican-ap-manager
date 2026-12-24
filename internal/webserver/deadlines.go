package webserver

import (
	"bufio"
	"io"
	"net"
	"net/http"
	"time"
)

// withProgressDeadlines bounds how long any single read of the request body or
// write of the response may wait on the peer, instead of bounding the whole
// request.
//
// http.Server's ReadTimeout and WriteTimeout are whole-request deadlines: a
// sandbox tarball that takes longer than them to transfer is cut off however
// steadily it moves. Here each read and each write gets its own deadline, set
// just before it starts, so a transfer may take as long as it takes and a peer
// that stops reading or sending is still dropped after limit.
//
// The deadline is set before an I/O call and not after the last one, so time
// the handler spends working between calls is not charged to the peer. That
// keeps golang-htcondor's long-polls under /api/ working: they write nothing
// until the answer is ready.
//
// This relies on HTTP/1 connection deadlines; newHTTPServer serves HTTP/1 only.
func withProgressDeadlines(next http.Handler, limit time.Duration) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rc := http.NewResponseController(w)
		if r.Body != nil && r.Body != http.NoBody {
			r.Body = &progressBody{ReadCloser: r.Body, rc: rc, limit: limit}
		}
		pw := &progressWriter{ResponseWriter: w, rc: rc, limit: limit}
		next.ServeHTTP(pw, r)
		// The server flushes what the handler left buffered after it returns.
		// A handler that wrote, then worked longer than limit before
		// returning, would otherwise have that flush fail on a stale
		// deadline. Errors are ignored: a hijacked connection takes none.
		_ = rc.SetWriteDeadline(time.Now().Add(limit))
	})
}

// progressBody sets the connection's read deadline before each read of the
// request body.
type progressBody struct {
	io.ReadCloser
	rc    *http.ResponseController
	limit time.Duration
	done  bool
}

func (b *progressBody) Read(p []byte) (int, error) {
	// Once the body is exhausted the server starts its own read on the
	// connection to notice the client going away. A deadline set now would
	// fire on that read and cancel the request's context, so stop setting
	// them.
	if !b.done {
		_ = b.rc.SetReadDeadline(time.Now().Add(b.limit))
	}
	n, err := b.ReadCloser.Read(p)
	if err != nil {
		b.done = true
	}
	return n, err
}

// progressWriter sets the connection's write deadline before each write or
// flush of the response.
//
// Handlers reach the underlying writer through Unwrap (http.ResponseController)
// or through the Flusher and Hijacker interfaces; golang-htcondor uses both.
type progressWriter struct {
	http.ResponseWriter
	rc    *http.ResponseController
	limit time.Duration
}

func (w *progressWriter) extend() {
	_ = w.rc.SetWriteDeadline(time.Now().Add(w.limit))
}

func (w *progressWriter) Write(p []byte) (int, error) {
	w.extend()
	return w.ResponseWriter.Write(p)
}

func (w *progressWriter) WriteHeader(code int) {
	w.extend()
	w.ResponseWriter.WriteHeader(code)
}

func (w *progressWriter) Flush() {
	w.extend()
	_ = w.rc.Flush()
}

func (w *progressWriter) FlushError() error {
	w.extend()
	return w.rc.Flush()
}

func (w *progressWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return w.rc.Hijack()
}

func (w *progressWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

var (
	_ http.Flusher  = (*progressWriter)(nil)
	_ http.Hijacker = (*progressWriter)(nil)
)
