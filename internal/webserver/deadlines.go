package webserver

import (
	"bufio"
	"errors"
	"io"
	"net"
	"net/http"
	"time"
)

// withProgressDeadlines bounds how long a request can stay open by the
// progress its transfer makes, instead of by the whole request's duration.
//
// http.Server's ReadTimeout and WriteTimeout are whole-request deadlines: a
// sandbox tarball that takes longer than them to transfer is cut off however
// steadily it moves. Here each read and each write of at most progressChunk
// bytes gets its own deadline, set just before it starts, so a transfer may
// take as long as it takes and a peer that stops reading or sending is still
// dropped after limit. A request body must also arrive at minProgressBytes per
// limit spent waiting on it.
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
		var body *progressBody
		if r.Body != nil && r.Body != http.NoBody {
			body = &progressBody{ReadCloser: r.Body, rc: rc, limit: limit}
			r.Body = body
		}
		pw := &progressWriter{ResponseWriter: w, rc: rc, limit: limit}
		next.ServeHTTP(pw, r)

		// After the handler returns, the server discards what it left of the
		// body (up to 256 KiB, or a chunked body to its end) and then flushes
		// the response. Errors are ignored: a hijacked connection takes no
		// deadlines.
		writeLimit := limit
		if body != nil && !body.finished {
			if body.slow {
				// Already below the minimum rate: discard nothing more.
				_ = rc.SetReadDeadline(time.Now())
			} else {
				_ = rc.SetReadDeadline(time.Now().Add(limit))
			}
			// The flush waits for the discard.
			writeLimit = 2 * limit
		}
		// A handler that wrote, then worked longer than limit before
		// returning, would otherwise have that flush fail on a stale deadline.
		_ = rc.SetWriteDeadline(time.Now().Add(writeLimit))
	})
}

// minProgressBytes is the least a request body must deliver for each limit of
// time a reader spends waiting on it. With the production limit of 60s that is
// about 1 KiB/s; a sandbox upload moves at network or disk speed, orders of
// magnitude faster, and one that drops below 1 KiB/s for a whole minute of
// waiting has stopped. Only time spent inside Read counts, so a handler that
// works between reads is not charged for it.
//
// Response writes need no separate floor: each write of up to progressChunk
// bytes must finish within limit, and once the socket buffers are full that is
// already progressChunk bytes per limit.
const minProgressBytes = 64 << 10

// errBelowMinimumRate ends a request body that arrives slower than
// minProgressBytes per limit.
var errBelowMinimumRate = errors.New("request body arrived below the minimum rate")

// progressBody sets the connection's read deadline before each read of the
// request body, and ends the body if it arrives below the minimum rate.
type progressBody struct {
	io.ReadCloser
	rc    *http.ResponseController
	limit time.Duration

	// finished is set once a read of the body has returned an error or EOF.
	finished bool
	// slow is set when the body fell below the minimum rate.
	slow bool
	// waited and got are the time spent in reads and the bytes they returned
	// since the rate was last checked.
	waited time.Duration
	got    int
}

func (b *progressBody) Read(p []byte) (int, error) {
	if b.slow {
		return 0, errBelowMinimumRate
	}
	// Once the body is exhausted the server starts its own read on the
	// connection to notice the client going away. A deadline set now would
	// fire on that read and cancel the request's context, so stop setting
	// them.
	if b.finished {
		return b.ReadCloser.Read(p)
	}
	start := time.Now()
	_ = b.rc.SetReadDeadline(start.Add(b.limit))
	n, err := b.ReadCloser.Read(p)
	if err != nil {
		b.finished = true
		return n, err
	}
	b.waited += time.Since(start)
	b.got += n
	if b.waited >= b.limit {
		if b.got < minProgressBytes {
			b.slow = true
			return n, errBelowMinimumRate
		}
		b.waited, b.got = 0, 0
	}
	return n, nil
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

// progressChunk bounds how much one write deadline covers. A single Write of
// a large buffer (a compressor's block, io.Copy through a WriterTo, a
// marshalled body) is sent in pieces of this size, each with a fresh
// deadline, so the limit measures progress and not the size of the buffer.
const progressChunk = 64 << 10

func (w *progressWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		w.extend()
		return w.ResponseWriter.Write(p)
	}
	written := 0
	for len(p) > 0 {
		chunk := p[:min(len(p), progressChunk)]
		w.extend()
		n, err := w.ResponseWriter.Write(chunk)
		written += n
		if err != nil {
			return written, err
		}
		p = p[n:]
	}
	return written, nil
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
