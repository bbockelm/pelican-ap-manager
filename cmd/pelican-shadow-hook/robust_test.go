package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/bbockelm/pelican-ap-manager/internal/shadowhook"
)

// panicOnceWriter panics on its first write, as a bug in the hook would.
type panicOnceWriter struct {
	buf      bytes.Buffer
	panicked bool
}

func (w *panicOnceWriter) String() string { return w.buf.String() }

func (w *panicOnceWriter) Write(p []byte) (int, error) {
	if !w.panicked {
		w.panicked = true
		panic("boom")
	}
	return w.buf.Write(p)
}

func TestPanicPrintsDiagnosticAndExitsZero(t *testing.T) {
	out := &panicOnceWriter{}
	code := mainWith([]string{"-socket", "/nonexistent", "-timeout", "1s"}, strings.NewReader(jobAd), out, io.Discard)
	if code != 0 {
		t.Errorf("exit status %d after a panic; the shadow would hold the job", code)
	}
	ad, err := classad.ParseOld(out.String())
	if err != nil {
		t.Fatalf("output %q: %v", out.String(), err)
	}
	if st, _ := ad.EvaluateAttrString(shadowhook.AttrHookStatus); st != shadowhook.StatusError {
		t.Errorf("status %q", st)
	}
	if _, ok := ad.Lookup(shadowhook.AttrHookStatusCode); ok {
		t.Error("HookStatusCode set after a panic")
	}
}

type panicReader struct{}

func (panicReader) Read([]byte) (int, error) { panic("read boom") }

func TestPanicReadingTheJobAdIsADiagnostic(t *testing.T) {
	ad := run(panicReader{}, "/nonexistent", time.Second)
	if st, _ := ad.EvaluateAttrString(shadowhook.AttrHookStatus); st != shadowhook.StatusError {
		t.Errorf("status %q", st)
	}
}

func TestBadCommandLineExitsZero(t *testing.T) {
	var out bytes.Buffer
	if code := mainWith([]string{"-no-such-flag"}, strings.NewReader(jobAd), &out, io.Discard); code != 0 {
		t.Errorf("exit status %d", code)
	}
	if !strings.Contains(out.String(), shadowhook.AttrHookStatus) {
		t.Errorf("no diagnostic in %q", out.String())
	}
}

func TestDefaultTimeoutSitsBelowShadowTimeout(t *testing.T) {
	cases := []struct {
		cfg  map[string]string
		want time.Duration
	}{
		{map[string]string{}, 115 * time.Second},
		{map[string]string{"PELICAN_HOOK_SHADOW_PREPARE_JOB_TIMEOUT": "90"}, 85 * time.Second},
		{map[string]string{"SHADOW_JOB_HOOK_KEYWORD": "PEL", "PEL_HOOK_SHADOW_PREPARE_JOB_TIMEOUT": "30", "PELICAN_HOOK_SHADOW_PREPARE_JOB_TIMEOUT": "90"}, 25 * time.Second},
		{map[string]string{"SHADOW_DEFAULT_JOB_HOOK_KEYWORD": "PEL", "PEL_HOOK_SHADOW_PREPARE_JOB_TIMEOUT": "3"}, time.Second},
	}
	for _, c := range cases {
		get := func(k string) (string, bool) { v, ok := c.cfg[k]; return v, ok }
		if got := defaultTimeout(get); got != c.want {
			t.Errorf("%v: %s, want %s", c.cfg, got, c.want)
		}
	}
}

// TestRequestCarriesTheDeadline: pelican-man is told when the hook gives
// up, so it can answer before then whatever its own budget.
func TestRequestCarriesTheDeadline(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "shook-dl-")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	sock := filepath.Join(dir, "s")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	got := make(chan shadowhook.Request, 1)
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req shadowhook.Request
		_ = json.NewDecoder(r.Body).Decode(&req)
		got <- req
		_ = json.NewEncoder(w).Encode(shadowhook.Response{Status: shadowhook.StatusOK})
	}), ReadHeaderTimeout: time.Second}
	go func() { _ = srv.Serve(ln) }()
	defer func() { _ = srv.Close() }()

	deadline := time.Now().Add(3 * time.Second)
	ad := runUntil(strings.NewReader(jobAd), sock, deadline)
	if st, _ := ad.EvaluateAttrString(shadowhook.AttrHookStatus); st != shadowhook.StatusOK {
		t.Fatalf("status %q", st)
	}
	if req := <-got; req.DeadlineUnixMilli != deadline.UnixMilli() {
		t.Errorf("request deadline %d, want %d", req.DeadlineUnixMilli, deadline.UnixMilli())
	}
}
