// Command pelican-shadow-hook is an HTCondor shadow prepare-job hook
// (<KEYWORD>_HOOK_SHADOW_PREPARE_JOB). It reads the job ad on stdin, asks
// pelican-man (over its local Unix socket) to prepare the job's Pelican
// inputs for the execution point the job matched, and prints the job-ad
// updates: preferred caches, their TLS key pins and the inputs' expected
// checksums, plus PelicanHook* diagnostics.
//
// It is advisory. If pelican-man is unreachable, slow or answers with an
// error, the hook prints only diagnostics and exits 0, and the job starts as
// it would have without it. It fails the start (HookStatusCode) only when
// pelican-man proves the job would receive an input with the wrong checksum.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/bbockelm/pelican-ap-manager/internal/shadowhook"
	condorconfig "github.com/htcondor/golang-htcondor/config"
)

// version is stamped at build time (see the Makefile).
var version = "dev"

// maxJobAdBytes bounds the job ad read from stdin.
const maxJobAdBytes = 16 << 20

const (
	// shadowDefaultTimeout is HTCondor's default for
	// <KEYWORD>_HOOK_SHADOW_PREPARE_JOB_TIMEOUT, in seconds.
	shadowDefaultTimeout = 120
	// timeoutMargin is how far below the shadow's hook timeout the hook
	// gives up, so it exits before the shadow kills it.
	timeoutMargin = 5 * time.Second
	// fallbackTimeout is used when the HTCondor configuration is unreadable.
	fallbackTimeout = 25 * time.Second
)

func main() {
	os.Exit(mainWith(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

// mainWith runs the hook and returns its exit status. It is 0 except for a
// bad command line; a panic prints a diagnostic and still returns 0, since
// the shadow holds the job when a hook exits non-zero.
func mainWith(args []string, stdin io.Reader, stdout, stderr io.Writer) (code int) {
	start := time.Now()
	defer func() {
		if r := recover(); r != nil {
			_, _ = io.WriteString(stdout, diagnostic(shadowhook.StatusError, fmt.Sprintf("internal error: %v", r)).MarshalOld())
			code = 0
		}
	}()
	fs := flag.NewFlagSet("pelican-shadow-hook", flag.ContinueOnError)
	fs.SetOutput(stderr)
	socket := fs.String("socket", "", "pelican-man hook socket (default: PELICAN_MANAGER_HOOK_SOCKET from the HTCondor configuration)")
	timeout := fs.Duration("timeout", 0, "give up waiting for pelican-man after this long (default: the shadow's hook timeout less 5s)")
	showVersion := fs.Bool("version", false, "print the version and exit")
	if err := fs.Parse(args); err != nil {
		_, _ = io.WriteString(stdout, diagnostic(shadowhook.StatusError, "bad command line: "+err.Error()).MarshalOld())
		return 0
	}
	if *showVersion {
		_, _ = fmt.Fprintln(stdout, "pelican-shadow-hook", version)
		return 0
	}
	var cfg *condorconfig.Config
	if *socket == "" || *timeout <= 0 {
		if c, err := condorconfig.New(); err == nil {
			cfg = c
		}
	}
	if *socket == "" && cfg != nil {
		*socket = socketFromConfig(cfg.Get)
	}
	if *timeout <= 0 {
		*timeout = fallbackTimeout
		if cfg != nil {
			*timeout = defaultTimeout(cfg.Get)
		}
	}
	ad := runUntil(stdin, *socket, start.Add(*timeout))
	if _, err := io.WriteString(stdout, ad.MarshalOld()); err != nil {
		_, _ = fmt.Fprintln(stderr, "pelican-shadow-hook:", err)
	}
	return 0
}

// defaultTimeout is the shadow's timeout for this hook less timeoutMargin.
// The keyword is SHADOW_JOB_HOOK_KEYWORD, else
// SHADOW_DEFAULT_JOB_HOOK_KEYWORD, else PELICAN; a job's own HookKeyword is
// not considered.
func defaultTimeout(get func(string) (string, bool)) time.Duration {
	keyword := "PELICAN"
	for _, m := range []string{"SHADOW_JOB_HOOK_KEYWORD", "SHADOW_DEFAULT_JOB_HOOK_KEYWORD"} {
		if v, ok := get(m); ok && strings.TrimSpace(v) != "" {
			keyword = strings.TrimSpace(v)
			break
		}
	}
	secs := shadowDefaultTimeout
	if v, ok := get(keyword + "_HOOK_SHADOW_PREPARE_JOB_TIMEOUT"); ok {
		if n, err := strconv.Atoi(strings.TrimSpace(v)); err == nil && n > 0 {
			secs = n
		}
	}
	return max(time.Duration(secs)*time.Second-timeoutMargin, time.Second)
}

// run is runUntil with a deadline timeout from now.
func run(in io.Reader, socket string, timeout time.Duration) *classad.ClassAd {
	return runUntil(in, socket, time.Now().Add(timeout))
}

// runUntil returns the job-ad updates for the job ad on in, by deadline. It
// never fails: any problem becomes a diagnostic.
func runUntil(in io.Reader, socket string, deadline time.Time) *classad.ClassAd {
	type parsed struct {
		req shadowhook.Request
		err error
	}
	got := make(chan parsed, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				got <- parsed{err: fmt.Errorf("internal error: %v", r)}
			}
		}()
		data, err := io.ReadAll(io.LimitReader(in, maxJobAdBytes))
		if err != nil {
			got <- parsed{err: fmt.Errorf("reading the job ad: %w", err)}
			return
		}
		jobAd, err := classad.ParseOld(string(data))
		if err != nil {
			got <- parsed{err: fmt.Errorf("parsing the job ad: %w", err)}
			return
		}
		req, err := shadowhook.RequestFromJobAd(jobAd)
		got <- parsed{req: req, err: err}
	}()
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	var req shadowhook.Request
	select {
	case p := <-got:
		if p.err != nil {
			return diagnostic(shadowhook.StatusError, p.err.Error())
		}
		req = p.req
	case <-ctx.Done():
		return diagnostic(shadowhook.StatusError, "timed out reading the job ad")
	}
	if socket == "" {
		return diagnostic(shadowhook.StatusUnavailable, "no pelican-man hook socket configured")
	}
	req.DeadlineUnixMilli = deadline.UnixMilli()
	resp, err := shadowhook.Call(ctx, socket, req)
	if err != nil {
		return diagnostic(shadowhook.StatusUnavailable, "pelican-man: "+err.Error())
	}
	out, _ := shadowhook.BuildAd(resp)
	return out
}

func diagnostic(status, msg string) *classad.ClassAd {
	ad, _ := shadowhook.BuildAd(shadowhook.Response{Status: status, Message: msg})
	return ad
}

// socketFromConfig reads PELICAN_MANAGER_HOOK_SOCKET, defaulting as
// pelican-man does to $(LOCK)/pelican_man_hook.sock.
func socketFromConfig(get func(string) (string, bool)) string {
	if v, ok := get("PELICAN_MANAGER_HOOK_SOCKET"); ok {
		return strings.TrimSpace(v)
	}
	if lock, ok := get("LOCK"); ok && strings.TrimSpace(lock) != "" {
		return filepath.Join(strings.TrimSpace(lock), shadowhook.DefaultSocketName)
	}
	return ""
}
