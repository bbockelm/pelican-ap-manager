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

func main() {
	socket := flag.String("socket", "", "pelican-man hook socket (default: PELICAN_MANAGER_HOOK_SOCKET from the HTCondor configuration)")
	timeout := flag.Duration("timeout", 75*time.Second, "give up waiting for pelican-man after this long")
	showVersion := flag.Bool("version", false, "print the version and exit")
	flag.Parse()
	if *showVersion {
		fmt.Println("pelican-shadow-hook", version)
		return
	}
	ad := run(os.Stdin, *socket, *timeout)
	if _, err := io.WriteString(os.Stdout, ad.MarshalOld()); err != nil {
		fmt.Fprintln(os.Stderr, "pelican-shadow-hook:", err)
	}
}

// run returns the job-ad updates for the job ad on in. It never fails: any
// problem becomes a diagnostic.
func run(in io.Reader, socket string, timeout time.Duration) *classad.ClassAd {
	data, err := io.ReadAll(io.LimitReader(in, maxJobAdBytes))
	if err != nil {
		return diagnostic(shadowhook.StatusError, "reading the job ad: "+err.Error())
	}
	jobAd, err := classad.ParseOld(string(data))
	if err != nil {
		return diagnostic(shadowhook.StatusError, "parsing the job ad: "+err.Error())
	}
	req, err := shadowhook.RequestFromJobAd(jobAd)
	if err != nil {
		return diagnostic(shadowhook.StatusError, err.Error())
	}
	if socket == "" {
		socket = socketFromConfig()
	}
	if socket == "" {
		return diagnostic(shadowhook.StatusUnavailable, "no pelican-man hook socket configured")
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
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
func socketFromConfig() string {
	cfg, err := condorconfig.New()
	if err != nil {
		return ""
	}
	if v, ok := cfg.Get("PELICAN_MANAGER_HOOK_SOCKET"); ok {
		return strings.TrimSpace(v)
	}
	if lock, ok := cfg.Get("LOCK"); ok && strings.TrimSpace(lock) != "" {
		return filepath.Join(strings.TrimSpace(lock), shadowhook.DefaultSocketName)
	}
	return ""
}
