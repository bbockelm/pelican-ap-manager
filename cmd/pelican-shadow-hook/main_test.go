package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bbockelm/pelican-ap-manager/internal/shadowhook"
)

const jobAd = `ClusterId = 7
ProcId = 0
Owner = "alice"
TransferInput = "osdf:///ns/a"
`

func TestHookExitsCleanlyWhenPelicanManIsDown(t *testing.T) {
	sock := filepath.Join(t.TempDir(), "missing.sock")
	start := time.Now()
	ad := run(strings.NewReader(jobAd), sock, 5*time.Second)
	if time.Since(start) > 2*time.Second {
		t.Errorf("took %s", time.Since(start))
	}
	if st, _ := ad.EvaluateAttrString(shadowhook.AttrHookStatus); st != shadowhook.StatusUnavailable {
		t.Errorf("status %q", st)
	}
	for _, attr := range []string{shadowhook.AttrHookStatusCode, shadowhook.AttrPreferredCaches, shadowhook.AttrExpectedChecksums} {
		if _, ok := ad.Lookup(attr); ok {
			t.Errorf("%s set while pelican-man is down", attr)
		}
	}
}

func TestHookSurvivesABadJobAd(t *testing.T) {
	ad := run(strings.NewReader("this is not = = a classad ["), "/nonexistent", time.Second)
	if st, _ := ad.EvaluateAttrString(shadowhook.AttrHookStatus); st != shadowhook.StatusError {
		t.Errorf("status %q", st)
	}
	if _, ok := ad.Lookup(shadowhook.AttrHookStatusCode); ok {
		t.Error("HookStatusCode set")
	}
}

func TestHookStaleSocketFile(t *testing.T) {
	// A socket path that is a regular file: connection refused, still exit 0.
	path := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	ad := run(strings.NewReader(jobAd), path, time.Second)
	if st, _ := ad.EvaluateAttrString(shadowhook.AttrHookStatus); st != shadowhook.StatusUnavailable {
		t.Errorf("status %q", st)
	}
}
