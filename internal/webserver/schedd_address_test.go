package webserver

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	condorconfig "github.com/htcondor/golang-htcondor/config"
)

func loadTestConfig(t *testing.T, text string) *ServerConfig {
	t.Helper()
	cfg, err := condorconfig.NewFromReader(strings.NewReader(text))
	if err != nil {
		t.Fatalf("config: %v", err)
	}
	sc, err := LoadConfig(cfg)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	return sc
}

// TestScheddAddressFromSpool: with only LOG and SPOOL set, the schedd's
// address comes from $(SPOOL)/.schedd_address, HTCondor's default
// SCHEDD_ADDRESS_FILE, and keeps its ?sock= for the shared port.
func TestScheddAddressFromSpool(t *testing.T) {
	dir := t.TempDir()
	spool, logd := filepath.Join(dir, "spool"), filepath.Join(dir, "log")
	for _, d := range []string{spool, logd} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	sinful := "<192.0.2.7:9618?addrs=192.0.2.7-9618&alias=ap.example&sock=schedd_1234_abcd>"
	if err := os.WriteFile(filepath.Join(spool, ".schedd_address"), []byte(sinful+"\n$CondorVersion: 25.0.0 $\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	sc := loadTestConfig(t, "SPOOL = "+spool+"\nLOG = "+logd+"\n")
	if sc.ScheddAddr != sinful {
		t.Errorf("ScheddAddr = %q, want %q", sc.ScheddAddr, sinful)
	}
}

// TestScheddAddressFileKnob: SCHEDD_ADDRESS_FILE names the file.
func TestScheddAddressFileKnob(t *testing.T) {
	path := filepath.Join(t.TempDir(), "addr")
	sinful := "<192.0.2.8:9618?sock=schedd_x>"
	if err := os.WriteFile(path, []byte(sinful+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	sc := loadTestConfig(t, "SPOOL = "+t.TempDir()+"\nSCHEDD_ADDRESS_FILE = "+path+"\n")
	if sc.ScheddAddr != sinful {
		t.Errorf("ScheddAddr = %q, want %q", sc.ScheddAddr, sinful)
	}
}
