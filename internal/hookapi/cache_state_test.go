package hookapi

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/bbockelm/pelican-ap-manager/internal/shadowhook"
)

// TestLookupCachesDropExpiredEntries: p.origins and p.sorts (keyed by the
// EP-supplied hint) drop expired entries, as p.sums does.
func TestLookupCachesDropExpiredEntries(t *testing.T) {
	f := newFakeFed(t)
	cfg := testConfig()
	cfg.RequestRate = 10000
	cfg.ChecksumTTL = time.Minute
	p := f.preparer(t, cfg)
	now := time.Now()
	p.now = func() time.Time { return now }
	for batch := 0; batch < 5; batch++ {
		var in []string
		for i := 0; i < 100; i++ {
			in = append(in, fmt.Sprintf("osdf:///test/b%d/o%d", batch, i))
		}
		hint := fmt.Sprintf("lat=%d,long=1", batch)
		p.Prepare(context.Background(), testJob(strings.Join(in, ",")), locationEP(hint))
		now = now.Add(time.Hour) // everything earlier has expired
	}
	p.cacheMu.Lock()
	defer p.cacheMu.Unlock()
	t.Logf("origins %d, sums %d, sort keys %d", len(p.origins), len(p.sums), len(p.sorts))
	if len(p.origins) > 100 || len(p.sorts) > 1 {
		t.Errorf("expired entries retained: origins %d (live 100), sort keys %d (live 1)", len(p.origins), len(p.sorts))
	}
}

// TestMutatedObjectGetsNewChecksumAfterDefaultTTL: an object rewritten at
// the origin is announced with its old checksum for at most the default
// ChecksumTTL (30s) -- the remaining race -- and with the new one after.
func TestMutatedObjectGetsNewChecksumAfterDefaultTTL(t *testing.T) {
	f := newFakeFed(t)
	p := f.preparer(t, testConfig())
	now := time.Now()
	p.now = func() time.Time { return now }
	job := testJob("osdf:///test/a.txt")
	p.Prepare(context.Background(), job, shadowhook.EPInfo{})
	f.set(func(f *fakeFed) { f.originDigest = "crc32c=99999999" }) // object rewritten
	now = now.Add(31 * time.Second)
	resp := p.Prepare(context.Background(), job, shadowhook.EPInfo{})
	if len(resp.Checksums) != 1 {
		t.Fatalf("checksums %+v", resp.Checksums)
	}
	if len(resp.Checksums) == 1 && resp.Checksums[0].Values[0].Value != "99999999" {
		t.Errorf("emitted %s for an object the origin now reports as 99999999", resp.Checksums[0].Values[0].Value)
	}
}
