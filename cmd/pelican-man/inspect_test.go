package main

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

// TestLastSkipComesFromTheDaemonsAds: the schedd records no time for a skip,
// so -limits takes it from what pelican-man published, by limit UUID, for
// static rules and for the control loop's per-pair limits alike.
func TestLastSkipComesFromTheDaemonsAds(t *testing.T) {
	hit := time.Now().Add(-90 * time.Second).Unix()
	path := filepath.Join(t.TempDir(), "pelican_info.json")
	info := `[
 {"MyType": "PelicanLimit", "Origin": "static", "RuleName": "a", "StaticLimitUUID": "u-static", "StaticLimitLastHit": ` + itoa(hit) + `},
 {"MyType": "PelicanSummary", "ControlLimitUUID": "u-pair", "ControlLimitLastHit": ` + itoa(hit) + `}
]`
	if err := os.WriteFile(path, []byte(info), 0o600); err != nil {
		t.Fatal(err)
	}
	st, err := readInfoStatus(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, uuid := range []string{"u-static", "u-pair"} {
		if got := lastSkipText(3, st.lastHit, uuid); got != relativeTime(hit) {
			t.Errorf("%s: LAST SKIP = %q, want %q", uuid, got, relativeTime(hit))
		}
	}
	if got := lastSkipText(3, st.lastHit, "someone-elses"); got != "-" {
		t.Errorf("untracked limit: LAST SKIP = %q, want -", got)
	}
	if got := lastSkipText(0, st.lastHit, "u-static"); got != "never" {
		t.Errorf("no skips: LAST SKIP = %q, want never", got)
	}
}

func itoa(n int64) string { return strconv.FormatInt(n, 10) }
