package condor

import (
	"context"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"

	"github.com/bbockelm/pelican-ap-manager/internal/state"
)

// Clusters run concurrently, so a run of an older cluster can be written after
// a newer cluster's. Read from a complete tail, that row is new even though its
// ID is below the cursor, and it must not be dropped.
func TestTailedRowsOfAnOlderClusterAreKept(t *testing.T) {
	c, err := NewMirrorClient(&stubClient{}, MirrorConfig{
		Address: "127.0.0.1:1",
		Config:  testCondorConfig(t),
		Watch:   true,
	})
	if err != nil {
		t.Fatalf("NewMirrorClient: %v", err)
	}
	m := c.(*mirrorClient)
	m.query = func(context.Context, string, string) ([]string, error) {
		t.Error("queried with a complete tail")
		return nil, nil
	}
	m.convertTransfer = func(ad *classad.ClassAd) ([]TransferRecord, state.EpochID) {
		id := epochFromAd(ad)
		return []TransferRecord{{EpochID: id}}, id
	}
	m.convertJob = func(ad *classad.ClassAd) (*JobEpochRecord, state.EpochID) {
		id := epochFromAd(ad)
		return &JobEpochRecord{EpochID: id}, id
	}
	row := func(cluster, proc int) string {
		ad := classad.New()
		ad.InsertAttr("ClusterId", int64(cluster))
		ad.InsertAttr("ProcId", int64(proc))
		ad.InsertAttr("RunInstanceID", int64(0))
		ad.InsertAttrString("EpochAdType", "INPUT")
		return ad.String()
	}
	since := state.EpochID{ClusterID: 43, ProcID: 0}
	late := state.EpochID{ClusterID: 42, ProcID: 5}

	for _, w := range []*archiveWatcher{m.transferWatch, m.jobWatch} {
		w.running, w.live = true, true
		w.drain() // the first read's gap, already covered by a query
		w.append(row(43, 1))
		w.append(row(42, 5)) // written after 43.1
	}

	transfers, newest, err := m.fetchTransfersFromMirror(context.Background(), since, time.Time{})
	if err != nil {
		t.Fatalf("fetchTransfersFromMirror: %v", err)
	}
	if !hasTransfer(transfers, late) || len(transfers) != 2 {
		t.Errorf("transfers = %+v, want 43.1 and 42.5", transfers)
	}
	if want := (state.EpochID{ClusterID: 43, ProcID: 1}); newest != want {
		t.Errorf("newest = %v, want %v", newest, want)
	}

	jobs, _, err := m.fetchFromMirror(context.Background(), since, time.Time{})
	if err != nil {
		t.Fatalf("fetchFromMirror: %v", err)
	}
	found := false
	for _, j := range jobs {
		found = found || j.EpochID == late
	}
	if !found || len(jobs) != 2 {
		t.Errorf("jobs = %+v, want 43.1 and 42.5", jobs)
	}
}

func hasTransfer(recs []TransferRecord, id state.EpochID) bool {
	for _, r := range recs {
		if r.EpochID == id {
			return true
		}
	}
	return false
}
