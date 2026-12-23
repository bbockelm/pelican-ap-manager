package shadowhook

import (
	"strings"

	"github.com/PelicanPlatform/classad/classad"
)

// Size caps on what the hook adds to the job ad.
const (
	// AttrCap bounds each list attribute's value.
	AttrCap = 8 << 10
	// TotalCap bounds the three list attributes together.
	TotalCap = 24 << 10
)

// AdResult says what BuildAd left out.
type AdResult struct {
	ChecksumsDropped int
	PinsDropped      int
	CachesDropped    int
}

// BuildAd renders a Response as the job-ad updates the hook prints. List
// attributes are filled entry by entry up to AttrCap, and together up to
// TotalCap, in the order caches, pins, checksums; entries that do not fit are
// dropped whole and counted, so no value is ever truncated mid-syntax. A
// failed response also sets HookStatusCode and HookStatusMessage.
func BuildAd(r Response) (*classad.ClassAd, AdResult) {
	ad := classad.New()
	var res AdResult
	budget := TotalCap

	status := r.Status
	if status == "" {
		status = StatusError
	}
	ad.InsertAttrString(AttrHookStatus, status)
	if r.Message != "" {
		ad.InsertAttrString(AttrHookMessage, r.Message)
	}
	if r.Sandbox != "" {
		ad.InsertAttrString(AttrHookSandbox, r.Sandbox)
	}
	if r.LocationSource != "" {
		ad.InsertAttrString(AttrHookLocationSource, r.LocationSource)
	}
	ad.InsertAttr(AttrHookCachesChosen, int64(r.CachesChosen))
	if r.Prestage != "" {
		ad.InsertAttrString(AttrHookPrestage, r.Prestage)
	}
	if r.CacheMismatches > 0 {
		ad.InsertAttr(AttrHookCacheMismatches, int64(r.CacheMismatches))
	}

	// Caches: keep the trailing "+" whatever is dropped.
	if len(r.Caches) > 0 {
		limit := min(AttrCap, budget)
		suffix := ""
		if r.DirectorFallback {
			suffix = ", +"
		}
		var kept []string
		size := len(suffix)
		for _, c := range r.Caches {
			add := len(c)
			if len(kept) > 0 {
				add += 2
			}
			if size+add > limit {
				res.CachesDropped++
				continue
			}
			kept = append(kept, c)
			size += add
		}
		if v, err := EncodeCaches(kept, r.DirectorFallback); err == nil {
			ad.InsertAttrString(AttrPreferredCaches, v)
			budget -= len(v)
		}
	}

	if v, dropped := joinCapped(len(r.Pins), func(i int) (string, bool) { return EncodePinEntry(r.Pins[i]) }, min(AttrCap, budget)); v != "" || dropped > 0 {
		res.PinsDropped = dropped
		if v != "" {
			ad.InsertAttrString(AttrCachePins, v)
			budget -= len(v)
		}
	}
	if v, dropped := joinCapped(len(r.Checksums), func(i int) (string, bool) { return EncodeChecksumEntry(r.Checksums[i]) }, min(AttrCap, budget)); v != "" || dropped > 0 {
		res.ChecksumsDropped = dropped
		if v != "" {
			ad.InsertAttrString(AttrExpectedChecksums, v)
		}
	}
	if res.PinsDropped > 0 {
		ad.InsertAttr(AttrHookPinsDropped, int64(res.PinsDropped))
	}
	if res.ChecksumsDropped > 0 {
		ad.InsertAttr(AttrHookChecksumsDropped, int64(res.ChecksumsDropped))
	}

	if r.Status == StatusFailed {
		ad.InsertAttr(AttrHookStatusCode, FailureStatusCode)
		msg := r.Message
		if msg == "" {
			msg = "pelican-man: an input would be received with the wrong checksum"
		}
		ad.InsertAttrString(AttrHookStatusMessage, msg)
	}
	return ad, res
}

// joinCapped joins the encodable entries with "; " while the result stays
// within limit, and counts the entries left out (unencodable or over).
func joinCapped(n int, entry func(int) (string, bool), limit int) (string, int) {
	var b strings.Builder
	dropped := 0
	for i := 0; i < n; i++ {
		e, ok := entry(i)
		if !ok {
			dropped++
			continue
		}
		add := len(e)
		if b.Len() > 0 {
			add += 2
		}
		if b.Len()+add > limit {
			dropped++
			continue
		}
		if b.Len() > 0 {
			b.WriteString("; ")
		}
		b.WriteString(e)
	}
	return b.String(), dropped
}
