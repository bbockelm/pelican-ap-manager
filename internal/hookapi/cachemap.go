package hookapi

import (
	"sort"
	"time"

	"github.com/bbockelm/pelican-ap-manager/internal/sandboxcheck"
)

// objectKey names an object the way the Pelican plugin keys
// PelicanExpectedChecksums: pelican://<federation discovery host>/<path>,
// with :443 implicit and the path's case kept. osdf:///x, osdf://x and
// pelican://<osdf discovery host>/x are one object. Empty when the input's
// federation may not be contacted.
func objectKey(prober *sandboxcheck.Prober, in sandboxcheck.InputURL) string {
	fed := prober.FederationKey(in)
	if fed == "" {
		return ""
	}
	return "pelican://" + fed + in.Path
}

// prune makes room for one insert into m: it drops the entries expired at
// now and, at limit, the entries closest to expiry until a tenth of limit is
// free. Caller holds the lock guarding m.
func prune[K comparable, V any](m map[K]V, now time.Time, expires func(V) time.Time, limit int) {
	for k, v := range m {
		if !now.Before(expires(v)) {
			delete(m, k)
		}
	}
	if len(m) < limit {
		return
	}
	type kv struct {
		k   K
		exp time.Time
	}
	all := make([]kv, 0, len(m))
	for k, v := range m {
		all = append(all, kv{k, expires(v)})
	}
	sort.Slice(all, func(a, b int) bool { return all[a].exp.Before(all[b].exp) })
	for _, e := range all[:len(m)-limit+max(limit/10, 1)] {
		delete(m, e.k)
	}
}
