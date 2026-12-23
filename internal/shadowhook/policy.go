package shadowhook

// FailureStatusCode is the HookStatusCode of a failed start. The shadow puts
// the job on hold for a code below 300 (HoldReasonCode 48,
// HookShadowPrepareJobFailure, with this code as the subcode).
const FailureStatusCode = 1

// ProvableMismatch is the advisory policy: it reports whether the plugin is
// certain to receive a copy of an object whose checksum differs from the
// origin's. It is true only when all of these hold:
//
//   - origin carries at least one checksum (the caller passes only values
//     observed within the checksum TTL);
//   - the plugin cannot fall back to the director (fallback is false) and
//     routes, the caches it may use, is not empty;
//   - every route reported (observed[route]) a checksum for an algorithm the
//     origin also reported, with a different value.
//
// A route with no observation, or none in a common algorithm, or a matching
// one, makes the answer false.
// It does not know about the EP's Client.PreferredCaches, which the plugin also uses.
func ProvableMismatch(origin []Checksum, routes []string, fallback bool, observed map[string][]Checksum) bool {
	if fallback || len(origin) == 0 || len(routes) == 0 {
		return false
	}
	want := map[string]string{}
	for _, c := range origin {
		want[c.Alg] = c.Value
	}
	for _, r := range routes {
		mismatch := false
		for _, c := range observed[r] {
			v, ok := want[c.Alg]
			if !ok {
				continue
			}
			if v == c.Value {
				return false
			}
			mismatch = true
		}
		if !mismatch {
			return false
		}
	}
	return true
}
