package sandboxcheck

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"
)

// Two owners' jobs read the same protected object. Alice's credential is
// refused (or answered 404); Bob's reads it. A round made with Alice's
// credential must decide nothing for Bob's job, and Bob's job must be read
// with Bob's credential.
func TestCrossUserRoundsAreKeptApart(t *testing.T) {
	const issuer = "https://issuer.example/ns"
	future := float64(epoch.Add(24 * time.Hour).Unix())
	for _, c := range []struct {
		name      string
		alice     map[string]any
		status    int
		wantState State
	}{
		// A credential from another issuer: a refusal is decisive.
		{name: "alice denied", alice: map[string]any{"iss": "https://other.example", "wlcg.ver": "1.0", "scope": "storage.read:/", "exp": future}, status: http.StatusForbidden, wantState: StateDenied},
		// A covering credential: a 404 is about the object.
		{name: "alice not-found", alice: map[string]any{"iss": issuer, "wlcg.ver": "1.0", "scope": "storage.read:/data", "exp": future}, status: http.StatusNotFound, wantState: StateNotFound},
	} {
		t.Run(c.name, func(t *testing.T) {
			aliceTok := makeJWT(t, c.alice)
			bobTok := makeJWT(t, map[string]any{"iss": issuer, "wlcg.ver": "1.0", "scope": "storage.read:/data", "exp": future, "sub": "bob"})
			h := newHarness(t, testConfig(ModeEnforcing), staticCreds{
				"alice": {"scitokens": aliceTok},
				"bob":   {"scitokens": bobTok},
			})
			h.fed.protect(issuer, "")
			h.fed.setOriginByAuth(func(auth string) (int, bool) {
				switch auth {
				case "Bearer " + aliceTok:
					return c.status, true
				case "Bearer " + bobTok:
					return http.StatusPartialContent, true
				}
				return http.StatusUnauthorized, true
			})
			alice := idleJob(1, epoch.Add(-time.Hour), "osdf:///ns/data/x")
			alice.OAuthServices = "scitokens"
			bob := idleJob(2, epoch.Add(-time.Hour), "osdf:///ns/data/x")
			bob.Owner, bob.OAuthServices = "bob", "scitokens"
			h.confirm(alice, bob)

			if v, _ := h.c.JobVerdict(alice.ID); v.Ready != NotReady || v.Inputs[0].State != c.wantState {
				t.Errorf("alice's job: %+v, want not-ready (%s)", v, c.wantState)
			}
			if v, _ := h.c.JobVerdict(bob.ID); v.Ready != Ready || v.Inputs[0].State != StateOK {
				t.Errorf("bob's job: %+v, want ready from bob's own read", v)
			}
			if n := h.fed.readsWith("Bearer " + bobTok); n == 0 {
				t.Error("bob's job was never read with bob's credential")
			}
			if n := h.fed.readsWith(""); n != 0 {
				t.Errorf("%d reads without a credential of a protected object", n)
			}
			if got := heldIDs(h.holder.Calls()); got != "1" {
				t.Errorf("held %q, want only alice's job 1", got)
			}

			// The object's state is not alice's credential outcome: bob read it.
			st, ok := h.c.URLVerdict("osdf:///ns/data/x")
			if !ok || st.State != StateOK {
				t.Errorf("URL state = %+v, want ok (bob's credential read it)", st)
			}
			if strings.Contains(h.log.all(), ".c2ln") {
				t.Error("log contains token material")
			}
		})
	}
}

// With only Alice's jobs, the URL state says her credential failed, and says
// it is about the credentials checked.
func TestCredentialBoundURLStateSaysSo(t *testing.T) {
	const issuer = "https://issuer.example/ns"
	bad := makeJWT(t, map[string]any{"iss": "https://other.example", "wlcg.ver": "1.0", "scope": "storage.read:/", "exp": float64(epoch.Add(24 * time.Hour).Unix())})
	h := newHarness(t, testConfig(ModeObserving), staticCreds{"alice": {"scitokens": bad}})
	h.fed.protect(issuer, "")
	h.fed.setOrigin("/ns/data/x", http.StatusForbidden)
	alice := idleJob(1, epoch.Add(-time.Hour), "osdf:///ns/data/x")
	alice.OAuthServices = "scitokens"
	h.confirm(alice)
	st, _ := h.c.URLVerdict("osdf:///ns/data/x")
	if st.State != StateDenied || !strings.Contains(st.Detail, "no job's credential read it") {
		t.Errorf("URL state = %+v, want denied naming the credentials checked", st)
	}
}

// In a public namespace no credential is presented, so one round answers for
// every owner: a missing object is missing for all of them.
func TestPublicNotFoundIsShared(t *testing.T) {
	h := newHarness(t, testConfig(ModeObserving), staticCreds{})
	h.fed.setOrigin("/ns/gone", http.StatusNotFound)
	alice := idleJob(1, epoch.Add(-time.Hour), "osdf:///ns/gone")
	bob := idleJob(2, epoch.Add(-time.Hour), "osdf:///ns/gone")
	bob.Owner = "bob"
	h.c.Cycle(context.Background(), []Job{alice, bob})
	if got := h.fed.originHits.Load(); got != 1 {
		t.Fatalf("%d origin reads for two owners in a public namespace, want 1 (shared)", got)
	}
	h.clock.Advance(h.c.Config().ConfirmDelay)
	h.c.Cycle(context.Background(), []Job{alice, bob})
	for _, j := range []Job{alice, bob} {
		if v, _ := h.c.JobVerdict(j.ID); v.Ready != NotReady || v.Inputs[0].State != StateNotFound {
			t.Errorf("job %s (%s): %+v, want not-found", j.ID, j.Owner, v)
		}
	}
	if n := h.fed.readsWith(""); n != 2 {
		t.Errorf("%d anonymous reads, want 2 (one per round)", n)
	}
	if st, _ := h.c.URLVerdict("osdf:///ns/gone"); st.State != StateNotFound {
		t.Errorf("URL state = %+v, want not-found", st)
	}
}
