package hookapi

import (
	"context"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bbockelm/pelican-ap-manager/internal/sandboxcheck"
)

type singleTokenCreds struct{ tok string }

func (c singleTokenCreds) Credentials(string, []string) ([]sandboxcheck.Credential, error) {
	return []sandboxcheck.Credential{{Service: "scitokens", Token: c.tok}}, nil
}

// TestTokenGoesOnlyToCachesListedForItsNamespace: the director lists cache
// A for the public namespace /pub and cache B for the token-protected /priv.
// Both are chosen; the /priv token goes to B only, never to A, which the
// director did not list for /priv.
func TestTokenGoesOnlyToCachesListedForItsNamespace(t *testing.T) {
	const issuer = "https://issuer.example"
	payload, _ := json.Marshal(map[string]any{"iss": issuer, "scope": "read:/", "exp": time.Now().Add(time.Hour).Unix()})
	tok := "e30." + base64.RawURLEncoding.EncodeToString(payload) + ".c2ln"

	var mu sync.Mutex
	authAt := map[string][]string{} // cache name -> "<method> <path> auth=<yes|no>"
	cacheSrv := func(name string) *httptest.Server {
		return httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			p := r.URL.Path
			if p == prestagePath {
				p += "?path=" + r.URL.Query().Get("path")
			}
			authAt[name] = append(authAt[name], fmt.Sprintf("%s %s auth=%v", r.Method, p, r.Header.Get("Authorization") != ""))
			mu.Unlock()
			if r.URL.Path == prestagePath {
				_, _ = fmt.Fprint(w, "success: ok\n")
				return
			}
			w.Header().Set("Digest", "crc32c=0a1b2c3d")
		}))
	}
	cacheA, cacheB := cacheSrv("A"), cacheSrv("B")
	defer cacheA.Close()
	defer cacheB.Close()

	var fed *httptest.Server
	fed = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		const originPrefix = "/director/api/v1.0/director/origin"
		const objectPrefix = "/director/api/v1.0/director/object"
		nsHeader := func(obj string) {
			if strings.HasPrefix(obj, "/priv/") {
				w.Header().Set("X-Pelican-Namespace", "namespace=/priv, require-token=true")
				w.Header().Set("X-Pelican-Authorization", "issuer="+issuer)
			} else {
				w.Header().Set("X-Pelican-Namespace", "namespace=/pub, require-token=false")
			}
		}
		switch {
		case r.URL.Path == "/.well-known/pelican-configuration":
			_ = json.NewEncoder(w).Encode(map[string]string{"director_endpoint": fed.URL + "/director"})
		case strings.HasPrefix(r.URL.Path, originPrefix):
			obj := strings.TrimPrefix(r.URL.Path, originPrefix)
			nsHeader(obj)
			target := fed.URL + "/origin" + obj
			w.Header().Set("Link", fmt.Sprintf(`<%s>; rel="duplicate"; pri=1; depth=1`, target))
			w.Header().Set("Location", target)
			w.WriteHeader(http.StatusTemporaryRedirect)
		case strings.HasPrefix(r.URL.Path, objectPrefix):
			obj := strings.TrimPrefix(r.URL.Path, objectPrefix)
			nsHeader(obj)
			cache := cacheA.URL
			if strings.HasPrefix(obj, "/priv/") {
				cache = cacheB.URL
			}
			w.Header().Set("Link", fmt.Sprintf(`<%s%s>; rel="duplicate"; pri=1; depth=1`, cache, obj))
			w.Header().Set("Location", cache+obj)
			w.Header().Set("X-Pelican-Client-Location-Applied", r.Header.Get("X-Pelican-Client-Location"))
			w.WriteHeader(http.StatusTemporaryRedirect)
		case strings.HasPrefix(r.URL.Path, "/origin/"):
			w.Header().Set("Digest", "crc32c=0a1b2c3d")
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer fed.Close()

	prober := sandboxcheck.NewProber(fed.URL, nil)
	client := fed.Client()
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	prober.Client = client
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	p := NewPreparer(ctx, testConfig(), prober, singleTokenCreds{tok: tok}, nil, nil)
	pool := x509.NewCertPool()
	for _, s := range []*httptest.Server{fed, cacheA, cacheB} {
		pool.AddCert(s.Certificate())
	}
	p.setRootCAs(pool)

	resp := p.Prepare(context.Background(), testJob("osdf:///pub/a.txt, osdf:///priv/b.txt"), locationEP("ip=128.104.1.1"))
	t.Logf("caches %v prestage %s started %d", resp.Caches, resp.Prestage, resp.PrestageStarted)
	time.Sleep(200 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	t.Logf("cache A saw %v", authAt["A"])
	t.Logf("cache B saw %v", authAt["B"])
	for _, e := range authAt["A"] {
		if strings.Contains(e, "/priv/") && strings.HasSuffix(e, "auth=true") {
			t.Errorf("cache A, listed by the director only for /pub, was sent the /priv token: %s", e)
		}
	}
}
