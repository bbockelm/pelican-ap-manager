package hookapi

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/bbockelm/pelican-ap-manager/internal/sandboxcheck"
	"github.com/bbockelm/pelican-ap-manager/internal/shadowhook"
)

// TestNestedNamespaceGetsItsOwnOrder: with the director's order for
// namespace /test cached, an object in the nested namespace /test/sub
// (served by a different cache) still gets the order the director gives for
// /test/sub.
func TestNestedNamespaceGetsItsOwnOrder(t *testing.T) {
	cache := func() *httptest.Server {
		return httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = fmt.Fprint(w, "success: ok\n") }))
	}
	cacheA, cacheB := cache(), cache()
	defer cacheA.Close()
	defer cacheB.Close()
	var fed *httptest.Server
	fed = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		const objectPrefix = "/director/api/v1.0/director/object"
		switch {
		case r.URL.Path == "/.well-known/pelican-configuration":
			_ = json.NewEncoder(w).Encode(map[string]string{"director_endpoint": fed.URL + "/director"})
		case strings.HasPrefix(r.URL.Path, objectPrefix):
			obj := strings.TrimPrefix(r.URL.Path, objectPrefix)
			ns, c := "/test", cacheA.URL
			if strings.HasPrefix(obj, "/test/sub/") {
				ns, c = "/test/sub", cacheB.URL
			}
			w.Header().Set("X-Pelican-Namespace", "namespace="+ns+", require-token=false")
			w.Header().Set("Link", fmt.Sprintf(`<%s%s>; rel="duplicate"; pri=1; depth=1`, c, obj))
			w.Header().Set("Location", c+obj)
			w.Header().Set("X-Pelican-Client-Location-Applied", r.Header.Get("X-Pelican-Client-Location"))
			w.WriteHeader(http.StatusTemporaryRedirect)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer fed.Close()
	prober := sandboxcheck.NewProber(fed.URL, nil)
	cl := fed.Client()
	cl.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	prober.Client = cl
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cfg := testConfig()
	cfg.Caches = 1
	p := NewPreparer(ctx, cfg, prober, nil, nil, nil)
	pool := x509.NewCertPool()
	for _, s := range []*httptest.Server{fed, cacheA, cacheB} {
		pool.AddCert(s.Certificate())
	}
	p.setRootCAs(pool)
	ep := locationEP("ip=128.104.1.1")

	p.Prepare(context.Background(), testJob("osdf:///test/a.txt"), ep)
	resp := p.Prepare(context.Background(), testJob("osdf:///test/sub/b.txt"), ep)
	wantB, _ := shadowhook.CacheBase(cacheB.URL)
	if len(resp.Caches) != 1 || resp.Caches[0] != wantB {
		t.Errorf("object in nested namespace /test/sub got caches %v; the director names %s", resp.Caches, wantB)
	}
}
