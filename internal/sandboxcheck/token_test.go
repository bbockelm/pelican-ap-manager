package sandboxcheck

import (
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
)

func TestParseInputURL(t *testing.T) {
	cases := []struct {
		raw              string
		ok               bool
		key, path, token string
	}{
		{raw: "osdf:///ospool/ap40/data/x", ok: true, key: "osdf:///ospool/ap40/data/x", path: "/ospool/ap40/data/x"},
		{raw: " osdf://ospool/ap40/data/x ", ok: true, key: "osdf:///ospool/ap40/data/x", path: "/ospool/ap40/data/x"},
		{raw: "stash:///osgconnect/public/a", ok: true, key: "osdf:///osgconnect/public/a", path: "/osgconnect/public/a"},
		{raw: "STASH://OSGconnect/public/a", ok: true, key: "osdf:///OSGconnect/public/a", path: "/OSGconnect/public/a"},
		{raw: "pelican://fed.example:8443/ns/a/../b?directread", ok: true, key: "pelican://fed.example:8443/ns/b", path: "/ns/b"},
		{raw: "PELICAN://Fed.Example:8443/NS/b", ok: true, key: "pelican://fed.example:8443/NS/b", path: "/NS/b"},
		{raw: "mytoken+osdf:///ns/a", ok: true, key: "osdf:///ns/a", path: "/ns/a", token: "mytoken"},
		{raw: "a+b+pelican://h/ns/a", ok: true, key: "pelican://h/ns/a", path: "/ns/a", token: "a+b"},
		{raw: "https://example.com/x", ok: false},
		{raw: "input.txt", ok: false},
		{raw: "osdf:///", ok: false},
		{raw: "pelican:///ns/a", ok: false},
	}
	for _, c := range cases {
		in, ok := ParseInputURL(c.raw)
		if ok != c.ok {
			t.Errorf("ParseInputURL(%q) ok = %v, want %v", c.raw, ok, c.ok)
			continue
		}
		if !ok {
			continue
		}
		if in.Key != c.key || in.Path != c.path || in.TokenName != c.token {
			t.Errorf("ParseInputURL(%q) = key %q path %q token %q; want %q %q %q", c.raw, in.Key, in.Path, in.TokenName, c.key, c.path, c.token)
		}
	}

	list := ParseInputList("a.txt, osdf:///ns/a ,osdf://ns/a, https://x/y, pelican://h/ns/b")
	if len(list) != 2 || list[0].Key != "osdf:///ns/a" || list[1].Key != "pelican://h/ns/b" {
		t.Errorf("ParseInputList = %+v", list)
	}
}

func TestTokenCoversScopes(t *testing.T) {
	ns := NamespaceInfo{Namespace: "/ns", RequireToken: true, Issuers: []string{"https://iss.example/"}}
	wlcg := func(scopes ...string) tokenClaims {
		return tokenClaims{Issuer: "https://iss.example", Scopes: scopes, Profile: profileWLCG}
	}
	cases := []struct {
		name   string
		claims tokenClaims
		ns     NamespaceInfo
		obj    string
		want   coverage
	}{
		{"exact dir", wlcg("storage.read:/foo"), ns, "/ns/foo/x", coverYes},
		{"exact object", wlcg("storage.read:/foo/x"), ns, "/ns/foo/x", coverYes},
		{"trailing slash scope", wlcg("storage.read:/foo/"), ns, "/ns/foo/x", coverYes},
		{"sibling prefix", wlcg("storage.read:/foo"), ns, "/ns/foobar/x", coverNo},
		{"root scope", wlcg("storage.read:/"), ns, "/ns/anything", coverYes},
		{"no resource", wlcg("storage.read"), ns, "/ns/anything", coverYes},
		{"write only", wlcg("storage.modify:/", "storage.create:/"), ns, "/ns/a", coverNo},
		{"scitoken spelling on wlcg token", wlcg("read:/"), ns, "/ns/a", coverNo},
		{"scitoken", tokenClaims{Issuer: "https://iss.example", Scopes: []string{"read:/a"}, Profile: profileSciToken}, ns, "/ns/a/b", coverYes},
		{"unknown profile accepts either", tokenClaims{Issuer: "https://iss.example", Scopes: []string{"read:/a"}}, ns, "/ns/a/b", coverYes},
		{"wrong issuer", tokenClaims{Issuer: "https://evil.example", Scopes: []string{"storage.read:/"}, Profile: profileWLCG}, ns, "/ns/a", coverNo},
		{"no issuer list", tokenClaims{Issuer: "https://any.example", Scopes: []string{"storage.read:/a"}, Profile: profileWLCG}, NamespaceInfo{Namespace: "/ns"}, "/ns/a", coverYes},
		{"no scopes", tokenClaims{Issuer: "https://iss.example"}, ns, "/ns/a", coverUnknown},
		{"object outside namespace", wlcg("storage.read:/"), ns, "/nsx/a", coverUnknown},
		// The issuer's base path (/chtc) differs from the namespace
		// (/chtc/PROTECTED): scopes are relative to the base path.
		{"base path", wlcg("storage.read:/PROTECTED/u"), NamespaceInfo{Namespace: "/chtc/PROTECTED", BasePath: "/chtc", Issuers: []string{"https://iss.example"}}, "/chtc/PROTECTED/u/f", coverYes},
		{"base path sibling", wlcg("storage.read:/PROTECTED/u"), NamespaceInfo{Namespace: "/chtc/PROTECTED", BasePath: "/chtc", Issuers: []string{"https://iss.example"}}, "/chtc/PROTECTED/uu/f", coverNo},
		{"namespace-relative also accepted", wlcg("storage.read:/u"), NamespaceInfo{Namespace: "/chtc/PROTECTED", BasePath: "/chtc", Issuers: []string{"https://iss.example"}}, "/chtc/PROTECTED/u/f", coverYes},
	}
	for _, c := range cases {
		got, _ := tokenCovers(c.claims, c.ns, c.obj)
		if got != c.want {
			t.Errorf("%s: coverage = %v, want %v", c.name, got, c.want)
		}
	}
}

func TestParseTokenClaims(t *testing.T) {
	tok := makeJWT(t, map[string]any{"iss": "https://i", "scope": []any{"storage.read:/a", "storage.read:/b"}, "wlcg.ver": "1.0", "exp": 1767000000})
	c, err := parseTokenClaims(tok)
	if err != nil {
		t.Fatal(err)
	}
	if c.Issuer != "https://i" || len(c.Scopes) != 2 || c.Profile != profileWLCG || c.Expiry.Unix() != 1767000000 {
		t.Errorf("claims = %+v", c)
	}
	if _, err := parseTokenClaims("opaque-token"); err == nil {
		t.Error("opaque token parsed")
	}
	if got := tokenFromFile([]byte(`{"access_token": "abc.def.ghi", "expires_in": 100}` + "\n")); got != "abc.def.ghi" {
		t.Errorf("tokenFromFile(json) = %q", got)
	}
	if got := tokenFromFile([]byte("abc.def.ghi\n")); got != "abc.def.ghi" {
		t.Errorf("tokenFromFile(raw) = %q", got)
	}
}

func TestOAuthCredDir(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "alice"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "alice", "scitokens.use"), []byte("tok.a.b\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "alice", "issuer_handle.use"), []byte(`{"access_token":"tok.c.d"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	var opened []string
	src := NewOAuthCredDir(dir)
	src.open = func(p string) (io.ReadCloser, error) {
		opened = append(opened, p)
		return os.Open(p)
	}

	creds, err := src.Credentials("alice", ParseServices("scitokens, issuer*handle missing"))
	if err != nil {
		t.Fatal(err)
	}
	if len(creds) != 2 {
		t.Fatalf("credentials = %+v, want 2 (missing skipped)", creds)
	}
	got := map[string]string{}
	for _, c := range creds {
		got[c.Service] = c.Token
	}
	if got["scitokens"] != "tok.a.b" || got["issuer_handle"] != "tok.c.d" {
		t.Errorf("credentials = %v", got)
	}

	for _, bad := range []struct{ owner, svc string }{{"..", "scitokens"}, {"alice", "../../etc/shadow"}, {"a/b", "x"}, {"", "x"}} {
		before := len(opened)
		if _, err := src.Credentials(bad.owner, []string{bad.svc}); err == nil {
			t.Errorf("Credentials(%q, %q) succeeded", bad.owner, bad.svc)
		}
		if len(opened) != before {
			t.Errorf("Credentials(%q, %q) opened a file", bad.owner, bad.svc)
		}
	}

	src.open = func(string) (io.ReadCloser, error) { return nil, fs.ErrPermission }
	if _, err := src.Credentials("alice", []string{"scitokens"}); !errors.Is(err, fs.ErrPermission) {
		t.Errorf("permission error not reported: %v", err)
	}
}

func TestHoldConstraint(t *testing.T) {
	got := HoldConstraint([]HoldTarget{
		{ID: JobID{1, 0}, Owner: "alice", TransferInput: "osdf:///ns/a"},
		{ID: JobID{2, 3}, Owner: `b"ob`, TransferInput: `in.txt, osdf:///ns/"q"\b`, ContainerImage: "osdf:///ns/i.sif"},
	})
	want := `JobStatus == 1 && (` +
		`(ClusterId == 1 && ProcId == 0 && Owner =?= "alice" && TransferInput =?= "osdf:///ns/a" && (ContainerImage =?= undefined || ContainerImage =?= "")) || ` +
		`(ClusterId == 2 && ProcId == 3 && Owner =?= "b\"ob" && TransferInput =?= "in.txt, osdf:///ns/\"q\"\\b" && ContainerImage =?= "osdf:///ns/i.sif"))`
	if got != want {
		t.Errorf("HoldConstraint =\n%s\nwant\n%s", got, want)
	}
	if q := QuoteClassAdString("a\nb\x01"); q != `"a\012b\001"` {
		t.Errorf("QuoteClassAdString control characters = %s", q)
	}
}

func TestParseMode(t *testing.T) {
	for raw, want := range map[string]Mode{"off": ModeOff, "Observing": ModeObserving, " enforcing ": ModeEnforcing, "dry-run": ModeObserving} {
		if got, err := ParseMode(raw); err != nil || got != want {
			t.Errorf("ParseMode(%q) = %q, %v", raw, got, err)
		}
	}
	if _, err := ParseMode("sometimes"); err == nil {
		t.Error("ParseMode accepted nonsense")
	}
}
