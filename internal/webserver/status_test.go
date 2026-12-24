package webserver

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/user"
	"path/filepath"
	"strings"
	"testing"

	htcondorconfig "github.com/htcondor/golang-htcondor/config"
	"github.com/htcondor/golang-htcondor/webapi/httpserver"

	"github.com/bbockelm/pelican-ap-manager/internal/statuspage"
)

// condorConfig loads text as pelican-web does: from a file, for the
// PELICAN_WEB subsystem. Nothing else is read; the account the schedd runs
// as is left out unless text says otherwise.
func condorConfig(t *testing.T, text string) *htcondorconfig.Config {
	t.Helper()
	path := filepath.Join(t.TempDir(), "condor_config")
	text = "LOCAL_CONFIG_FILE =\nLOCAL_CONFIG_DIR =\nPERSONAL_CONDOR_IS_SUPER_USER = false\n" + text
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := htcondorconfig.NewWithOptions(htcondorconfig.ConfigOptions{Subsystem: "PELICAN_WEB", ConfigFile: path})
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

// serveStatusOnSocket serves the status page on a Unix socket the way
// pelican-web does, and returns a client for it.
func serveStatusOnSocket(t *testing.T, condorCfg *htcondorconfig.Config) *http.Client {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "pwstatus-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "web.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	page := newStatusPage(&ServerConfig{ScheddName: "ap1.example"}, condorCfg, nil, createTestLogger(t))
	mux.Handle(statuspage.Path, page)
	srv := &http.Server{
		Handler: mux,
		ConnContext: func(ctx context.Context, c net.Conn) context.Context {
			return context.WithValue(ctx, connContextKey, c)
		},
	}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })
	return &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", sock)
		},
	}}
}

func getStatus(t *testing.T, c *http.Client) (int, string) {
	t.Helper()
	resp, err := c.Get("http://localhost" + statuspage.Path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(body)
}

// Over the Unix socket the caller is its peer account, authorized by
// QUEUE_SUPER_USERS.
func TestStatusPageUnixSocketPeer(t *testing.T) {
	me, err := user.Current()
	if err != nil {
		t.Fatal(err)
	}

	allowed := serveStatusOnSocket(t, condorConfig(t, fmt.Sprintf("QUEUE_SUPER_USERS = root, %s\n", me.Username)))
	if code, body := getStatus(t, allowed); code != http.StatusOK || !strings.Contains(body, "pelican-man status") {
		t.Errorf("a queue super user got %d", code)
	}

	if me.Username == "root" {
		t.Skip("root is always in the default QUEUE_SUPER_USERS")
	}
	refused := serveStatusOnSocket(t, condorConfig(t, "QUEUE_SUPER_USERS = root, condor\n"))
	if code, body := getStatus(t, refused); code != http.StatusForbidden || strings.Contains(body, "pelican-man status") {
		t.Errorf("a local user not in QUEUE_SUPER_USERS got %d", code)
	}
}

// QUEUE_SUPER_USERS is read as the schedd reads it: a SCHEDD. value counts,
// a PELICAN_WEB. value does not.
func TestStatusPageReadsTheScheddsSuperUsers(t *testing.T) {
	me, err := user.Current()
	if err != nil {
		t.Fatal(err)
	}
	if me.Username == "root" {
		t.Skip("root is in every QUEUE_SUPER_USERS here")
	}
	local := serveStatusOnSocket(t, condorConfig(t, fmt.Sprintf("QUEUE_SUPER_USERS = root\nPELICAN_WEB.QUEUE_SUPER_USERS = root, %s\n", me.Username)))
	if code, _ := getStatus(t, local); code != http.StatusForbidden {
		t.Errorf("PELICAN_WEB.QUEUE_SUPER_USERS admitted its user: %d", code)
	}
	schedd := serveStatusOnSocket(t, condorConfig(t, fmt.Sprintf("QUEUE_SUPER_USERS = root\nSCHEDD.QUEUE_SUPER_USERS = root, %s\n", me.Username)))
	if code, _ := getStatus(t, schedd); code != http.StatusOK {
		t.Errorf("SCHEDD.QUEUE_SUPER_USERS did not admit its user: %d", code)
	}
}

// fakeAPI answers whoami as golang-htcondor does, naming the holder of the
// one good token.
func fakeAPI() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != whoamiPath || r.Method != http.MethodGet {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if r.Header.Get("Authorization") == "Bearer good" {
			_, _ = io.WriteString(w, `{"authenticated":true,"user":"admin@example.org"}`)
			return
		}
		_, _ = io.WriteString(w, `{"authenticated":false}`)
	})
}

// Over TCP the caller is whoever the API's own authentication names.
func TestStatusPageAPIIdentity(t *testing.T) {
	cfg := condorConfig(t, "QUEUE_SUPER_USERS = admin\nUID_DOMAIN = example.org\n")
	page := newStatusPage(&ServerConfig{ScheddName: "ap1.example"}, cfg, fakeAPI(), createTestLogger(t))

	for _, tc := range []struct {
		auth string
		want int
	}{
		{"", http.StatusUnauthorized},
		{"Bearer bad", http.StatusUnauthorized},
		{"Bearer good", http.StatusOK},
	} {
		req := httptest.NewRequest(http.MethodPost, statuspage.Path, strings.NewReader("ignored"))
		req.Method = http.MethodGet
		if tc.auth != "" {
			req.Header.Set("Authorization", tc.auth)
		}
		rec := httptest.NewRecorder()
		page.ServeHTTP(rec, req)
		if rec.Code != tc.want {
			t.Errorf("Authorization %q: status %d, want %d", tc.auth, rec.Code, tc.want)
		}
	}

	// Authenticated, but not a super user.
	other := newStatusPage(&ServerConfig{}, condorConfig(t, "QUEUE_SUPER_USERS = root\nUID_DOMAIN = example.org\n"), fakeAPI(), createTestLogger(t))
	req := httptest.NewRequest(http.MethodGet, statuspage.Path, nil)
	req.Header.Set("Authorization", "Bearer good")
	rec := httptest.NewRecorder()
	other.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Errorf("authenticated non-super-user: status %d, want 403", rec.Code)
	}
}

// golang-htcondor's real handler names nobody for a request without valid
// credentials, so the page refuses it.
func TestStatusPageRealAPIRefusesUnauthenticated(t *testing.T) {
	dir := t.TempDir()
	cfg := condorConfig(t, fmt.Sprintf("SPOOL = %[1]s\nLOG = %[1]s\nLOCAL_DIR = %[1]s\nQUEUE_SUPER_USERS = root, condor\n", dir))
	api, err := httpserver.NewHandler(httpserver.HandlerConfig{
		Logger:         createTestLogger(t),
		HTCondorConfig: cfg,
		ScheddAddr:     "127.0.0.1:9618",
		OAuth2DBPath:   filepath.Join(dir, "oauth2.db"),
		IDPDBPath:      filepath.Join(dir, "idp.db"),
	})
	if err != nil {
		t.Skipf("golang-htcondor handler unavailable: %v", err)
	}
	for _, auth := range []string{"", "Bearer not-a-token"} {
		req := httptest.NewRequest(http.MethodGet, statuspage.Path, nil)
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		if user, ok := apiIdentity(api, req); ok {
			t.Errorf("Authorization %q named %q", auth, user)
		}
	}
}
