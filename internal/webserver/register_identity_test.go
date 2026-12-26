package webserver

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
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

	"github.com/PelicanPlatform/classad/classad"
)

// asPeer makes h see every request as coming from a Unix socket peer running
// as uid.
func asPeer(h *Handlers, uid int) {
	h.peerCredentials = func(*http.Request) (int, int) { return uid, uid }
}

// withAccounts makes h resolve accounts from a fixed table and switch to them
// for sandbox I/O, as pelican-web does when started as root.
func withAccounts(h *Handlers, accounts map[string]int) {
	h.lookupUID = func(_ context.Context, name string) (int, error) {
		if uid, ok := accounts[name]; ok {
			return uid, nil
		}
		return -1, fmt.Errorf("user not found: %s", name)
	}
	h.switchesAccount = func() bool { return true }
}

// otherAccount names a local account that is not the test's own.
func otherAccount(t *testing.T) string {
	t.Helper()
	for _, name := range []string{"nobody", "daemon", "root"} {
		u, err := user.Lookup(name)
		if err == nil && u.Uid != fmt.Sprint(os.Geteuid()) {
			return name
		}
	}
	t.Skip("no second local account to register for")
	return ""
}

// serveOnSocket serves the sandbox API, as NewServer builds it, on a Unix
// socket, so requests carry real peer credentials. It returns a client that
// dials the socket.
func serveOnSocket(t *testing.T) *http.Client {
	t.Helper()
	// A short directory: Unix socket paths are capped near 104 bytes.
	dir, err := os.MkdirTemp("/tmp", "pwreg-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "s.sock")
	certPath, keyPath := createTestCertificates(t)
	srv, err := NewServer("", sock, certPath, keyPath, filepath.Join(dir, "test.db"), createTestLogger(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.db.Close() })

	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	hs := &http.Server{Handler: srv.httpServer.Handler, ConnContext: srv.httpServer.ConnContext}
	go func() { _ = hs.Serve(ln) }()
	t.Cleanup(func() { _ = hs.Close() })

	return &http.Client{Transport: &http.Transport{
		DisableKeepAlives: true,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", sock)
		},
	}}
}

func postRegister(t *testing.T, c *http.Client, base string, req RegisterRequest) (*http.Response, RegisterResponse) {
	t.Helper()
	body, _ := json.Marshal(req)
	resp, err := c.Post(base+"/api/v1/sandbox/register", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var rr RegisterResponse
	if resp.StatusCode == http.StatusOK {
		if err := json.NewDecoder(resp.Body).Decode(&rr); err != nil {
			t.Fatal(err)
		}
	}
	return resp, rr
}

// A socket peer may not register a job whose account is not its own.
func TestRegisterOnSocketRefusesAnotherAccount(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root may register for any account")
	}
	c := serveOnSocket(t)
	other := otherAccount(t)

	for _, req := range []RegisterRequest{
		{ClusterId: 7, Owner: other, OsUser: other, Iwd: t.TempDir(), TransferInput: "in.txt"},
		// OsUser absent: the account is Owner's.
		{ClusterId: 8, Owner: other, Iwd: t.TempDir(), TransferInput: "in.txt"},
		// Owner is the caller's, OsUser is not: OsUser is the account used.
		{ClusterId: 9, Owner: getTestUsername(t), OsUser: other, Iwd: t.TempDir()},
	} {
		resp, _ := postRegister(t, c, "http://x", req)
		if resp.StatusCode != http.StatusForbidden {
			t.Errorf("job %d (Owner %q, OsUser %q) registered by uid %d: status %d, want 403",
				req.ClusterId, req.Owner, req.OsUser, os.Geteuid(), resp.StatusCode)
		}
	}
}

// A socket peer registers its own job and reads its input back.
func TestRegisterOnSocketAllowsOwnAccount(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("the sandbox cannot be read as root's own account")
	}
	c := serveOnSocket(t)
	me := getTestUsername(t)
	iwd := t.TempDir()
	for _, name := range []string{"job.sh", "in.txt"} {
		if err := os.WriteFile(filepath.Join(iwd, name), []byte(name), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	resp, rr := postRegister(t, c, "http://x", RegisterRequest{ClusterId: 10, Owner: me, Iwd: iwd, Cmd: "job.sh", TransferInput: "in.txt"})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("own job: status %d, want 200", resp.StatusCode)
	}

	req, _ := http.NewRequest(http.MethodGet, "http://x/sandboxes/10.0/input", nil)
	req.Header.Set("Authorization", "Bearer "+rr.Token)
	req.Header.Set("Accept-Encoding", "gzip") // set explicitly, so the client leaves it compressed
	in, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = in.Body.Close() }()
	if in.StatusCode != http.StatusOK {
		t.Fatalf("input sandbox: status %d", in.StatusCode)
	}
	if names := strings.Join(tarNames(t, in.Body), ","); names != "job.sh,in.txt" {
		t.Errorf("input sandbox holds %s, want job.sh,in.txt", names)
	}
}

// Root and pelican-web's own account may register a job for any account;
// any other uid only for its own.
func TestRegisterAccountRules(t *testing.T) {
	db := newTestDB(t)
	h := NewHandlers(db, createTestLogger(t), "/tmp/unused.sock", "")
	h.selfUID = 4000
	withAccounts(h, map[string]int{"alice": 1001, "bob": 1002, "svc": 4000})

	tests := []struct {
		name    string
		peer    int
		account string
		want    int
	}{
		{"root for another account", 0, "alice", http.StatusOK},
		{"service account for another account", 4000, "alice", http.StatusOK},
		{"own account", 1001, "alice", http.StatusOK},
		{"another account", 1002, "alice", http.StatusForbidden},
		{"service account by a user", 1001, "svc", http.StatusForbidden},
		{"unknown account", 0, "nosuchuser", http.StatusForbidden},
		{"no account", 0, "", http.StatusForbidden},
		{"no peer credentials", -1, "alice", http.StatusForbidden},
	}
	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			asPeer(h, tt.peer)
			body, _ := json.Marshal(RegisterRequest{ClusterId: 100 + i, OsUser: tt.account, Iwd: "/tmp"})
			w := httptest.NewRecorder()
			h.HandleRegister(w, httptest.NewRequest(http.MethodPost, "/api/v1/sandbox/register", bytes.NewReader(body)))
			if w.Code != tt.want {
				t.Errorf("peer uid %d registering for %q: status %d, want %d", tt.peer, tt.account, w.Code, tt.want)
			}
		})
	}
}

// Without account switching every sandbox is read and written as
// pelican-web's own account, so it registers only that account's jobs --
// whoever asks.
func TestRegisterWithoutAccountSwitchingServesOnlyOwnAccount(t *testing.T) {
	db := newTestDB(t)
	h := NewHandlers(db, createTestLogger(t), "/tmp/unused.sock", "")
	h.selfUID = 4000
	withAccounts(h, map[string]int{"alice": 1001, "svc": 4000})
	h.switchesAccount = func() bool { return false }

	for _, tt := range []struct {
		peer    int
		account string
		want    int
	}{
		{0, "alice", http.StatusForbidden},
		{1001, "alice", http.StatusForbidden},
		{4000, "svc", http.StatusOK},
		{0, "svc", http.StatusOK},
	} {
		asPeer(h, tt.peer)
		body, _ := json.Marshal(RegisterRequest{ClusterId: 1, OsUser: tt.account, Iwd: "/tmp"})
		w := httptest.NewRecorder()
		h.HandleRegister(w, httptest.NewRequest(http.MethodPost, "/api/v1/sandbox/register", bytes.NewReader(body)))
		if w.Code != tt.want {
			t.Errorf("peer uid %d registering for %q: status %d, want %d", tt.peer, tt.account, w.Code, tt.want)
		}
	}
}

// Registration with only Owner stores OsUser = Owner, so the account checked
// is the account the sandbox package uses.
func TestRegisterStoresOwnerAsOsUser(t *testing.T) {
	db := newTestDB(t)
	h := NewHandlers(db, createTestLogger(t), "/tmp/unused.sock", "")
	withAccounts(h, map[string]int{"alice": 1001})
	asPeer(h, 1001)

	body, _ := json.Marshal(RegisterRequest{ClusterId: 5, Owner: "alice", Iwd: "/tmp"})
	w := httptest.NewRecorder()
	h.HandleRegister(w, httptest.NewRequest(http.MethodPost, "/api/v1/sandbox/register", bytes.NewReader(body)))
	if w.Code != http.StatusOK {
		t.Fatalf("status %d", w.Code)
	}
	adJSON, err := db.ValidateUIDAccess("5.0", 1001, 1001)
	if err != nil {
		t.Fatal(err)
	}
	ad, err := classad.Parse(adJSON)
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := classad.GetAs[string](ad, "OsUser"); got != "alice" {
		t.Errorf("stored OsUser = %q, want alice", got)
	}
}

// Registration is refused over TCP, which carries no caller identity, so a
// TCP client gets no token and no sandbox.
func TestRegisterRefusedOverTCP(t *testing.T) {
	secretDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(secretDir, "data.txt"), []byte("private"), 0o600); err != nil {
		t.Fatal(err)
	}
	certPath, keyPath := createTestCertificates(t)
	srv, err := NewServer("localhost:0", "", certPath, keyPath, filepath.Join(t.TempDir(), "s.db"), createTestLogger(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.db.Close() })
	ts := httptest.NewUnstartedServer(srv.httpServer.Handler)
	ts.Config.ConnContext = srv.httpServer.ConnContext
	ts.StartTLS()
	t.Cleanup(ts.Close)

	me := getTestUsername(t)
	resp, rr := postRegister(t, ts.Client(), ts.URL, RegisterRequest{
		ClusterId: 666, Owner: me, OsUser: me, Iwd: secretDir,
		Cmd: filepath.Join(secretDir, "data.txt"), TransferInput: "data.txt",
	})
	if resp.StatusCode != http.StatusForbidden {
		t.Errorf("registration over TCP: status %d, want 403", resp.StatusCode)
	}
	if rr.Token != "" {
		t.Errorf("registration over TCP returned a token")
	}

	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/sandboxes/666.0/input", nil)
	in, err := ts.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(in.Body)
	_ = in.Body.Close()
	if in.StatusCode == http.StatusOK || strings.Contains(string(b), "private") {
		t.Errorf("input sandbox over TCP without a registration: status %d", in.StatusCode)
	}
}

// Sandbox access checks the stored registration again: one whose registrant
// may not use the job's account -- stored before registrations were checked,
// or from a connection with no peer credentials -- serves nothing, by token
// or by peer credentials.
func TestSandboxAccessRechecksRegistration(t *testing.T) {
	db := newTestDB(t)
	h := NewHandlers(db, createTestLogger(t), "/tmp/unused.sock", "")
	h.selfUID = 4000
	withAccounts(h, map[string]int{"alice": 1001, "bob": 1002})

	iwd := t.TempDir()
	ad := func(cluster int, account string) string {
		return fmt.Sprintf(`[ ClusterId = %d; ProcId = 0; Iwd = %q; OsUser = %q; TransferExecutable = false ]`, cluster, iwd, account)
	}
	register := func(cluster int, account string, uid int) string {
		token, _, err := db.RegisterJob(fmt.Sprintf("%d.0", cluster), ad(cluster, account), account, uid, uid)
		if err != nil {
			t.Fatal(err)
		}
		return token
	}
	gzipTar := func() io.Reader {
		var buf bytes.Buffer
		gz := gzip.NewWriter(&buf)
		tw := tar.NewWriter(gz)
		_ = tw.Close()
		_ = gz.Close()
		return &buf
	}

	tests := []struct {
		name    string
		cluster int
		account string
		regUID  int
		want    int
	}{
		{"registered by the account", 1, "alice", 1001, http.StatusOK},
		{"registered by root", 2, "alice", 0, http.StatusOK},
		{"registered by another uid", 3, "alice", 1002, http.StatusForbidden},
		{"registered without peer credentials", 4, "alice", -1, http.StatusForbidden},
		{"unknown account", 5, "carol", 0, http.StatusForbidden},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			token := register(tt.cluster, tt.account, tt.regUID)
			path := fmt.Sprintf("/sandboxes/%d.0/", tt.cluster)

			// By token, from a connection without peer credentials.
			asPeer(h, -1)
			get := httptest.NewRequest(http.MethodGet, path+"input", nil)
			get.Header.Set("Authorization", "Bearer "+token)
			w := httptest.NewRecorder()
			h.HandleGetSandbox(w, get)
			if w.Code != tt.want {
				t.Errorf("GET by token: status %d, want %d", w.Code, tt.want)
			}

			put := httptest.NewRequest(http.MethodPut, path+"output", gzipTar())
			put.Header.Set("Authorization", "Bearer "+token)
			w = httptest.NewRecorder()
			h.HandlePutSandbox(w, put)
			if w.Code != tt.want {
				t.Errorf("PUT by token: status %d, want %d", w.Code, tt.want)
			}

			// By peer credentials, as the registrant.
			if tt.regUID >= 0 {
				asPeer(h, tt.regUID)
				w = httptest.NewRecorder()
				h.HandleGetSandbox(w, httptest.NewRequest(http.MethodGet, path+"input", nil))
				if w.Code != tt.want {
					t.Errorf("GET by peer uid %d: status %d, want %d", tt.regUID, w.Code, tt.want)
				}
			}
		})
	}
}

func tarNames(t *testing.T, r io.Reader) []string {
	t.Helper()
	gz, err := gzip.NewReader(r)
	if err != nil {
		t.Fatal(err)
	}
	tr := tar.NewReader(gz)
	var names []string
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			return names
		}
		if err != nil {
			t.Fatal(err)
		}
		names = append(names, hdr.Name)
	}
}
