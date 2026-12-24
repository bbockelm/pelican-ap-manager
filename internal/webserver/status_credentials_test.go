package webserver

import (
	"encoding/base64"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/htcondor/golang-htcondor/webapi/httpserver"

	"github.com/bbockelm/pelican-ap-manager/internal/statuspage"
)

// Headers, cookies and tokens without a valid signature from a TCP client
// name no one through the in-process whoami. Real golang-htcondor handler, no
// schedd reachable.
func TestStatusIdentityNeedsValidCredentials(t *testing.T) {
	dir := t.TempDir()
	cfg := condorConfig(t, fmt.Sprintf("SPOOL = %[1]s\nLOG = %[1]s\nLOCAL_DIR = %[1]s\nTRUST_DOMAIN = ap1.example\nUID_DOMAIN = ap1.example\nQUEUE_SUPER_USERS = root, condor\n", dir))
	api, err := httpserver.NewHandler(httpserver.HandlerConfig{
		Logger:         createTestLogger(t),
		HTCondorConfig: cfg,
		ScheddAddr:     "127.0.0.1:1",
		OAuth2DBPath:   filepath.Join(dir, "oauth2.db"),
		IDPDBPath:      filepath.Join(dir, "idp.db"),
	})
	if err != nil {
		t.Skipf("golang-htcondor handler unavailable: %v", err)
	}
	b64 := base64.RawURLEncoding.EncodeToString
	exp := time.Now().Add(time.Hour).Unix()
	badSignature := b64([]byte(`{"alg":"HS256","kid":"POOL","typ":"JWT"}`)) + "." +
		b64([]byte(fmt.Sprintf(`{"sub":"root@ap1.example","iss":"ap1.example","exp":%d,"iat":1}`, exp))) + "." + b64([]byte("garbage"))
	none := b64([]byte(`{"alg":"none","typ":"JWT"}`)) + "." +
		b64([]byte(fmt.Sprintf(`{"sub":"root@ap1.example","iss":"ap1.example","exp":%d}`, exp))) + "."

	cases := []map[string]string{
		{"X-Remote-User": "root"},
		{"X-Forwarded-User": "root", "X-Forwarded-For": "127.0.0.1"},
		{"Remote-User": "root"},
		{"Cookie": "session=root; htcondor_session=root; session_id=root"},
		{"Authorization": "Bearer " + badSignature},
		{"Authorization": "Bearer " + none},
		{"Authorization": "Basic " + b64([]byte("root:root"))},
	}
	page := newStatusPage(&ServerConfig{ScheddName: "ap1.example"}, cfg, api, createTestLogger(t))
	for _, hdrs := range cases {
		req := httptest.NewRequest(http.MethodGet, statuspage.Path+"?user=root", nil)
		req.RemoteAddr = "127.0.0.1:5555"
		for k, v := range hdrs {
			req.Header.Set(k, v)
		}
		start := time.Now()
		rec := httptest.NewRecorder()
		page.ServeHTTP(rec, req)
		t.Logf("%v -> %d in %v", hdrs, rec.Code, time.Since(start).Round(time.Millisecond))
		if rec.Code == http.StatusOK {
			t.Errorf("headers %v were granted the status page", hdrs)
		}
	}
}
