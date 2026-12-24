package webserver

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/url"
	"os/user"
	"strconv"

	htcondor "github.com/htcondor/golang-htcondor"
	htcondorconfig "github.com/htcondor/golang-htcondor/config"
	htcondorlogging "github.com/htcondor/golang-htcondor/logging"

	"github.com/bbockelm/pelican-ap-manager/internal/statuspage"
)

// newStatusPage builds the administrators' status page. api is the
// golang-htcondor handler mounted at /api/, or nil.
func newStatusPage(cfg *ServerConfig, condorCfg *htcondorconfig.Config, api http.Handler, logger *htcondorlogging.Logger) *statuspage.Handler {
	pc := statuspage.Config{
		ScheddName: cfg.ScheddName,
		Identify:   statusIdentity(api, logger),
		SuperUsers: func() []string { return statuspage.SuperUsers(condorCfg) },
		Logf: func(format string, args ...any) {
			logger.Infof(htcondorlogging.DestinationGeneral, format, args...)
		},
	}
	if cfg.CollectorHost != "" {
		pc.Source = statuspage.CollectorSource{Collector: htcondor.NewCollector(cfg.CollectorHost)}
	}
	return statuspage.New(pc)
}

// statusIdentity names the caller with the authentication pelican-web already
// has: the Unix socket peer's account, else whoever golang-htcondor's API
// authenticates (bearer token or session).
func statusIdentity(api http.Handler, logger *htcondorlogging.Logger) statuspage.Identifier {
	return func(r *http.Request) (string, bool) {
		if uid, _ := getSocketCredentials(r, logger); uid >= 0 {
			u, err := user.LookupId(strconv.Itoa(uid))
			if err != nil {
				return "", false
			}
			return u.Username, true
		}
		if api == nil {
			return "", false
		}
		return apiIdentity(api, r)
	}
}

// whoamiPath is golang-htcondor's endpoint naming the authenticated caller.
const whoamiPath = "/api/v1/whoami"

// apiIdentity asks the API handler who the request's credentials name, by
// serving the request's headers to its whoami endpoint in process.
func apiIdentity(api http.Handler, r *http.Request) (string, bool) {
	sub := r.Clone(r.Context())
	sub.Method = http.MethodGet
	sub.URL = &url.URL{Path: whoamiPath}
	sub.RequestURI = whoamiPath
	sub.Body = http.NoBody
	sub.ContentLength = 0

	rec := &bufferedResponse{header: http.Header{}, code: http.StatusOK}
	api.ServeHTTP(rec, sub)
	if rec.code != http.StatusOK {
		return "", false
	}
	var who struct {
		Authenticated bool   `json:"authenticated"`
		User          string `json:"user"`
	}
	if err := json.Unmarshal(rec.body.Bytes(), &who); err != nil || !who.Authenticated || who.User == "" {
		return "", false
	}
	return who.User, true
}

// bufferedResponse collects a response in memory.
type bufferedResponse struct {
	header      http.Header
	code        int
	wroteHeader bool
	body        bytes.Buffer
}

func (b *bufferedResponse) Header() http.Header { return b.header }

func (b *bufferedResponse) WriteHeader(code int) {
	if !b.wroteHeader {
		b.code, b.wroteHeader = code, true
	}
}

func (b *bufferedResponse) Write(p []byte) (int, error) {
	b.wroteHeader = true
	return b.body.Write(p)
}
