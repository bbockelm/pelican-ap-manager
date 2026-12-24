package webserver

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os/user"
	"strconv"
	"strings"

	htcondor "github.com/htcondor/golang-htcondor"
	htcondorconfig "github.com/htcondor/golang-htcondor/config"
	htcondorlogging "github.com/htcondor/golang-htcondor/logging"

	"github.com/bbockelm/pelican-ap-manager/internal/accounts"
	"github.com/bbockelm/pelican-ap-manager/internal/statuspage"
)

// newStatusPage builds the administrators' status page. api is the
// golang-htcondor handler mounted at /api/, or nil.
func newStatusPage(cfg *ServerConfig, condorCfg *htcondorconfig.Config, api http.Handler, logger *htcondorlogging.Logger) *statuspage.Handler {
	supers := statuspage.SuperUserList{CondorUID: -1}
	if schedd, err := scheddConfig(condorCfg); err != nil {
		logger.Warnf(htcondorlogging.DestinationGeneral,
			"status page: cannot read the schedd's configuration, so no one may see the page: %v", err)
	} else {
		supers = statuspage.SuperUsers(schedd)
	}
	pc := statuspage.Config{
		ScheddName: cfg.ScheddName,
		Identify:   statusIdentity(api, logger),
		SuperUsers: func() statuspage.SuperUserList { return supers },
		Accounts:   localAccounts{},
		Logf: func(format string, args ...any) {
			logger.Infof(htcondorlogging.DestinationGeneral, format, args...)
		},
	}
	if cfg.CollectorHost != "" {
		pc.Source = statuspage.CollectorSource{Collector: htcondor.NewCollector(cfg.CollectorHost)}
	}
	return statuspage.New(pc)
}

// scheddConfig returns the configuration as the schedd reads it. pelican-web's
// own Config resolves PELICAN_WEB.<knob> (and its local name's) before the
// plain knob, which the schedd never reads; so unless cfg is unscoped or
// already the schedd's, the configuration is read again for the SCHEDD
// subsystem.
func scheddConfig(cfg *htcondorconfig.Config) (*htcondorconfig.Config, error) {
	if cfg == nil {
		return nil, fmt.Errorf("no HTCondor configuration")
	}
	opts := cfg.Options()
	if opts.LocalName == "" && (opts.Subsystem == "" || strings.EqualFold(opts.Subsystem, "SCHEDD")) {
		return cfg, nil
	}
	opts.Subsystem, opts.LocalName = "SCHEDD", ""
	return htcondorconfig.NewWithOptions(opts)
}

// localAccounts resolves accounts for the status page.
type localAccounts struct{}

func (localAccounts) LookupUID(ctx context.Context, name string) (int, error) {
	return accounts.LookupUID(ctx, name)
}

func (localAccounts) MemberGroups(ctx context.Context, name string) ([]string, error) {
	return accounts.MemberGroups(ctx, name)
}

// statusIdentity names the caller with the authentication pelican-web already
// has: the Unix socket peer's uid (and its account name, when os/user can
// name it), else whoever golang-htcondor's API authenticates (bearer token or
// session).
func statusIdentity(api http.Handler, logger *htcondorlogging.Logger) statuspage.Identifier {
	return func(r *http.Request) (statuspage.Caller, bool) {
		if uid, _ := getSocketCredentials(r, logger); uid >= 0 {
			c := statuspage.Caller{UID: uid}
			if u, err := user.LookupId(strconv.Itoa(uid)); err == nil {
				c.Name = u.Username
			}
			return c, true
		}
		if api == nil {
			return statuspage.Caller{UID: -1}, false
		}
		name, ok := apiIdentity(api, r)
		return statuspage.Caller{Name: name, UID: -1}, ok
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
