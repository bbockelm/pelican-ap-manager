package sandboxcheck

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path/filepath"
	"sort"
	"strings"

	"github.com/htcondor/golang-htcondor/droppriv"
)

// Credential is one OAuth credential the transfer plugin would see in the
// job's credential directory.
type Credential struct {
	// Service is the credential's file name without ".use"
	// ("scitokens", "myissuer_handle").
	Service string
	// Token is the bearer token. It never leaves this package's process: it is
	// not logged, advertised, or put in a hold reason.
	Token string
}

// CredentialSource returns the credentials HTCondor would place in a job's
// credential directory.
type CredentialSource interface {
	// Credentials returns the credentials for owner's services. A service
	// whose file does not exist is skipped; any other read failure is an
	// error, and the caller treats the job's authorization as undecidable.
	Credentials(owner string, services []string) ([]Credential, error)
}

// OAuthCredDir reads HTCondor's OAuth credential directory
// (SEC_CREDENTIAL_DIRECTORY_OAUTH): <dir>/<owner>/<service>.use, with "*" in a
// service name stored as "_". These are the files the shadow sends to the
// starter for the services in a job's OAuthServicesNeeded.
//
// Files are read as root (droppriv.OpenAsRoot): the directory is root-owned,
// so this works only when the daemon was started as root and keeps root in
// its saved set; otherwise the read fails and authorization is undecidable.
type OAuthCredDir struct {
	Dir string

	// open is overridden in tests.
	open func(path string) (io.ReadCloser, error)
}

// NewOAuthCredDir returns a source reading dir as root.
func NewOAuthCredDir(dir string) *OAuthCredDir {
	return &OAuthCredDir{Dir: dir}
}

// maxCredentialBytes bounds a credential read.
const maxCredentialBytes = 64 << 10

// Credentials implements CredentialSource.
func (d *OAuthCredDir) Credentials(owner string, services []string) ([]Credential, error) {
	if d == nil || d.Dir == "" {
		return nil, errors.New("SEC_CREDENTIAL_DIRECTORY_OAUTH is not set")
	}
	if !safeComponent(owner) {
		return nil, fmt.Errorf("owner %q is not a valid directory name", owner)
	}
	open := d.open
	if open == nil {
		open = func(p string) (io.ReadCloser, error) { return droppriv.OpenAsRoot(p) }
	}

	var out []Credential
	for _, svc := range services {
		name := strings.ReplaceAll(svc, "*", "_")
		if !safeComponent(name) {
			return nil, fmt.Errorf("service name %q is not a valid file name", svc)
		}
		f, err := open(filepath.Join(d.Dir, owner, name+".use"))
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			return nil, fmt.Errorf("reading credential %s for %s: %w", name, owner, err)
		}
		data, err := io.ReadAll(io.LimitReader(f, maxCredentialBytes))
		_ = f.Close()
		if err != nil {
			return nil, fmt.Errorf("reading credential %s for %s: %w", name, owner, err)
		}
		if tok := tokenFromFile(data); tok != "" {
			out = append(out, Credential{Service: name, Token: tok})
		}
	}
	return out, nil
}

// safeComponent rejects anything that could leave the credential directory.
func safeComponent(s string) bool {
	return s != "" && s != "." && s != ".." && !strings.ContainsAny(s, "/\\\x00")
}

// ParseServices splits an OAuthServicesNeeded value (comma or space
// separated), sorted and deduplicated.
func ParseServices(raw string) []string {
	seen := map[string]bool{}
	var out []string
	for _, s := range strings.FieldsFunc(raw, func(r rune) bool { return r == ',' || r == ' ' || r == '\t' }) {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	sort.Strings(out)
	return out
}

// selectCredentials narrows a job's credentials to those the plugin would try
// for a URL. A URL naming a token ("name+osdf://") uses that credential when
// the job has it; otherwise, as the plugin does, every credential is a
// candidate.
func selectCredentials(all []Credential, tokenName string) []Credential {
	if tokenName == "" {
		return all
	}
	want := map[string]bool{
		tokenName:                               true,
		strings.ReplaceAll(tokenName, ".", "_"): true,
		strings.ReplaceAll(tokenName, "*", "_"): true,
	}
	for _, c := range all {
		if want[c.Service] {
			return []Credential{c}
		}
	}
	return all
}
