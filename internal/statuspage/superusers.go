package statuspage

import (
	"strings"

	condorconfig "github.com/htcondor/golang-htcondor/config"
)

// SuperUsers returns the identities in the schedd's QUEUE_SUPER_USERS, as
// the schedd compares them: each name bare, and a name without a domain also
// as name@UID_DOMAIN.
//
// SCHEDD.QUEUE_SUPER_USERS is read first, so a value scoped to the schedd is
// the one used; unset, HTCondor's default (root, condor) applies.
func SuperUsers(cfg *condorconfig.Config) []string {
	if cfg == nil {
		return nil
	}
	raw, ok := cfg.Get("SCHEDD.QUEUE_SUPER_USERS")
	if !ok {
		raw, _ = cfg.Get("QUEUE_SUPER_USERS")
	}
	domain, _ := cfg.Get("UID_DOMAIN")
	return qualify(raw, strings.TrimSpace(domain))
}

func qualify(raw, domain string) []string {
	seen := map[string]bool{}
	var out []string
	add := func(v string) {
		if v != "" && !seen[v] {
			seen[v] = true
			out = append(out, v)
		}
	}
	for _, name := range strings.FieldsFunc(raw, func(r rune) bool {
		return r == ',' || r == ' ' || r == '\t' || r == '\n'
	}) {
		add(name)
		if domain != "" && !strings.Contains(name, "@") {
			add(name + "@" + domain)
		}
	}
	return out
}

// isSuperUser reports whether user is one of supers. The comparison is exact:
// a local account name matches a bare entry, an authenticated user@domain
// matches a qualified one.
func isSuperUser(user string, supers []string) bool {
	for _, s := range supers {
		if s == user {
			return true
		}
	}
	return false
}
