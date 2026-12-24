package statuspage

import (
	"context"
	"os"
	"os/user"
	"strconv"
	"strings"

	condorconfig "github.com/htcondor/golang-htcondor/config"
)

// Caller is who made a request.
type Caller struct {
	// Name is the authenticated identity: user@domain from the API, or the
	// Unix socket peer's account name when its uid could be named. Empty
	// for a peer whose account os/user cannot name.
	Name string
	// UID is the Unix socket peer's uid; -1 for any other caller.
	UID int
}

// Accounts resolves local accounts.
type Accounts interface {
	// LookupUID returns the uid of the account name.
	LookupUID(ctx context.Context, name string) (int, error)
	// MemberGroups returns the groups whose member list names the account.
	MemberGroups(ctx context.Context, name string) ([]string, error)
}

// SuperUserList is the schedd's QUEUE_SUPER_USERS, with what the schedd
// needs to compare a caller with it.
type SuperUserList struct {
	// Entries are the configured names: user, user@domain or %group.
	Entries []string
	// UIDDomain is the domain of an entry or caller without one.
	UIDDomain string
	// Condor is the account the schedd runs as, which the schedd adds
	// (PERSONAL_CONDOR_IS_SUPER_USER): CondorName when it is known by name,
	// CondorUID when by uid (-1 when not).
	CondorName string
	CondorUID  int
}

// defaultSuperUsers is QUEUE_SUPER_USERS's default on Unix.
const defaultSuperUsers = "root, condor"

// SuperUsers reads QUEUE_SUPER_USERS from cfg, which must be the
// configuration as the schedd reads it: a SCHEDD.QUEUE_SUPER_USERS value
// first, else the plain one. A Config scoped to another subsystem would let
// that subsystem's own QUEUE_SUPER_USERS replace the schedd's.
func SuperUsers(cfg *condorconfig.Config) SuperUserList {
	l := SuperUserList{CondorUID: -1}
	if cfg == nil {
		return l
	}
	raw, ok := cfg.Get("SCHEDD.QUEUE_SUPER_USERS")
	if !ok {
		raw, ok = cfg.Get("QUEUE_SUPER_USERS")
	}
	if !ok {
		raw = defaultSuperUsers
	}
	for _, name := range strings.FieldsFunc(raw, func(r rune) bool {
		return r == ',' || r == ' ' || r == '\t' || r == '\n'
	}) {
		if !isSessionIdentity(name) {
			l.Entries = append(l.Entries, name)
		}
	}
	l.UIDDomain, _ = cfg.Get("UID_DOMAIN")
	l.UIDDomain = strings.TrimSpace(l.UIDDomain)
	if cfg.GetBool("PERSONAL_CONDOR_IS_SUPER_USER", true) {
		l.CondorName, l.CondorUID = condorAccount(cfg)
	}
	return l
}

// condorAccount is the account the schedd runs as: CONDOR_IDS when set;
// else, started by root, the condor account; else whoever started it, who
// also started this process (condor_master starts both).
func condorAccount(cfg *condorconfig.Config) (string, int) {
	if ids, _ := cfg.Get("CONDOR_IDS"); strings.TrimSpace(ids) != "" {
		uidText, _, _ := strings.Cut(strings.TrimSpace(ids), ".")
		uid, err := strconv.Atoi(uidText)
		if err != nil || uid < 0 {
			return "", -1
		}
		if u, err := user.LookupId(uidText); err == nil {
			return u.Username, uid
		}
		return "", uid
	}
	if os.Getuid() == 0 || os.Geteuid() == 0 {
		return "condor", -1
	}
	uid := os.Geteuid()
	if u, err := user.LookupId(strconv.Itoa(uid)); err == nil {
		return u.Username, uid
	}
	return "", uid
}

// isSessionIdentity reports the identities HTCondor's daemons use for their
// own family sessions, which name no person.
func isSessionIdentity(name string) bool {
	_, domain, ok := strings.Cut(name, "@")
	if !ok {
		return false
	}
	switch strings.ToLower(domain) {
	case "child", "parent", "family":
		return true
	}
	return false
}

// Contains reports whether the caller is a queue super user, matched the
// way the schedd matches (ContainsUserName in qmgmt.cpp):
//
//   - a name without a domain is in UIDDomain, so "alice" and
//     "alice@UID_DOMAIN" match in either direction;
//   - domains compare case-insensitively, and one that is a dotted prefix of
//     the other matches it ("ap1" and "ap1.example.org");
//   - %group matches a caller in UIDDomain whose account the group's member
//     list names (not the account's primary group);
//   - the account the schedd runs as is a super user.
//
// A Unix socket peer is matched by uid against each local entry, so an
// account os/user cannot name (one in SSSD or LDAP, with cgo off) still
// matches its name; %group entries need the peer's name, and so do not match
// such a peer.
func (l SuperUserList) Contains(ctx context.Context, c Caller, acct Accounts) bool {
	if c.Name != "" && isSessionIdentity(c.Name) {
		return false
	}
	if c.UID >= 0 && c.UID == l.CondorUID {
		return true
	}
	if c.Name != "" && l.CondorName != "" && sameUser(c.Name, l.CondorName, l.UIDDomain) {
		return true
	}
	local := c.Name != "" && sameDomain(domainOf(c.Name), "", l.UIDDomain, true)
	for _, entry := range l.Entries {
		if group, ok := strings.CutPrefix(entry, "%"); ok {
			if local && group != "" && acct != nil && memberOf(ctx, acct, nameOf(c.Name), group) {
				return true
			}
			continue
		}
		if c.Name != "" && sameUser(c.Name, entry, l.UIDDomain) {
			return true
		}
	}
	if c.UID < 0 || acct == nil {
		return false
	}
	names := l.Entries
	if l.CondorName != "" {
		names = append(names[:len(names):len(names)], l.CondorName)
	}
	for _, entry := range names {
		if strings.HasPrefix(entry, "%") || !sameDomain(domainOf(entry), "", l.UIDDomain, false) {
			continue
		}
		if uid, err := acct.LookupUID(ctx, nameOf(entry)); err == nil && uid == c.UID {
			return true
		}
	}
	return false
}

func memberOf(ctx context.Context, acct Accounts, name, group string) bool {
	groups, _ := acct.MemberGroups(ctx, name)
	for _, g := range groups {
		if g == group {
			return true
		}
	}
	return false
}

// nameOf is the user part of user@domain, as is_same_user splits it.
func nameOf(s string) string {
	name, _, _ := strings.Cut(s, "@")
	return name
}

// domainOf is the domain part of user@domain; empty without one.
func domainOf(s string) string {
	_, domain, _ := strings.Cut(s, "@")
	return domain
}

// sameUser is is_same_user with COMPARE_DOMAIN_PREFIX | ASSUME_UID_DOMAIN:
// the user parts equal, the domains (uidDomain for a missing one) the same
// or one a dotted prefix of the other.
func sameUser(a, b, uidDomain string) bool {
	if nameOf(a) != nameOf(b) || nameOf(a) == "" {
		return false
	}
	return sameDomain(domainOf(a), domainOf(b), uidDomain, false)
}

// sameDomain is is_same_domain: an empty domain, or ".", is uidDomain;
// domains compare case-insensitively, and unless full is set one that is a
// dotted prefix of the other matches it.
func sameDomain(a, b, uidDomain string, full bool) bool {
	if a == "" || a == "." {
		a = uidDomain
	}
	if b == "" || b == "." {
		b = uidDomain
	}
	a, b = strings.ToLower(a), strings.ToLower(b)
	if a == b {
		return true
	}
	if full {
		return false
	}
	if len(a) > len(b) {
		a, b = b, a
	}
	return strings.HasPrefix(b, a) && b[len(a)] == '.'
}
