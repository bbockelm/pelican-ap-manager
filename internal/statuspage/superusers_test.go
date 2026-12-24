package statuspage

import (
	"context"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"

	condorconfig "github.com/htcondor/golang-htcondor/config"
)

// fakeAccounts resolves the accounts it is given, as SSSD would for accounts
// os/user cannot see.
type fakeAccounts struct {
	uids   map[string]int
	groups map[string][]string
}

func (f fakeAccounts) LookupUID(_ context.Context, name string) (int, error) {
	if uid, ok := f.uids[name]; ok {
		return uid, nil
	}
	return -1, errors.New("no such account")
}

func (f fakeAccounts) MemberGroups(_ context.Context, name string) ([]string, error) {
	if g, ok := f.groups[name]; ok {
		return g, nil
	}
	return nil, errors.New("no such account")
}

func readSuperUsers(t *testing.T, text string) SuperUserList {
	t.Helper()
	cfg, err := condorconfig.NewFromReaderWithOptions(strings.NewReader(text), condorconfig.ConfigOptions{Subsystem: "SCHEDD"})
	if err != nil {
		t.Fatal(err)
	}
	return SuperUsers(cfg)
}

func TestSuperUsersFromConfig(t *testing.T) {
	cases := []struct {
		name, text string
		want       []string
	}{
		{"default", "UID_DOMAIN = example.org\n", []string{"root", "condor"}},
		{"configured", "QUEUE_SUPER_USERS = alice, bob@other.org %wheel\n", []string{"alice", "bob@other.org", "%wheel"}},
		{"schedd-scoped", "QUEUE_SUPER_USERS = alice\nSCHEDD.QUEUE_SUPER_USERS = carol\n", []string{"carol"}},
		{"appended", "QUEUE_SUPER_USERS = root, condor\nQUEUE_SUPER_USERS = $(QUEUE_SUPER_USERS), admin\n", []string{"root", "condor", "admin"}},
		{"session identities dropped", "QUEUE_SUPER_USERS = condor, condor@child, condor@parent, condor@family\n", []string{"condor"}},
	}
	for _, tc := range cases {
		if got := readSuperUsers(t, tc.text).Entries; !slices.Equal(got, tc.want) {
			t.Errorf("%s: %q, want %q", tc.name, got, tc.want)
		}
	}
	if got := readSuperUsers(t, "UID_DOMAIN = example.org\n").UIDDomain; got != "example.org" {
		t.Errorf("UIDDomain %q", got)
	}
}

// The account the schedd runs as is a super user unless
// PERSONAL_CONDOR_IS_SUPER_USER is false.
func TestSuperUsersCondorAccount(t *testing.T) {
	l := readSuperUsers(t, "CONDOR_IDS = 4242.4242\n")
	if l.CondorUID != 4242 {
		t.Errorf("CONDOR_IDS 4242: CondorUID %d", l.CondorUID)
	}
	if !l.Contains(context.Background(), Caller{UID: 4242}, nil) {
		t.Error("the CONDOR_IDS account is refused")
	}

	l = readSuperUsers(t, "")
	switch {
	case os.Getuid() == 0 || os.Geteuid() == 0:
		if l.CondorName != "condor" {
			t.Errorf("as root: CondorName %q, want condor", l.CondorName)
		}
	case l.CondorUID != os.Geteuid():
		t.Errorf("not root: CondorUID %d, want this process's %d", l.CondorUID, os.Geteuid())
	}

	l = readSuperUsers(t, "PERSONAL_CONDOR_IS_SUPER_USER = false\nCONDOR_IDS = 4242.4242\n")
	if l.CondorName != "" || l.CondorUID != -1 {
		t.Errorf("PERSONAL_CONDOR_IS_SUPER_USER = false: %q %d", l.CondorName, l.CondorUID)
	}
}

// Contains matches as the schedd's ContainsUserName does.
func TestSuperUsersMatchLikeTheSchedd(t *testing.T) {
	acct := fakeAccounts{
		uids:   map[string]int{"alice": 1001, "root": 0, "condor": 990},
		groups: map[string][]string{"bob": {"wheel", "users"}, "carol": {"users"}},
	}
	list := func(entries ...string) SuperUserList {
		return SuperUserList{Entries: entries, UIDDomain: "example.org", CondorUID: -1}
	}
	api := func(name string) Caller { return Caller{Name: name, UID: -1} }
	cases := []struct {
		name   string
		list   SuperUserList
		caller Caller
		want   bool
	}{
		{"bare entry, qualified caller", list("alice"), api("alice@example.org"), true},
		{"qualified entry, bare caller", list("alice@example.org"), api("alice"), true},
		{"qualified entry, named peer", list("alice@example.org"), Caller{Name: "alice", UID: 1001}, true},
		{"other domain", list("alice@example.org"), api("alice@other.org"), false},
		{"bare entry, other domain", list("alice"), api("alice@other.org"), false},
		{"domain case", list("alice@EXAMPLE.org"), api("alice@example.ORG"), true},
		{"domain prefix", list("alice@ap1"), api("alice@ap1.example.org"), true},
		{"not a dotted prefix", list("alice@ap1"), api("alice@ap10.example.org"), false},
		{"user case", list("alice"), api("Alice@example.org"), false},
		{"group member", list("%wheel"), api("bob@example.org"), true},
		{"group member, named peer", list("%wheel"), Caller{Name: "bob", UID: 1002}, true},
		{"group non-member", list("%wheel"), api("carol@example.org"), false},
		{"group member in another domain", list("%wheel"), api("bob@other.org"), false},
		{"peer by uid", list("alice"), Caller{UID: 1001}, true},
		{"peer by uid, qualified entry", list("alice@example.org"), Caller{UID: 1001}, true},
		{"peer by uid, other domain", list("alice@other.org"), Caller{UID: 1001}, false},
		{"peer by uid, other account", list("alice"), Caller{UID: 1003}, false},
		{"root peer", list("root"), Caller{UID: 0}, true},
		{"unnamed peer, group", list("%wheel"), Caller{UID: 1002}, false},
		{"schedd's account by name", SuperUserList{UIDDomain: "example.org", CondorName: "condor", CondorUID: -1}, api("condor@example.org"), true},
		{"schedd's account, peer", SuperUserList{UIDDomain: "example.org", CondorName: "condor", CondorUID: -1}, Caller{UID: 990}, true},
		{"schedd's account by uid", SuperUserList{UIDDomain: "example.org", CondorUID: 990}, Caller{UID: 990}, true},
		{"session identity", list("condor"), api("condor@family"), false},
		{"wildcard is a name", list("*"), api("anyone@example.org"), false},
		{"empty entry", list(""), api("@example.org"), false},
	}
	for _, tc := range cases {
		if got := tc.list.Contains(context.Background(), tc.caller, acct); got != tc.want {
			t.Errorf("%s: %+v in %q = %v, want %v", tc.name, tc.caller, tc.list.Entries, got, tc.want)
		}
	}
}
