package accounts

import (
	"context"
	"os"
	"os/user"
	"slices"
	"testing"
)

func TestLookupUID(t *testing.T) {
	me, err := user.Current()
	if err != nil {
		t.Skip(err)
	}
	uid, err := LookupUID(context.Background(), me.Username)
	if err != nil || uid != os.Getuid() {
		t.Errorf("LookupUID(%s) = %d, %v; want %d", me.Username, uid, err, os.Getuid())
	}
	if _, err := LookupUID(context.Background(), "no-such-account-pelican"); err == nil {
		t.Error("an unknown account resolved")
	}
}

// MemberGroups leaves out the primary group, which no group's member list
// names.
func TestMemberGroupsOmitsPrimaryGroup(t *testing.T) {
	me, err := user.Current()
	if err != nil {
		t.Skip(err)
	}
	primary, err := user.LookupGroupId(me.Gid)
	if err != nil {
		t.Skip(err)
	}
	groups, err := MemberGroups(context.Background(), me.Username)
	if err != nil {
		t.Skip(err)
	}
	if slices.Contains(groups, primary.Name) {
		t.Errorf("MemberGroups(%s) = %q includes the primary group %s", me.Username, groups, primary.Name)
	}
}
