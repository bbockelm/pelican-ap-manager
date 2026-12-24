// Package accounts resolves local accounts the way the rest of the machine
// does. Releases are built without cgo, where os/user reads only /etc/passwd
// and /etc/group; these lookups also consult SSSD when nsswitch.conf names it.
package accounts

import (
	"context"
	"errors"
	"slices"

	"github.com/htcondor/golang-htcondor/droppriv"
)

// LookupUID returns the uid of the account name.
func LookupUID(ctx context.Context, name string) (int, error) {
	info, err := droppriv.LookupUser(ctx, name)
	if err != nil {
		return -1, err
	}
	return int(info.UID), nil
}

// MemberGroups returns the groups that list the account name as a member,
// by name: the account's groups without its primary group, which a group's
// member list does not name. A group that could not be named is given by
// number. When a group source was unavailable the groups the others gave
// are returned along with the error.
func MemberGroups(ctx context.Context, name string) ([]string, error) {
	info, err := droppriv.LookupUser(ctx, name)
	if err != nil {
		return nil, err
	}
	groups, err := droppriv.LookupGroups(ctx, name)
	if err != nil {
		var degraded *droppriv.DegradedError
		if !errors.As(err, &degraded) {
			return nil, err
		}
		groups = degraded.Groups
	}
	return slices.DeleteFunc(slices.Clone(groups), func(g string) bool { return g == info.Groupname }), err
}
