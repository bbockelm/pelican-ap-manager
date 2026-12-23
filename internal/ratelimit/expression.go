package ratelimit

import (
	"fmt"
	"regexp"
	"strings"
)

// machineAttrCopy matches the job-ad name the schedd gives a machine attribute
// it copies into the job (SYSTEM_JOB_MACHINE_ATTRS): MachineAttr<X>0 for the
// most recent match.
var machineAttrCopy = regexp.MustCompile(`(?i)^MachineAttr(.+)0$`)

// MachineSiteAttribute returns the machine-ad attribute a site= selector is
// evaluated against, given PELICAN_MANAGER_SITE_ATTRIBUTE. A configured
// MachineAttr<X>0 is the job-ad copy of machine attribute <X>, so it maps to
// <X>; any other name is used as-is.
func MachineSiteAttribute(configured string) string {
	configured = strings.TrimSpace(configured)
	if m := machineAttrCopy.FindStringSubmatch(configured); m != nil {
		return m[1]
	}
	return configured
}

// ClassAdExpression renders the rule's selector as the ClassAd expression the
// schedd evaluates for each start decision, or returns the operator's raw
// Expression verbatim when one is set. The schedd evaluates it with JOB (MY)
// as the job ad and TARGET as the matched machine ad.
//
// siteAttribute is PELICAN_MANAGER_SITE_ATTRIBUTE; the site clause tests the
// machine attribute MachineSiteAttribute derives from it.
//
// A wildcard (or empty) selector contributes no clause, so a rule scoped only
// by user matches that user everywhere. A rule with no clauses at all matches
// every job; Validate rejects that unless the operator asked for it explicitly.
func (r Rule) ClassAdExpression(siteAttribute string) string {
	if r.Expression != "" {
		return r.Expression
	}

	var clauses []string
	if isSelector(r.User) {
		clauses = append(clauses, fmt.Sprintf("JOB.Owner =?= %q", r.User))
	}
	if len(r.Sources) > 0 {
		clauses = append(clauses, sourcesClause(r.Sources))
	}
	if attr := MachineSiteAttribute(siteAttribute); isSelector(r.Site) && attr != "" {
		clauses = append(clauses, fmt.Sprintf("TARGET.%s =?= %q", attr, r.Site))
	}

	if len(clauses) == 0 {
		// Deliberate match-everything (all selectors were wildcards).
		return "true"
	}
	return "(" + strings.Join(clauses, " && ") + ")"
}

// isSelector reports whether a selector field constrains anything (i.e. is
// neither empty nor the wildcard).
func isSelector(v string) bool {
	return v != "" && v != Wildcard
}

// LimitName renders the schedd startup-limit display name for a rule. The
// origin is part of the name so an operator reading `condor_q`-adjacent limit
// listings can tell hand-written policy from control-loop output.
func (r Rule) LimitName() string {
	return "pelican_" + string(r.Origin) + "_" + sanitizeLabel(r.Name)
}

// sanitizeLabel reduces a name to characters safe in a limit label.
func sanitizeLabel(s string) string {
	if len(s) > 40 {
		s = s[:40]
	}
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteRune('_')
		}
	}
	return b.String()
}
