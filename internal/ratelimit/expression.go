package ratelimit

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"regexp"
	"strings"
)

// machineAttrCopies match the job-ad names under which the schedd and
// negotiator copy a machine attribute <X> into the job:
// MachineAttr<X><N> (SYSTEM_JOB_MACHINE_ATTRS, N the match index, 0 the most
// recent), MATCH_EXP_JOB_<X> and MATCH_<X> ($$() substitution).
var machineAttrCopies = []*regexp.Regexp{
	regexp.MustCompile(`(?i)^MachineAttr(.+)[0-9]$`),
	regexp.MustCompile(`(?i)^MATCH_EXP_JOB_(.+)$`),
	regexp.MustCompile(`(?i)^MATCH_(.+)$`),
}

// MachineSiteAttribute returns the machine-ad attribute a site= selector is
// evaluated against, given PELICAN_MANAGER_SITE_ATTRIBUTE. A job-ad copy of
// machine attribute <X> (MachineAttr<X>0, MATCH_EXP_JOB_<X>, MATCH_<X>) maps to
// <X>; any other name is used as-is.
func MachineSiteAttribute(configured string) string {
	configured = strings.TrimSpace(configured)
	for _, re := range machineAttrCopies {
		if m := re.FindStringSubmatch(configured); m != nil {
			return m[1]
		}
	}
	return configured
}

// SiteClause is the ClassAd clause matching machines whose attr equals site.
// The comparison is case-insensitive (== on strings), like the job-side
// value; =?= true makes an undefined or non-string attribute a non-match
// rather than undefined.
func SiteClause(attr, site string) string {
	return fmt.Sprintf("((TARGET.%s == %q) =?= true)", attr, site)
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
		clauses = append(clauses, SiteClause(attr, r.Site))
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
//
// The name is how a restarted daemon recognizes its limits, so distinct rule
// names must give distinct limit names: see Label.
func (r Rule) LimitName() string {
	return "pelican_" + string(r.Origin) + "_" + Label(r.Name, maxLabel)
}

// maxLabel bounds the rule-name part of a limit name.
const maxLabel = 40

// Label reduces s to characters safe in a limit name, at most max of them
// before a suffix. When that changes s, a short hash of the original is
// appended, so two names that reduce to the same label stay distinct.
func Label(s string, max int) string {
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteRune('_')
		}
	}
	label := b.String()
	if label == s && len(label) <= max {
		return label
	}
	if len(label) > max {
		label = label[:max]
	}
	return label + "_" + ShortHash(s)
}

// ShortHash is a stable 8-hex-digit digest of s.
func ShortHash(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:4])
}
