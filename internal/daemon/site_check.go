package daemon

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/bbockelm/pelican-ap-manager/internal/condor"
	"github.com/bbockelm/pelican-ap-manager/internal/ratelimit"
	htcondorlogging "github.com/htcondor/golang-htcondor/logging"
)

// siteCheckInterval is how often the collector is asked whether the machine
// ads carry what the static site= rules test. A change to the rule set checks
// at the next advertise cycle regardless.
const siteCheckInterval = 10 * time.Minute

// CheckSiteRules asks the collector whether each site-scoped rule can match:
// some startd ad must carry the machine attribute derived from siteAttribute
// (PELICAN_MANAGER_SITE_ATTRIBUTE) with the rule's site value. It returns a
// warning per rule name that cannot; rules without a site selector, and raw
// expr= rules, are not checked.
//
// Each distinct site costs one collector query limited to one ad; a query for
// the attribute alone is added only when some site is missing.
func CheckSiteRules(ctx context.Context, probe condor.StartdProber, siteAttribute string, rules []ratelimit.Rule) (map[string]string, error) {
	attr := ratelimit.MachineSiteAttribute(siteAttribute)

	bySite := make(map[string][]string)
	for _, r := range rules {
		if r.Expression != "" || r.Site == "" || r.Site == ratelimit.Wildcard {
			continue
		}
		bySite[r.Site] = append(bySite[r.Site], r.Name)
	}
	warnings := make(map[string]string)
	if len(bySite) == 0 {
		return warnings, nil
	}
	if attr == "" {
		for _, names := range bySite {
			for _, name := range names {
				warnings[name] = "PELICAN_MANAGER_SITE_ATTRIBUTE is empty, so site= is not applied"
			}
		}
		return warnings, nil
	}

	var missing []string
	for site := range bySite {
		// == is case-insensitive on strings, as the limit's own test is.
		found, err := probe.AnyStartdAd(ctx, fmt.Sprintf("%s == %q", attr, site))
		if err != nil {
			return nil, err
		}
		if !found {
			missing = append(missing, site)
		}
	}
	if len(missing) == 0 {
		return warnings, nil
	}

	defined, err := probe.AnyStartdAd(ctx, fmt.Sprintf("%s =!= undefined", attr))
	if err != nil {
		return nil, err
	}
	for _, site := range missing {
		msg := fmt.Sprintf("no machine ad has %s = %q", attr, site)
		if !defined {
			msg = fmt.Sprintf("no machine ad defines %s", attr)
		}
		for _, name := range bySite[site] {
			warnings[name] = msg
		}
	}
	return warnings, nil
}

// siteSignature is what a rule's site check depends on; empty for a rule
// without a site selector.
func siteSignature(siteAttribute string, r ratelimit.Rule) string {
	if r.Expression != "" || r.Site == "" || r.Site == ratelimit.Wildcard {
		return ""
	}
	return ratelimit.MachineSiteAttribute(siteAttribute) + "=" + r.Site
}

// siteRuleKey identifies the site-scoped part of a rule set, so a change to it
// triggers a check without waiting out siteCheckInterval.
func siteRuleKey(siteAttribute string, rules []ratelimit.Rule) string {
	parts := make([]string, 0, len(rules))
	for _, r := range rules {
		if sig := siteSignature(siteAttribute, r); sig != "" {
			parts = append(parts, r.Name+":"+sig)
		}
	}
	sort.Strings(parts)
	return strings.Join(parts, ",")
}

// checkSiteRules refreshes, at most every siteCheckInterval, s.siteWarnings
// for the static rules installed in the schedd and s.siteAttrWarning for the
// site attribute itself, which dynamic rules use. A collector that cannot be
// queried leaves earlier results for unchanged rules in place; a rule whose
// site changed since its last check has no warning until it is checked. The
// check never affects installation.
func (s *Service) checkSiteRules() {
	if s.limitMgr == nil {
		return
	}
	probe, ok := s.condor.(condor.StartdProber)
	if !ok {
		return
	}

	var rules []ratelimit.Rule
	for _, lim := range s.limitMgr.installedLimits() {
		if lim.rule.Origin == ratelimit.OriginStatic {
			rules = append(rules, lim.rule)
		}
	}

	// Drop results for rules whose site changed or that are gone.
	current := make(map[string]string, len(rules))
	for _, r := range rules {
		if sig := siteSignature(s.siteAttribute, r); sig != "" {
			current[r.Name] = sig
		}
	}
	for name, sig := range s.siteChecked {
		if current[name] != sig {
			delete(s.siteChecked, name)
			delete(s.siteWarnings, name)
		}
	}

	key := siteRuleKey(s.siteAttribute, rules)
	if key == s.siteCheckKey && time.Since(s.siteCheckedAt) < siteCheckInterval {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	warnings, err := CheckSiteRules(ctx, probe, s.siteAttribute, rules)
	if err != nil {
		s.Printf("site rule check: collector query failed (will retry): %v", err)
		return
	}
	attrWarning, err := checkSiteAttribute(ctx, probe, s.siteAttribute)
	if err != nil {
		s.Printf("site attribute check: collector query failed (will retry): %v", err)
		return
	}
	previous := s.siteWarnings
	s.siteWarnings, s.siteCheckKey, s.siteCheckedAt = warnings, key, time.Now()
	s.siteChecked = current
	if attrWarning != "" && attrWarning != s.siteAttrWarning {
		s.logger.Errorf(htcondorlogging.DestinationGeneral, "dynamic rules: %s", attrWarning)
	}
	s.siteAttrWarning = attrWarning

	// A warning is logged when it first appears or changes, not on every
	// check; the ads carry it for as long as it holds.
	names := make([]string, 0, len(warnings))
	for name, w := range warnings {
		if previous[name] != w {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	for _, name := range names {
		s.logger.Errorf(htcondorlogging.DestinationGeneral,
			"static rule %s: %s", name, warnings[name])
	}
}

// checkSiteAttribute returns a warning when no machine ad defines the machine
// attribute derived from siteAttribute, which every site-scoped limit tests.
func checkSiteAttribute(ctx context.Context, probe condor.StartdProber, siteAttribute string) (string, error) {
	attr := ratelimit.MachineSiteAttribute(siteAttribute)
	if attr == "" {
		return "", nil
	}
	defined, err := probe.AnyStartdAd(ctx, fmt.Sprintf("%s =!= undefined", attr))
	if err != nil || defined {
		return "", err
	}
	return fmt.Sprintf("no machine ad defines %s", attr), nil
}
