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
		found, err := probe.AnyStartdAd(ctx, fmt.Sprintf("%s =?= %q", attr, site))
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

// siteRuleKey identifies the site-scoped part of a rule set, so a change to it
// triggers a check without waiting out siteCheckInterval.
func siteRuleKey(rules []ratelimit.Rule) string {
	parts := make([]string, 0, len(rules))
	for _, r := range rules {
		if r.Expression == "" && r.Site != "" && r.Site != ratelimit.Wildcard {
			parts = append(parts, r.Name+"="+r.Site)
		}
	}
	sort.Strings(parts)
	return strings.Join(parts, ",")
}

// checkSiteRules refreshes s.siteWarnings for the static rules installed in the
// schedd, at most every siteCheckInterval. A collector that cannot be queried
// leaves the previous result in place; it never affects installation.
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
	key := siteRuleKey(rules)
	if key == "" {
		s.siteWarnings, s.siteCheckKey = nil, ""
		return
	}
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
	s.siteWarnings, s.siteCheckKey, s.siteCheckedAt = warnings, key, time.Now()

	names := make([]string, 0, len(warnings))
	for name := range warnings {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		s.logger.Errorf(htcondorlogging.DestinationGeneral,
			"static rule %s: %s", name, warnings[name])
	}
}
