package statuspage

import (
	"strings"
	"testing"
)

// Ad text in element, attribute (class, data-sort) and
// <title> contexts is escaped.
func TestAdTextEscapedInEveryContext(t *testing.T) {
	markup := `x" onmouseover="alert(1)" a="<script>alert(2)</script></title><img src=x onerror=alert(3)>`
	ads := sampleAds(t, "")
	for _, ad := range ads {
		for _, attr := range []string{"PelicanManagerVersion", "RateLimitMode", "SandboxValidationMode", "ShadowHookMode",
			"RuleName", "User", "Site", "RuleExpression", "StaticLimitExpression", "ValidationMode", "ValidationState",
			"SandboxName", "ValidationError", "RuleSources", "SiteAttributeWarning", "StaticLimitWarning"} {
			if _, ok := ad.Lookup(attr); ok {
				_ = ad.Set(attr, markup)
			}
		}
	}
	cfg := adminConfig(&fakeSource{ads: ads})
	cfg.ScheddName = markup
	_, body := get(t, New(cfg), Path)
	for _, bad := range []string{"<script>alert", "<img src=x", `" onmouseover="`} {
		if strings.Contains(body, bad) {
			t.Errorf("unescaped %q in page", bad)
		}
	}
	if !strings.Contains(body, "&lt;script&gt;") && !strings.Contains(body, "&#34;") {
		t.Errorf("markup text not rendered at all; test did not exercise the template")
	}
}
