package ratelimit

import (
	"strings"
	"testing"
)

// Inputs HTCondor routes to the osdf plugin (getURLType(url, true) takes the
// scheme suffix after the last '+', '-' or '.'), or that name an object under
// the source, which the sources= clause does not match.
func TestRegressionSourcesHoles(t *testing.T) {
	source := []string{"osdf:///ospool/ligo"}
	for _, input := range []string{
		"mytoken+osdf:///ospool/ligo/x", // credential-scoped URL, goes to the osdf plugin
		"chtc.osdf:///ospool/ligo/x",    // same, '.' separator
		"osdf:///ospool/ligo?pack=auto", // query on the prefix object itself
		"osdf:///ospool//ligo/x",        // doubled slash
		"pelican://osg-htc.org:443/ospool/ligo/x",
		"a.txt,\tosdf:///ospool/ligo/x", // tab separator (raw job ads, not condor_submit)
	} {
		if !evalSources(t, source, input) {
			t.Errorf("TransferInput %q does not match sources=%v", input, source)
		}
	}
}

// A site attribute that is not MachineAttr<X>0 is used verbatim as the machine
// attribute; the OSPool's common job-side names are not machine attributes.
func TestRegressionSiteAttributeNotMachineAttrForm(t *testing.T) {
	for _, attr := range []string{"MATCH_EXP_JOB_GLIDEIN_Site", "MATCH_GLIDEIN_Site", "MachineAttrGLIDEIN_Site1"} {
		got := MachineSiteAttribute(attr)
		if strings.HasPrefix(strings.ToUpper(got), "MATCH_") || strings.HasSuffix(got, "1") {
			t.Errorf("PELICAN_MANAGER_SITE_ATTRIBUTE=%s -> site= tests TARGET.%s, which no machine ad carries", attr, got)
		}
	}
}
