package ratelimit

import (
	"strings"
	"testing"

	"github.com/PelicanPlatform/classad/classad"
)

// evalSources evaluates the clause for sources against a job whose
// TransferInput is input. An empty input leaves TransferInput undefined.
func evalSources(t *testing.T, sources []string, input string) bool {
	t.Helper()

	clause := strings.ReplaceAll(sourcesClause(sources), "JOB.", "")
	body := "m = " + clause
	if input != "" {
		body = `TransferInput = "` + input + `"; ` + body
	}
	ad, err := classad.Parse("[" + body + "]")
	if err != nil {
		t.Fatalf("parse ad for clause %s: %v", clause, err)
	}
	v, ok := ad.EvaluateAttrBool("m")
	if !ok {
		t.Fatalf("clause %s did not evaluate to a boolean for input %q", clause, input)
	}
	return v
}

func TestSourcesMatchOSDFSpellings(t *testing.T) {
	inputs := map[string]bool{
		"osdf:///ospool/ligo/data/x.txt":                true,
		"osdf://ospool/ligo/data/x.txt":                 true,
		"stash:///ospool/ligo/x":                        true,
		"pelican://osg-htc.org/ospool/ligo/data/x.txt":  true,
		"PELICAN://OSG-HTC.ORG/ospool/ligo/x":           true,
		"OSDF:///ospool/ligo/x":                         true,
		"osdf:///ospool/ligo":                           true,
		"local.txt, osdf:///ospool/ligo/x":              true,
		"local.txt,osdf:///ospool/ligo/x,other":         true,
		"osdf:///ospool/ligo2/x":                        false,
		"osdf:///ospool/other/ligo/x":                   false,
		"osdf:///OSPOOL/LIGO/x":                         false,
		"pelican://other.example/ospool/ligo/x":         false,
		"https://osg-htc.org/ospool/ligo/x":             false,
		"local/osdf:///ospool/ligo/x":                   false,
		"/ospool/ligo/x":                                false,
		"input.txt":                                     false,
		"":                                              false,
		"osdf:///ospool/other/a, pelican://osg-htc.org": false,
	}
	for _, source := range []string{
		"osdf:///ospool/ligo",
		"osdf://ospool/ligo",
		"osdf:///ospool/ligo/",
		"stash:///ospool/ligo",
		"pelican://osg-htc.org/ospool/ligo",
		"/ospool/ligo",
	} {
		for input, want := range inputs {
			if got := evalSources(t, []string{source}, input); got != want {
				t.Errorf("source %q, TransferInput %q: match = %v, want %v", source, input, got, want)
			}
		}
	}
}

func TestSourcesMatchOtherFederations(t *testing.T) {
	sources := []string{"pelican://fed.example.org:8443/ns/a", "https://Origin.Example.org/data"}
	cases := map[string]bool{
		"pelican://fed.example.org:8443/ns/a/x": true,
		"pelican://FED.example.org:8443/ns/a":   true,
		"pelican://fed.example.org/ns/a/x":      false,
		"pelican://fed.example.org:8443/ns/ab":  false,
		"osdf:///ns/a/x":                        false,
		"https://origin.example.org/data/f":     true,
		"http://origin.example.org/data/f":      false,
		"https://origin.example.org/database":   false,
	}
	for input, want := range cases {
		if got := evalSources(t, sources, input); got != want {
			t.Errorf("TransferInput %q: match = %v, want %v", input, got, want)
		}
	}
}

func TestSourcesEscapeRegexpMetacharacters(t *testing.T) {
	// Each metacharacter must match only itself.
	source := "osdf:///ns/a.b+c*d?e(f)g{h}i|j$k"
	if got := evalSources(t, []string{source}, "osdf:///ns/a.b+c*d?e(f)g{h}i|j$k/file"); !got {
		t.Errorf("literal path did not match its own source; clause %s", sourcesClause([]string{source}))
	}
	for _, input := range []string{
		"osdf:///ns/aXb+c*d?e(f)g{h}i|j$k",  // . as any character
		"osdf:///ns/a.bbc*d?e(f)g{h}i|j$k",  // + as repetition
		"osdf:///ns/a.b+cd?e(f)g{h}i|j$k",   // * as optional
		"osdf:///ns/a.b+c*de(f)g{h}i|j$k",   // ? as optional
		"osdf:///ns/a.b+c*d?efg{h}i|j$k",    // () as a group
		"j$k",                               // | as alternation
		"osdf:///ns/a.b+c*d?e(f)g{h}i|j",    // $ as end anchor
		"osdf:///ns/a.b+c*d?e(f)ghi|j$k",    // {} as a quantifier
		"osdf:///ns/a.b+c*d?e(f)g{h}i|j$kk", // prefix at a component boundary only
	} {
		if evalSources(t, []string{source}, input) {
			t.Errorf("TransferInput %q matched source %q", input, source)
		}
	}
	if clause := sourcesClause([]string{source}); strings.Contains(clause, `\`) {
		t.Errorf("clause %s contains a backslash", clause)
	}
}

func TestSourcesInvalid(t *testing.T) {
	for _, bad := range []string{
		"", "ospool/ligo", "osdf:///a b", "osdf:///a,b", `osdf:///a"b`, `osdf:///a\b`,
		"osdf:///a^b", "osdf:///a[b]", "https:///no-host", "1https://h/x", "://h/x",
	} {
		if err := ValidateSource(bad); err == nil {
			t.Errorf("ValidateSource(%q) = nil, want error", bad)
		}
	}
	// A source that cannot be expressed narrows the rule to nothing rather
	// than dropping the constraint.
	if got := sourcesClause([]string{"osdf:///a b"}); got != "false" {
		t.Errorf("clause for an invalid source = %s, want false", got)
	}
	if _, err := ParseRule("r", "user=a sources=ospool/ligo rate=1"); err == nil {
		t.Error("ParseRule accepted a source that is neither a URL nor an absolute path")
	}
}

func TestMachineSiteAttribute(t *testing.T) {
	cases := map[string]string{
		"MachineAttrGLIDEIN_ResourceName0": "GLIDEIN_ResourceName",
		"machineattrGLIDEIN_Site0":         "GLIDEIN_Site",
		" MachineAttrGLIDEIN_Site0 ":       "GLIDEIN_Site",
		"MachineAttrX10":                   "X1",
		"GLIDEIN_ResourceName":             "GLIDEIN_ResourceName",
		"MachineAttrGLIDEIN_Site1":         "GLIDEIN_Site",
		"MATCH_EXP_JOB_GLIDEIN_Site":       "GLIDEIN_Site",
		"MATCH_GLIDEIN_Site":               "GLIDEIN_Site",
		"match_exp_job_GLIDEIN_Site":       "GLIDEIN_Site",
		"MachineAttr0":                     "MachineAttr0",
		"":                                 "",
	}
	for in, want := range cases {
		if got := MachineSiteAttribute(in); got != want {
			t.Errorf("MachineSiteAttribute(%q) = %q, want %q", in, got, want)
		}
	}
}

// TestSourcesFollowHTCondorURLHandling: HTCondor sends name+osdf://,
// name.osdf:// and name-osdf:// inputs to the osdf plugin; '?' and '#' end a
// path component; repeated slashes and /./ are the same path.
func TestSourcesFollowHTCondorURLHandling(t *testing.T) {
	source := []string{"osdf:///ospool/ligo"}
	cases := map[string]bool{
		"name-osdf:///ospool/ligo/x":                true,
		"a.b+osdf:///ospool/ligo/x":                 true,
		"osdf:///ospool/ligo#frag":                  true,
		"osdf:///ospool/./ligo/x":                   true,
		"osdf:////ospool/ligo/x":                    true,
		"xosdf:///ospool/ligo/x":                    false,
		"pelican://osg-htc.org:8443/ospool/ligo/x":  false,
		"osdf:///ospool/ligo2?x":                    false,
		"https://origin.example.org//data/ligo/x.t": false,
	}
	for input, want := range cases {
		if got := evalSources(t, source, input); got != want {
			t.Errorf("%q: match = %v, want %v", input, got, want)
		}
	}
	// A credential-prefixed source is the same source.
	if !evalSources(t, []string{"token+osdf:///ospool/ligo"}, "osdf:///ospool/ligo/x") {
		t.Error("source token+osdf:// does not match an osdf:// input")
	}
	if !evalSources(t, []string{"https://origin.example.org/data"}, "https://origin.example.org//data/x") {
		t.Error("doubled slash after the host does not match")
	}
}
