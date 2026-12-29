package config

import "testing"

// With no schedd name configured, the ads carry the host name a schedd
// without SCHEDD_NAME advertises, not an empty ScheddName.
func TestAdvertisedScheddFallsBackToFullHostname(t *testing.T) {
	cases := []struct {
		name   string
		macros map[string]string
		want   string
	}{
		{"full hostname", map[string]string{"FULL_HOSTNAME": "ap1.example.org"}, "ap1.example.org"},
		{"schedd name wins", map[string]string{"FULL_HOSTNAME": "ap1.example.org", "SCHEDD_NAME": "ap1"}, "ap1"},
		{"pelican macro wins", map[string]string{
			"FULL_HOSTNAME": "ap1.example.org", "SCHEDD_NAME": "ap1", "PELICAN_MANAGER_SCHEDD_NAME": "other",
		}, "other"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := AdvertisedSchedd(newCondorConfig(t, tc.macros)); got != tc.want {
				t.Errorf("AdvertisedSchedd = %q, want %q", got, tc.want)
			}
		})
	}

	// The configured name, which locates the schedd, stays empty.
	if _, schedd := CollectorAndSchedd(newCondorConfig(t, map[string]string{"FULL_HOSTNAME": "ap1.example.org"})); schedd != "" {
		t.Errorf("CollectorAndSchedd schedd = %q, want empty", schedd)
	}
}
