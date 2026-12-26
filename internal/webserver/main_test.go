package webserver

import (
	"os"
	"testing"
)

func TestMain(m *testing.M) {
	// Run as root, the tests register jobs of an unprivileged account
	// (getTestUsername). pelican-web serves those only when it switches to the
	// job's account, which a test process's droppriv manager does not do.
	if os.Geteuid() == 0 {
		managerSwitchesAccount = func() bool { return true }
	}
	os.Exit(m.Run())
}
