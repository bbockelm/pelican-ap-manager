//go:build linux

package hookapi

import (
	"net"

	"golang.org/x/sys/unix"
)

// socketPeerUID reads SO_PEERCRED from a Unix-socket connection.
func socketPeerUID(c net.Conn) (int, bool) {
	uc, ok := c.(*net.UnixConn)
	if !ok {
		return -1, false
	}
	raw, err := uc.SyscallConn()
	if err != nil {
		return -1, false
	}
	uid, found := -1, false
	_ = raw.Control(func(fd uintptr) {
		cred, err := unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED)
		if err == nil {
			uid, found = int(cred.Uid), true
		}
	})
	return uid, found
}
