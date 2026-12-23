//go:build !linux && !darwin

package hookapi

import "net"

// socketPeerUID is unsupported here: every caller is refused.
func socketPeerUID(net.Conn) (int, bool) { return -1, false }
