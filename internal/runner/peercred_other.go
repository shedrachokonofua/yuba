//go:build !linux

package runner

import "net"

// verifyPeerCred is a no-op on non-Linux hosts (e.g., darwin unit tests).
// Production remote runners run on Linux + systemd where peercred_linux.go enforces SO_PEERCRED.
func verifyPeerCred(_ net.Conn) error {
	return nil
}
