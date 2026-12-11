//go:build linux

package runner

import (
	"fmt"
	"net"
	"os"

	"golang.org/x/sys/unix"
)

// verifyPeerCred checks Unix domain socket peer UID via SO_PEERCRED on Linux.
// Only root (UID 0) or the supervisor's own UID / dedicated runner UID may talk to control.sock.
func verifyPeerCred(conn net.Conn) error {
	uc, ok := conn.(*net.UnixConn)
	if !ok {
		return fmt.Errorf("control socket requires unix connection")
	}
	raw, err := uc.SyscallConn()
	if err != nil {
		return err
	}
	var cred *unix.Ucred
	var serr error
	if err := raw.Control(func(fd uintptr) {
		cred, serr = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED)
	}); err != nil {
		return err
	}
	if serr != nil {
		return serr
	}
	myUID := uint32(os.Geteuid())
	if cred.Uid != 0 && cred.Uid != myUID {
		return fmt.Errorf("unauthorized peer uid %d (expected 0 or %d)", cred.Uid, myUID)
	}
	return nil
}
