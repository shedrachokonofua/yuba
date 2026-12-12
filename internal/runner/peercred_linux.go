//go:build linux

package runner

import (
	"fmt"
	"net"
	"os"
	"os/user"
	"strconv"

	"golang.org/x/sys/unix"
)

// verifyPeerCred checks Unix domain socket peer UID via SO_PEERCRED on Linux.
// Only root (UID 0), the supervisor's own dynamic UID, or the configured SSH bridge user
// (YUBA_BRIDGE_USER, default "yuba") may talk to control.sock. Sibling DynamicUser runs
// have distinct UIDs and are rejected.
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
	if cred.Uid == 0 || cred.Uid == myUID {
		return nil
	}
	bridgeUser := os.Getenv("YUBA_BRIDGE_USER")
	if bridgeUser == "" {
		bridgeUser = "yuba"
	}
	if u, err := user.Lookup(bridgeUser); err == nil {
		if uid, perr := strconv.ParseUint(u.Uid, 10, 32); perr == nil && cred.Uid == uint32(uid) {
			return nil
		}
	}
	return fmt.Errorf("unauthorized peer uid %d (expected 0, %d, or %s)", cred.Uid, myUID, bridgeUser)
}
