package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/shedrachokonofua/yuba/internal/config"
)

// Every SSH operation, including a Nix closure copy, must pin the reviewed key.
// Bypass config files and multiplexers so a surviving control socket can never
// masquerade as a working new connection. Use the runner's SSH agent for auth.
func withPinnedSSH(h config.Host, use func([]string) error) error {
	if err := h.ValidateSSH(); err != nil {
		return err
	}
	dir, err := os.MkdirTemp("", "yuba-ssh-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	known := filepath.Join(dir, "known_hosts")
	if err := os.WriteFile(known, []byte("yuba-host "+h.HostKey+"\n"), 0600); err != nil {
		return err
	}
	args := []string{"-F", "/dev/null", "-T"}
	if h.Port != 0 {
		args = append(args, "-p", strconv.Itoa(int(h.Port)))
	}
	for _, o := range []string{
		"BatchMode=yes", "ConnectTimeout=10", "ServerAliveInterval=10", "ServerAliveCountMax=3",
		"ControlMaster=no", "ControlPath=none", "ForwardAgent=no", "ClearAllForwardings=yes",
		"StrictHostKeyChecking=yes", "HostKeyAlias=yuba-host", "UpdateHostKeys=no", "VerifyHostKeyDNS=no",
		"UserKnownHostsFile=" + known, "GlobalKnownHostsFile=/dev/null",
	} {
		args = append(args, "-o", o)
	}
	return use(args)
}

// The caller sets a deadline and supplies a fixed or safely quoted command.
// Keep stdout private and never propagate a remote error stream to the ledger.
func pinnedSSH(ctx context.Context, h config.Host, env []string, command, stdin string) ([]byte, error) {
	var out bytes.Buffer
	err := withPinnedSSH(h, func(args []string) error {
		cmd := exec.CommandContext(ctx, "ssh", append(args, "--", h.Address, command)...)
		cmd.Env = env
		cmd.Stdin = strings.NewReader(stdin)
		cmd.WaitDelay = 5 * time.Second
		var stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = &out, &stderr
		if err := cmd.Run(); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if bytes.Contains(stderr.Bytes(), []byte("timed out")) {
				return errors.New("SSH timed out")
			}
			return fmt.Errorf("pinned SSH: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}
