package engine

import (
	"context"
	"crypto/rand"
	_ "embed"
	"encoding/hex"
	"encoding/json"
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

//go:embed nixos_boot.sh
var nixosBoot string

//go:embed nixos_watchdog.sh
var nixosGuard string

var nixosWatchdog = nixosBoot + "\n" + nixosGuard

const nixosWatch = "/var/lib/yuba/nixos/watch"

// Validate the entire private artifact before the first host changes. A
// baseline/profile split has no unambiguous rollback point.
func approvedHosts(st config.StackConfig, art *PlanArtifact) ([]HostPlan, error) {
	var plans []HostPlan
	if art == nil || json.Unmarshal(art.Data, &plans) != nil || len(plans) == 0 {
		return nil, errors.New("missing NixOS plan")
	}
	digest, err := bindHosts(plans)
	if err != nil || digest != art.SHA256 {
		return nil, errors.New("NixOS plan hash mismatch")
	}
	if !art.Targeted && len(plans) != len(st.Hosts) {
		return nil, errors.New("NixOS host set changed")
	}
	for i, p := range plans {
		h, ok := st.Hosts[p.Name]
		if !ok || p.Name == "" || (i > 0 && plans[i-1].Name >= p.Name) {
			return nil, errors.New("invalid NixOS target set")
		}
		if err := h.ValidateNixOS(true); err != nil {
			return nil, err
		}
		identity := hostIdentity(p.Name, st)
		if p.Address != identity.Address || p.HostKey != identity.HostKey || p.Port != identity.Port || p.Attr != identity.Attr || p.SSHCAFingerprint != identity.SSHCAFingerprint || p.PolicySHA256 != identity.PolicySHA256 {
			return nil, fmt.Errorf("host %q or probe changed since plan", p.Name)
		}
		if !storePath.MatchString(p.Candidate) || !storePath.MatchString(p.Running) || p.Running != p.Profile || p.Boot != p.Profile {
			return nil, fmt.Errorf("host %q needs a single known-good running and boot system", p.Name)
		}
		expected := HostChanged
		if p.Running == p.Candidate {
			expected = HostUnchanged
		}
		if p.Status != expected {
			return nil, fmt.Errorf("host %q has invalid plan status", p.Name)
		}
	}
	return plans, nil
}

func (n *NixOSAdapter) Apply(ctx context.Context, st config.StackConfig, art *PlanArtifact, opts ApplyOptions) (*ApplyResult, error) {
	res := &ApplyResult{}
	fail := func(err error) (*ApplyResult, error) { res.Err = err; return res, err }
	if !st.ApplyEnabled {
		return fail(ErrPreviewOnly)
	}
	if opts.Record == nil {
		return fail(errors.New("NixOS apply requires durable checkpoint recording"))
	}
	plans, err := approvedHosts(st, art)
	if err != nil {
		return fail(err)
	}
	window := n.rollbackWindow
	if window <= 0 {
		window = 5 * time.Minute
	}
	for _, p := range plans {
		a := nixosAttempt{plan: p, host: st.Hosts[p.Name], opts: opts, env: append(os.Environ(), mergeEnv(opts.Env)...), window: window}
		var id [16]byte
		rand.Read(id[:])
		a.id = hex.EncodeToString(id[:])
		target := "nixos." + p.Name
		if err := a.apply(ctx, st.BuildStore); err != nil {
			res.FailedAddrs = append(res.FailedAddrs, target)
			return fail(fmt.Errorf("%s: %w", target, err))
		}
		if p.Status == HostChanged {
			res.AppliedAddrs = append(res.AppliedAddrs, target)
		}
	}
	// A subset or failed run cannot vouch for the whole dependency.
	if !art.Targeted {
		verified := make(map[string]string, len(plans))
		for _, p := range plans {
			verified[p.Name] = p.Candidate
		}
		res.OutputsSHA256 = NixOSOutputsSHA256(st.Hosts, verified)
	}
	return res, nil
}

type nixosAttempt struct {
	plan   HostPlan
	host   config.Host
	id     string
	opts   ApplyOptions
	env    []string
	window time.Duration
}

func (a *nixosAttempt) record(phase, outcome string) error {
	return a.opts.Record("nixos."+a.plan.Name, phase, outcome)
}

func (a *nixosAttempt) apply(ctx context.Context, store string) error {
	if a.plan.Status == HostUnchanged {
		if _, err := a.call(ctx, "unchanged"); err != nil {
			return errors.Join(err, a.record("boot", "failed"))
		}
		if err := a.record("boot", "succeeded"); err != nil {
			return err
		}
		if err := a.probe(ctx); err != nil {
			return err
		}
		if _, err := a.call(ctx, "unchanged"); err != nil {
			return errors.Join(err, a.record("boot", "failed"))
		}
		if a.opts.Out != nil {
			fmt.Fprintf(a.opts.Out, "nixos.%s unchanged, boot and external probe verified\n", a.plan.Name)
		}
		return nil
	}
	if _, err := a.call(ctx, "stage"); err != nil {
		// The stage request may have reached the host before cancellation.
		// An abort is idempotently scoped to this exact attempt.
		if ctx.Err() != nil {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
			defer cancel()
			_, _ = a.call(cleanup, "abort")
		}
		return errors.Join(err, a.record("stage", "failed"))
	}
	fail := func(phase, outcome string, err error) error {
		return errors.Join(err, a.record(phase, outcome), a.recover(ctx))
	}
	if err := a.copy(ctx, store); err != nil {
		return fail("stage", "failed", err)
	}
	if _, err := a.call(ctx, "arm"); err != nil {
		return fail("stage", "failed", err)
	}
	if err := a.record("stage", "succeeded"); err != nil {
		return errors.Join(err, a.recover(ctx))
	}
	if _, err := a.call(ctx, "activate"); err != nil {
		return fail("activate", "unknown", err)
	}
	if err := a.record("activate", "succeeded"); err != nil {
		return errors.Join(err, a.recover(ctx))
	}
	if _, err := a.call(ctx, "verify"); err != nil {
		return fail("probe", "failed", err)
	}
	if err := a.probe(ctx); err != nil {
		return errors.Join(err, a.recover(ctx))
	}
	if _, err := a.call(ctx, "confirm"); err != nil {
		// A lost SSH reply may conceal a completed independent promotion.
		// Only accept an exact, freshly verified, terminal host receipt.
		checkpointErr := a.record("promote", "unknown")
		recoveryErr := a.recover(ctx)
		if errors.Is(recoveryErr, errNixOSPromoted) {
			return errors.Join(checkpointErr, a.record("promote", "succeeded"))
		}
		return errors.Join(err, checkpointErr, recoveryErr)
	}
	return a.record("promote", "succeeded")
}

func (a *nixosAttempt) probe(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	argv := a.host.Probe
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	cmd.Dir, cmd.Env, cmd.WaitDelay = a.opts.WorkDir, a.env, 5*time.Second
	if err := cmd.Run(); err != nil {
		return errors.Join(errors.New("external NixOS service probe failed"), a.record("probe", "failed"))
	}
	return a.record("probe", "succeeded")
}

func (a *nixosAttempt) copy(ctx context.Context, store string) error {
	return withPinnedSSH(a.host, func(dir string, options []string) error {
		// NIX_SSHOPTS applies to both transports. Scope the destination pin
		// to that host so it never authenticates an SSH source builder.
		host := strings.TrimPrefix(a.host.Address, "root@")
		path := filepath.Join(dir, "config")
		if strings.ContainsAny(path, " \n\r\t%") {
			return errors.New("unsafe SSH config path")
		}
		cfg := "Host " + host + "\n  " + strings.Join(options, "\n  ") + "\nHost * !" + host + "\n  Include ~/.ssh/config /etc/ssh/ssh_config\n"
		if err := os.WriteFile(path, []byte(cfg), 0600); err != nil {
			return err
		}
		args := []string{"--extra-experimental-features", "nix-command", "copy"}
		if store != "" {
			args = append(args, "--from", store)
		}
		args = append(args, "--to", "ssh://"+a.host.Address, a.plan.Candidate)
		cmd := exec.CommandContext(ctx, "nix", args...)
		cmd.Dir, cmd.Env, cmd.WaitDelay = a.opts.WorkDir, append(a.env, "NIX_SSHOPTS=-F "+path), 5*time.Second
		if err := cmd.Run(); err != nil {
			return fmt.Errorf("copy approved NixOS closure: %w", err)
		}
		return nil
	})
}

func (a *nixosAttempt) call(ctx context.Context, action string) (string, error) {
	// All interpolated arguments have a fixed format validated by approvedHosts.
	p := a.plan
	command := "bash " + nixosWatch + " " + action + " " + a.id
	var input string
	switch action {
	case "unchanged":
		command = "bash -s -- unchanged '" + p.Running + "' '" + p.SSHCAFingerprint + "'"
		input = nixosWatchdog
	case "stage":
		command = `set -eu; umask 077; script=$(mktemp); trap 'rm -f "$script"' EXIT; cat >"$script"; bash "$script" stage ` + a.id + " '" + p.Running + "' '" + p.Candidate + "' '" + p.SSHCAFingerprint + "'"
		input = nixosWatchdog
	case "arm":
		command += " " + strconv.Itoa(int(a.window/time.Second))
	case "activate", "confirm":
		// Keep the worker, its output and its lock independent of the SSH
		// session. Losing the client must not interrupt bootloader writes.
		command = "systemd-run --quiet --wait --collect --setenv=PATH=" + p.Running + "/sw/bin:/run/wrappers/bin --unit=yuba-" + action + "-" + a.id + " " + p.Running + "/sw/bin/bash " + nixosWatch + " " + action + " " + a.id
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Minute)
	defer cancel()
	out, err := pinnedSSH(ctx, a.host, a.env, command, input)
	if err != nil {
		return "", fmt.Errorf("NixOS %s: %w", action, err)
	}
	return strings.TrimSpace(string(out)), nil
}

var errNixOSPromoted = errors.New("host verified durable NixOS promotion")

func (a *nixosAttempt) recover(ctx context.Context) error {
	// Abort merely asks the host to fire early. Loss of this request cannot
	// disable the timer. Reconnect and check actual state before reporting it.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), a.window+90*time.Second)
	defer cancel()
	accepted := false
	for {
		if !accepted {
			_, err := a.call(ctx, "abort")
			accepted = err == nil
		}
		switch status, _ := a.call(ctx, "status"); status {
		case "rolled_back":
			return errors.Join(ErrRolledBack, a.record("recover", "rolled_back"))
		case "promoted":
			return errNixOSPromoted
		case "superseded":
			return errors.Join(errors.New("outside change superseded the NixOS attempt before activation"), a.record("recover", "unknown"))
		case "rollback_degraded":
			return errors.Join(errors.New("old NixOS generation restored with unresolved service failures"), a.record("recover", "rolled_back"), a.record("recovery_probe", "failed"))
		}
		select {
		case <-ctx.Done():
			return errors.Join(fmt.Errorf("NixOS recovery unverified: %w", ErrOutcomeUnknown), a.record("recover", "unknown"))
		case <-time.After(2 * time.Second):
		}
	}
}
