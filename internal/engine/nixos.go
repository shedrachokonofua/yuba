package engine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"sort"
	"strings"

	"github.com/shedrachokonofua/yuba/internal/config"
	"github.com/shedrachokonofua/yuba/internal/ledger"
)

type NixOSAdapter struct{}

func (n *NixOSAdapter) Name() string { return "nixos" }

func (n *NixOSAdapter) Version(ctx context.Context, env map[string]string) (string, error) {
	cmd := exec.CommandContext(ctx, "nix", "--version")
	cmd.Env = append(os.Environ(), mergeEnv(env)...)
	out, err := cmd.Output()
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(out)), nil
}

// Plan builds the exact NixOS system closures and binds their /nix/store paths for Apply.
func (n *NixOSAdapter) Plan(ctx context.Context, st config.StackConfig, opts PlanOptions) (*PlanArtifact, *PlanSummary, error) {
	ver, _ := n.Version(ctx, opts.Env)
	env := append(os.Environ(), mergeEnv(opts.Env)...)
	storePaths := map[string]string{}
	sum := &PlanSummary{}

	targets := append([]string{}, st.Targets...)
	sort.Strings(targets)
	hasher := sha256.New()

	for _, target := range targets {
		attr := fmt.Sprintf("%s.%q.config.system.build.toplevel", st.Flake, target)
		cmd := exec.CommandContext(ctx, "nix", "--extra-experimental-features", "nix-command flakes",
			"build", "--print-out-paths", "--no-link", attr)
		cmd.Dir = opts.WorkDir
		cmd.Env = env
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil {
			return nil, nil, fmt.Errorf("nix build %s: %w: %s", target, err, strings.TrimSpace(stderr.String()))
		}
		outPath := strings.TrimSpace(stdout.String())
		storePaths[target] = outPath
		hasher.Write([]byte(target + "=" + outPath + "\n"))
		sum.Change++
		sum.Changes = append(sum.Changes, ledger.RedactedChange{
			Address: "nixos." + target,
			Type:    "nixos_closure",
			Actions: []string{"update"},
		})
	}

	planSHA := hex.EncodeToString(hasher.Sum(nil))
	sum.PlanSHA256 = planSHA
	return &PlanArtifact{
		SHA256:        planSHA,
		EngineVersion: ver,
		StorePaths:    storePaths,
	}, sum, nil
}

// Apply copies and activates the EXACT built store paths (never rebuilds at apply time).
func (n *NixOSAdapter) Apply(ctx context.Context, st config.StackConfig, art *PlanArtifact, opts ApplyOptions) (*ApplyResult, error) {
	env := append(os.Environ(), mergeEnv(opts.Env)...)
	res := &ApplyResult{}

	targets := make([]string, 0, len(art.StorePaths))
	for t := range art.StorePaths {
		targets = append(targets, t)
	}
	sort.Strings(targets)

	for _, target := range targets {
		sp := art.StorePaths[target]
		addr := "nixos." + target

		copyCmd := exec.CommandContext(ctx, "nix", "copy", "--to", "ssh-ng://root@"+target, sp)
		copyCmd.Env = env
		copyCmd.Stdout = opts.Out
		copyCmd.Stderr = opts.Out
		if err := copyCmd.Run(); err != nil {
			res.FailedAddrs = append(res.FailedAddrs, addr)
			res.Err = fmt.Errorf("nix copy %s: %w", target, err)
			return res, res.Err
		}

		// Activation step: set system profile & switch-to-configuration.
		switchCmd := exec.CommandContext(ctx, "ssh", "root@"+target,
			fmt.Sprintf("nix-env -p /nix/var/nix/profiles/system --set %q && %q/bin/switch-to-configuration switch", sp, sp))
		switchCmd.Env = env
		switchCmd.Stdout = opts.Out
		switchCmd.Stderr = opts.Out
		if err := switchCmd.Run(); err != nil {
			res.FailedAddrs = append(res.FailedAddrs, addr)
			res.Err = fmt.Errorf("switch-to-configuration %s: %w", target, err)
			return res, res.Err
		}
		res.AppliedAddrs = append(res.AppliedAddrs, addr)
	}
	return res, nil
}
