package engine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/shedrachokonofua/yuba/internal/config"
	"github.com/shedrachokonofua/yuba/internal/ledger"
)

// ErrPreviewOnly refuses every mutating run on an engine that can only plan.
// NixOS stays here until activation can roll itself back on the host.
var ErrPreviewOnly = errors.New("nixos stacks are preview only: yuba cannot activate a host safely yet (no automatic rollback)")

// PreviewOnly reports whether an engine has no safe apply.
func PreviewOnly(engineName string) bool { return engineName == "nixos" }

type HostStatus string

const (
	HostUnchanged HostStatus = "unchanged"
	HostChanged   HostStatus = "changed"
	// HostUnknown means the host could not be read. It is never "unchanged".
	HostUnknown HostStatus = "unknown"
)

// HostPlan compares one built system with what its host runs and boots.
type HostPlan struct {
	Name      string       `json:"name"`
	Attr      string       `json:"attr"`
	Address   string       `json:"address"`
	HostKey   string       `json:"host_key"`
	Candidate string       `json:"candidate"`
	Running   string       `json:"running,omitempty"` // /run/current-system
	Profile   string       `json:"profile,omitempty"` // the system profile, used at next boot
	Status    HostStatus   `json:"status"`
	Reason    string       `json:"reason,omitempty"`
	Diff      *ClosureDiff `json:"diff,omitempty"`
}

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

// Plan builds each system and compares it with what the host runs. It only reads from hosts.
func (n *NixOSAdapter) Plan(ctx context.Context, st config.StackConfig, opts PlanOptions) (*PlanArtifact, *PlanSummary, error) {
	if err := visibleToNix(ctx, st.Flake, opts.WorkDir); err != nil {
		return nil, nil, err
	}
	names, err := selectHosts(st.Hosts, opts.Targets)
	if err != nil {
		return nil, nil, err
	}
	ver, _ := n.Version(ctx, opts.Env)
	env := append(os.Environ(), mergeEnv(opts.Env)...)
	sum := &PlanSummary{PreviewOnly: true}

	for _, name := range names {
		h := st.Hosts[name]
		plan := HostPlan{Name: name, Attr: h.Attr, Address: h.Address, HostKey: h.HostKey}
		if plan.Attr == "" {
			plan.Attr = name
		}
		var closure []string
		if plan.Candidate, closure, err = buildSystem(ctx, st, plan.Attr, opts.WorkDir, env); err != nil {
			return nil, nil, err
		}
		change := ledger.RedactedChange{Address: "nixos." + name, Type: "nixos_system"}
		live, err := readHost(ctx, h, env)
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		if err != nil {
			plan.Status, plan.Reason = HostUnknown, err.Error()
			change.Actions = []string{"unknown"}
			sum.Unknown++
		} else {
			plan.Running, plan.Profile = live.running, live.profile
			if plan.Running != plan.Candidate {
				change.Attributes = append(change.Attributes, "running system")
				plan.Diff = DiffClosures(live.closure, closure)
			}
			if plan.Profile != plan.Candidate {
				change.Attributes = append(change.Attributes, "boot default")
			}
			plan.Status = HostUnchanged
			if len(change.Attributes) > 0 {
				plan.Status = HostChanged
				change.Actions = []string{"update"}
				sum.Change++
			}
		}
		if plan.Status != HostUnchanged {
			sum.Changes = append(sum.Changes, change)
		}
		sum.Hosts = append(sum.Hosts, plan)
	}

	sum.PlanSHA256, err = bindHosts(sum.Hosts)
	if err != nil {
		return nil, nil, err
	}
	return &PlanArtifact{SHA256: sum.PlanSHA256, EngineVersion: ver, Targeted: len(opts.Targets) > 0}, sum, nil
}

// Apply always refuses. See ErrPreviewOnly.
func (n *NixOSAdapter) Apply(context.Context, config.StackConfig, *PlanArtifact, ApplyOptions) (*ApplyResult, error) {
	return &ApplyResult{Err: ErrPreviewOnly}, ErrPreviewOnly
}

// bindHosts hashes who each host is, both of its baselines and its candidate.
// A plan made against another machine or another starting point has another hash.
func bindHosts(hosts []HostPlan) (string, error) {
	bound := make([]HostPlan, len(hosts))
	for i, h := range hosts {
		h.Reason, h.Diff = "", nil // explanations, not identity
		bound[i] = h
	}
	raw, err := json.Marshal(bound)
	if err != nil {
		return "", err
	}
	sha := sha256.Sum256(raw)
	return hex.EncodeToString(sha[:]), nil
}

func selectHosts(hosts map[string]config.Host, targets []string) ([]string, error) {
	var names []string
	for _, t := range targets {
		name := strings.TrimPrefix(t, "nixos.")
		if _, ok := hosts[name]; !ok {
			return nil, fmt.Errorf("unknown nixos host %q", t)
		}
		names = append(names, name)
	}
	if len(targets) == 0 {
		for name := range hosts {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	if len(names) == 0 {
		return nil, errors.New("no nixos hosts to plan")
	}
	return names, nil
}

// visibleToNix rejects a local flake with untracked files. Nix leaves them out
// of the build without a word, so the result would not match the working tree.
func visibleToNix(ctx context.Context, flake, dir string) error {
	if !strings.HasPrefix(flake, ".") {
		return nil
	}
	git := func(args ...string) (string, error) {
		cmd := exec.CommandContext(ctx, "git", args...)
		cmd.Dir = dir
		out, err := cmd.Output()
		return strings.TrimSpace(string(out)), err
	}
	root, err := git("rev-parse", "--show-toplevel")
	if err != nil {
		return nil // not a checkout (a runner's bundle): nix reads every file
	}
	files, err := git("-C", root, "ls-files", "--others", "--exclude-standard")
	if err != nil {
		return fmt.Errorf("list untracked files: %w", err)
	}
	if files != "" {
		return fmt.Errorf("nix cannot see these untracked files, so the build would silently leave them out (git add or ignore them):\n%s", files)
	}
	return nil
}

func buildSystem(ctx context.Context, st config.StackConfig, attr, dir string, env []string) (string, []string, error) {
	nix := func(args ...string) ([]string, error) {
		cmd := exec.CommandContext(ctx, "nix", append([]string{"--extra-experimental-features", "nix-command flakes"}, args...)...)
		cmd.Dir, cmd.Env = dir, env
		var stdout, stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		if err := cmd.Run(); err != nil {
			return nil, fmt.Errorf("nix %s %s: %w: %s", args[0], attr, err, strings.TrimSpace(stderr.String()))
		}
		return strings.Fields(stdout.String()), nil
	}
	var store []string
	if st.BuildStore != "" {
		store = []string{"--store", st.BuildStore}
	}
	// Pure and locked: the committed files alone decide the result.
	build := []string{"build", "--print-out-paths", "--no-link", "--no-update-lock-file", "--option", "pure-eval", "true"}
	if st.BuildStore != "" {
		build = append(build, "--eval-store", "auto")
	}
	build = append(append(build, store...), fmt.Sprintf("%s.%q.config.system.build.toplevel", st.Flake, attr))
	out, err := nix(build...)
	if err != nil {
		return "", nil, err
	}
	if len(out) != 1 || !storePath.MatchString(out[0]) {
		return "", nil, fmt.Errorf("nix build %s: expected one store path, got %q", attr, out)
	}
	closure, err := nix(append(append([]string{"path-info", "--recursive"}, store...), out[0])...)
	if err != nil {
		return "", nil, err
	}
	return out[0], closure, checkClosure(out[0], closure)
}

type liveHost struct {
	running, profile string
	closure          []string
}

// readScript runs on the host. Everything in it only reads.
const readScript = `set -eu
running=$(readlink -f /run/current-system)
profile=$(readlink -f /nix/var/nix/profiles/system)
echo "$running"
echo "$profile"
nix-store --query --requisites "$running"
`

// readHost reads a host over a fresh ssh connection that accepts only the reviewed host key.
func readHost(ctx context.Context, h config.Host, env []string) (*liveHost, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	tmp, err := os.MkdirTemp("", "yuba-ssh-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmp)
	known := filepath.Join(tmp, "known_hosts")
	if err := os.WriteFile(known, []byte("yuba-host "+h.HostKey+"\n"), 0o600); err != nil {
		return nil, err
	}
	args := []string{"-T"}
	for _, o := range []string{
		"BatchMode=yes", "ConnectTimeout=10", "ServerAliveInterval=10", "ServerAliveCountMax=3",
		"ControlMaster=no", "ControlPath=none", "ForwardAgent=no", "ClearAllForwardings=yes",
		"StrictHostKeyChecking=yes", "HostKeyAlias=yuba-host", "UpdateHostKeys=no",
		"UserKnownHostsFile=" + known, "GlobalKnownHostsFile=/dev/null",
	} {
		args = append(args, "-o", o)
	}
	cmd := exec.CommandContext(ctx, "ssh", append(args, "--", h.Address, "sh -s")...)
	cmd.Env = env
	cmd.Stdin = strings.NewReader(readScript)
	cmd.WaitDelay = 5 * time.Second
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("read host: %w: %s", err, strings.TrimSpace(stderr.String()))
	}
	lines := strings.Fields(stdout.String())
	if len(lines) < 3 || !storePath.MatchString(lines[0]) || !storePath.MatchString(lines[1]) {
		return nil, errors.New("read host: it did not report a NixOS system")
	}
	live := &liveHost{running: lines[0], profile: lines[1], closure: lines[2:]}
	if err := checkClosure(live.running, live.closure); err != nil {
		return nil, fmt.Errorf("read host: %w", err)
	}
	return live, nil
}

var storePath = regexp.MustCompile(`^/nix/store/[0-9a-z]{32}-[0-9A-Za-z+._?=-]+$`)

func checkClosure(root string, closure []string) error {
	found := false
	for _, p := range closure {
		if !storePath.MatchString(p) {
			return fmt.Errorf("unexpected line in the closure of %s: %q", root, p)
		}
		found = found || p == root
	}
	if !found {
		return fmt.Errorf("the closure of %s does not contain it", root)
	}
	return nil
}
