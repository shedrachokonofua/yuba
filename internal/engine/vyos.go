package engine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/shedrachokonofua/yuba/internal/config"
	"github.com/shedrachokonofua/yuba/internal/ledger"
)

const vyosVersion = "vyos/commit-confirm-v1"
const vyosTarget = "vyos.config"

// The renderer emits VyOS "set" commands. Existing, explicitly retained
// subtrees (including secrets) are copied *inside* the router. A required
// subtree must exist. Everything else participates in a full replace.
type vyosConfig struct {
	Commands []string `json:"commands"`
	Preserve []string `json:"preserve,omitempty"`
	Require  []string `json:"require,omitempty"`
}

type vyosCompare struct {
	Containers bool     `json:"containers"`
	Trust      string   `json:"-"`
	Active     string   `json:"active"`
	Candidate  string   `json:"candidate"`
	Diff       []string `json:"diff"`
}

type vyosTxn interface {
	Compare(vyosConfig) (vyosCompare, error)
	Step(string) error
	FreshSSH(context.Context) error
	Close()
}

// VyOSAdapter holds one isolated configuration session across commit, probes
// and confirm. Dropping it at any point cannot confirm a pending commit.
type VyOSAdapter struct {
	connect func(context.Context, *config.VyOS, string, map[string]string) (vyosTxn, error)
}

func (*VyOSAdapter) Name() string { return "vyos" }

func (*VyOSAdapter) Version(context.Context, map[string]string) (string, error) {
	return vyosVersion, nil
}

func vyosCommand(ctx context.Context, dir string, env map[string]string, argv []string, out io.Writer, tracker *ProcessTracker) error {
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), mergeEnv(env)...)
	cmd.Stdout = out
	if err := cmd.Start(); err != nil {
		return errors.New("could not start command")
	}
	tracker.Set(cmd.Process)
	defer tracker.Set(nil)
	if err := cmd.Wait(); err != nil {
		return errors.New("command failed")
	}
	return nil
}

var vyosPath = regexp.MustCompile(`^(set|delete) [a-z][a-z0-9-]*( [A-Za-z0-9_.:/@+-]+)*$`)

func (v *VyOSAdapter) preview(ctx context.Context, st config.StackConfig, dir string, env map[string]string, tracker *ProcessTracker) (vyosTxn, vyosCompare, *PlanArtifact, error) {
	var cmp vyosCompare
	if err := st.VyOS.Validate(); err != nil {
		return nil, cmp, nil, fmt.Errorf("%w: %w", ErrPreflightBlocked, err)
	}
	var rendered bytes.Buffer
	if err := vyosCommand(ctx, dir, env, st.VyOS.Render, &rendered, tracker); err != nil {
		return nil, cmp, nil, fmt.Errorf("vyos render: %w", err)
	}
	var cfg vyosConfig
	d := json.NewDecoder(&rendered)
	d.DisallowUnknownFields()
	if d.Decode(&cfg) != nil || d.Decode(new(any)) != io.EOF || len(cfg.Commands) == 0 {
		return nil, cmp, nil, errors.New("vyos render: expected one nonempty configuration")
	}
	for _, line := range cfg.Commands {
		if !strings.HasPrefix(line, "set ") || strings.ContainsAny(line, "\r\n\x00") {
			return nil, cmp, nil, errors.New("vyos render: expected single-line set commands")
		}
	}
	connect := v.connect
	if connect == nil {
		connect = connectVyOS
	}
	tx, err := connect(ctx, st.VyOS, dir, env)
	if err != nil {
		return nil, cmp, nil, err
	}
	cmp, err = tx.Compare(cfg)
	if err != nil {
		tx.Close()
		return nil, cmp, nil, err
	}
	active, aerr := hex.DecodeString(cmp.Active)
	candidate, cerr := hex.DecodeString(cmp.Candidate)
	if aerr != nil || cerr != nil || len(active) != sha256.Size || len(candidate) != sha256.Size ||
		(bytes.Equal(active, candidate) != (len(cmp.Diff) == 0)) ||
		slices.ContainsFunc(cmp.Diff, func(line string) bool { return !vyosPath.MatchString(line) }) {
		tx.Close()
		return nil, cmp, nil, errors.New("vyos compare: inconsistent native comparison")
	}
	// Never serialize the candidate or the active configuration into the plan.
	// The apply re-renders and compares again under the same router lock it
	// holds through confirm. Bind the probe, destination and trust inputs too.
	reviewed, _ := json.Marshal([]any{vyosVersion, st.VyOS, cfg, cmp, cmp.Trust})
	digest := sha256.Sum256(reviewed)
	art := &PlanArtifact{Data: digest[:], SHA256: hex.EncodeToString(digest[:]), EngineVersion: vyosVersion, FullRefresh: true}
	return tx, cmp, art, nil
}

func (v *VyOSAdapter) Plan(ctx context.Context, st config.StackConfig, opts PlanOptions) (*PlanArtifact, *PlanSummary, error) {
	if opts.Fast || len(opts.Targets) != 0 {
		return nil, nil, errors.New("vyos requires a full, untargeted plan")
	}
	tx, cmp, art, err := v.preview(ctx, st, opts.WorkDir, opts.Env, opts.Tracker)
	if err != nil {
		return nil, nil, err
	}
	defer tx.Close()
	if err := tx.Step("discard"); err != nil {
		return nil, nil, err
	}
	sum := &PlanSummary{PreviewOnly: !st.ApplyEnabled, PlanSHA256: art.SHA256}
	if len(cmp.Diff) > 0 {
		sum.Change = 1
		sum.Changes = []ledger.RedactedChange{{
			Address: vyosTarget, Type: "vyos_config", Actions: []string{"update"}, Attributes: cmp.Diff,
		}}
	}
	return art, sum, nil
}

func (v *VyOSAdapter) Apply(ctx context.Context, st config.StackConfig, art *PlanArtifact, opts ApplyOptions) (*ApplyResult, error) {
	res := &ApplyResult{}
	if !st.ApplyEnabled || opts.Record == nil {
		return res, errors.New("vyos requires apply_enabled and durable receipts")
	}
	if art == nil || !art.FullRefresh || art.Targeted || art.EngineVersion != vyosVersion || len(art.Data) != sha256.Size {
		return res, errors.New("vyos requires a complete reviewed plan")
	}
	tx, cmp, live, err := v.preview(ctx, st, opts.WorkDir, opts.Env, opts.Tracker)
	if err != nil {
		return res, err
	}
	defer tx.Close()
	if live.SHA256 != art.SHA256 || !bytes.Equal(live.Data, art.Data) {
		return res, fmt.Errorf("vyos baseline or candidate moved since review: %w", ErrPreflightBlocked)
	}
	record := func(phase, outcome string) error {
		if err := opts.Record(vyosTarget, phase, outcome); err != nil {
			return fmt.Errorf("vyos %s receipt: %w", phase, err)
		}
		return nil
	}
	step := func(phase string, mutate bool, fn func() error) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if mutate {
			// An interrupted write leaves an explicitly unknown outcome. A lost
			// response never counts as an observed rollback.
			if err := record(phase, "unknown"); err != nil {
				return err
			}
		}
		if err := fn(); err != nil {
			if mutate {
				if errors.Is(err, ErrPreflightBlocked) {
					return errors.Join(err, record(phase, "failed"))
				}
				return fmt.Errorf("vyos %s: %w: %w", phase, ErrOutcomeUnknown, err)
			}
			return errors.Join(err, record(phase, "failed"))
		}
		return record(phase, "succeeded")
	}
	changed := len(cmp.Diff) != 0
	if changed {
		if err := step("preflight", false, func() error { return tx.Step("preflight") }); err != nil {
			return res, err
		}
		res.FailedAddrs = []string{vyosTarget}
		if err := step("commit_confirm", true, func() error { return tx.Step("commit") }); err != nil {
			if errors.Is(err, ErrPreflightBlocked) {
				res.FailedAddrs = nil
			}
			return res, err
		}
	} else {
		res.FailedAddrs = []string{vyosTarget}
	}
	// No-op applies still require both positive external checks and readback.
	if err := step("ssh_ca", false, func() error {
		if err := tx.Step("trust"); err != nil {
			return err
		}
		probeCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		return tx.FreshSSH(probeCtx)
	}); err != nil {
		return res, err
	}
	if cmp.Containers {
		if err := step("containers", false, func() error { return tx.Step("containers") }); err != nil {
			return res, err
		}
	}
	if err := step("external_probe", false, func() error {
		probeCtx, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		if err := vyosCommand(probeCtx, opts.WorkDir, opts.Env, st.VyOS.Probe, nil, opts.Tracker); err != nil {
			return fmt.Errorf("vyos external probe: %w", err)
		}
		return nil
	}); err != nil {
		return res, err
	}
	if changed {
		if err := step("confirm", true, func() error { return tx.Step("confirm") }); err != nil {
			return res, err
		}
		if err := step("save", true, func() error { return tx.Step("save") }); err != nil {
			return res, err
		}
		res.AppliedAddrs = []string{vyosTarget}
	}
	if err := step("readback", false, func() error { return tx.Step("readback") }); err != nil {
		return res, err
	}
	// Both running and saved state matched this complete tree under the
	// router lock. Publish it only after the readback receipt is durable.
	res.OutputsSHA256 = cmp.Candidate
	res.FailedAddrs = nil
	return res, nil
}
