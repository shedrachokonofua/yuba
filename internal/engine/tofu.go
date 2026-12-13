package engine

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"

	"github.com/shedrachokonofua/yuba/internal/config"
	"github.com/shedrachokonofua/yuba/internal/ledger"
)

type TofuAdapter struct{}

func (t *TofuAdapter) Name() string { return "tofu" }

func (t *TofuAdapter) Version(ctx context.Context, env map[string]string) (string, error) {
	cmd := exec.CommandContext(ctx, "tofu", "version", "-json")
	cmd.Env = append(os.Environ(), mergeEnv(env)...)
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("tofu version -json: %w", err)
	}
	var v struct {
		TerraformVersion string `json:"terraform_version"`
	}
	if err := json.Unmarshal(out, &v); err != nil {
		return "", err
	}
	return v.TerraformVersion, nil
}

// tofuPlanJSON is the minimal redacted subset parsed from `tofu show -json plan.bin`.
// Deliberately omits `before` and `after` so sensitive attribute values are never retained in memory.
type tofuPlanJSON struct {
	ResourceChanges []struct {
		Address         string `json:"address"`
		PreviousAddress string `json:"previous_address"`
		Type            string `json:"type"`
		Change          struct {
			Actions   []string `json:"actions"`
			Importing *struct {
				ID string `json:"id"`
			} `json:"importing"`
		} `json:"change"`
	} `json:"resource_changes"`
	OutputChanges map[string]struct {
		Actions []string `json:"actions"`
	} `json:"output_changes"`
}

// ParseTofuPlanJSON converts `tofu show -json` output into a strictly redacted PlanSummary.
func ParseTofuPlanJSON(raw []byte) (*PlanSummary, error) {
	var pj tofuPlanJSON
	if err := json.Unmarshal(raw, &pj); err != nil {
		return nil, fmt.Errorf("parse tofu plan JSON: %w", err)
	}
	sum := &PlanSummary{}
	for _, rc := range pj.ResourceChanges {
		kind := classifyActions(rc.Change.Actions)
		if rc.Change.Importing != nil {
			sum.HasStructural = true
			sum.StructuralWhy = append(sum.StructuralWhy, "import:"+rc.Address)
		}
		if rc.PreviousAddress != "" && rc.PreviousAddress != rc.Address {
			sum.HasStructural = true
			sum.StructuralWhy = append(sum.StructuralWhy, "moved:"+rc.Address)
		}
		if kind == "no-op" {
			continue
		}
		switch kind {
		case "create":
			sum.Add++
		case "update":
			sum.Change++
		case "delete":
			sum.Destroy++
			sum.HasStructural = true
			sum.StructuralWhy = append(sum.StructuralWhy, "delete:"+rc.Address)
		case "replace":
			sum.Replace++
			sum.HasStructural = true
			sum.StructuralWhy = append(sum.StructuralWhy, "replace:"+rc.Address)
		case "forget":
			sum.Forget++
			sum.HasStructural = true
			sum.StructuralWhy = append(sum.StructuralWhy, "forget:"+rc.Address)
		}
		sum.Changes = append(sum.Changes, ledger.RedactedChange{
			Address: rc.Address,
			Type:    rc.Type,
			Actions: rc.Change.Actions,
		})
	}
	for _, oc := range pj.OutputChanges {
		if classifyActions(oc.Actions) != "no-op" {
			sum.HasOutputChanges = true
			break
		}
	}
	return sum, nil
}

// HashOutputs returns a canonical SHA-256 fingerprint of the stack's live OpenTofu outputs
// without retaining or persisting any output values.
func (t *TofuAdapter) HashOutputs(ctx context.Context, st config.StackConfig, workDir string, env map[string]string) (string, error) {
	stackDir := filepath.Join(workDir, st.Dir)
	cmd := exec.CommandContext(ctx, "tofu", "output", "-json")
	cmd.Dir = stackDir
	cmd.Env = append(os.Environ(), mergeEnv(env)...)
	out, err := cmd.Output()
	if err != nil {
		return "", err
	}
	trimmed := bytes.TrimSpace(out)
	if len(trimmed) == 0 {
		trimmed = []byte("{}")
	}
	var parsed any
	if err := json.Unmarshal(trimmed, &parsed); err != nil {
		return "", fmt.Errorf("parse tofu output -json: %w", err)
	}
	canonical, err := json.Marshal(parsed)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(canonical)
	return hex.EncodeToString(sum[:]), nil
}

// ParseTofuApplyJSON parses line-delimited `tofu apply -json` events and extracts
// every resource that succeeded or errored (guaranteeing provenance even on partial failure).
func ParseTofuApplyJSON(r io.Reader) (applied []string, failed []string) {
	seenOK := map[string]bool{}
	seenErr := map[string]bool{}
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		var ev struct {
			Type string `json:"type"`
			Hook struct {
				Resource struct {
					Addr string `json:"addr"`
				} `json:"resource"`
			} `json:"hook"`
		}
		if err := json.Unmarshal(sc.Bytes(), &ev); err != nil {
			continue
		}
		addr := ev.Hook.Resource.Addr
		if addr == "" {
			continue
		}
		switch ev.Type {
		case "apply_complete":
			if !seenOK[addr] {
				seenOK[addr] = true
				applied = append(applied, addr)
			}
		case "apply_errored":
			if !seenErr[addr] {
				seenErr[addr] = true
				failed = append(failed, addr)
			}
		}
	}
	return applied, failed
}

func runTofuShowJSON(ctx context.Context, stackDir string, env []string, planFile string) ([]byte, string, error) {
	cmd := exec.CommandContext(ctx, "tofu", "show", "-json", planFile)
	cmd.Dir = stackDir
	cmd.Env = env
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		se := strings.TrimSpace(stderr.String())
		if se != "" {
			return nil, se, fmt.Errorf("tofu show -json: %w: %s", err, se)
		}
		return nil, "", fmt.Errorf("tofu show -json: %w", err)
	}
	return stdout.Bytes(), strings.TrimSpace(stderr.String()), nil
}

// isUntargetedSchemaMismatch detects OpenTofu's known failure when `tofu show -json`
// tries to marshal a targeted plan whose untargeted prior_state entries still have an
// older provider schema version (since -target skips upgrading untargeted state).
func isUntargetedSchemaMismatch(stderr string) bool {
	return strings.Contains(stderr, "schema version") && strings.Contains(stderr, "does not match version")
}

func hashFileSHA256(path string) (string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:]), nil
}

func (t *TofuAdapter) Plan(ctx context.Context, st config.StackConfig, opts PlanOptions) (*PlanArtifact, *PlanSummary, error) {
	stackDir := filepath.Join(opts.WorkDir, st.Dir)
	env := append(os.Environ(), mergeEnv(opts.Env)...)

	if opts.MirrorDir != "" {
		cliCfg := filepath.Join(opts.WorkDir, ".yuba-tofurc")
		body := fmt.Sprintf("provider_installation {\n  filesystem_mirror {\n    path = %q\n  }\n}\n", opts.MirrorDir)
		if err := os.WriteFile(cliCfg, []byte(body), 0o600); err != nil {
			return nil, nil, err
		}
		env = append(env, "TF_CLI_CONFIG_FILE="+cliCfg)
	}

	// Auto-initialize fresh checkouts / remote runner sandboxes where .terraform/ is absent.
	if _, serr := os.Stat(filepath.Join(stackDir, ".terraform")); os.IsNotExist(serr) {
		initArgs := []string{"init", "-input=false"}
		if len(st.BackendConfig) > 0 {
			keys := make([]string, 0, len(st.BackendConfig))
			for k := range st.BackendConfig {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				initArgs = append(initArgs, fmt.Sprintf("-backend-config=%s=%s", k, st.BackendConfig[k]))
			}
		}
		initCmd := exec.CommandContext(ctx, "tofu", initArgs...)
		initCmd.Dir = stackDir
		initCmd.Env = env
		if opts.Out != nil {
			sw := &syncWriter{w: opts.Out}
			initCmd.Stdout = sw
			initCmd.Stderr = sw
		}
		if err := initCmd.Run(); err != nil {
			return nil, nil, fmt.Errorf("tofu init: %w", err)
		}
	}

	ver, _ := t.Version(ctx, opts.Env)

	planDir, err := os.MkdirTemp("", "yuba-plan-*")
	if err != nil {
		return nil, nil, err
	}
	planFile := filepath.Join(planDir, "plan.bin")

	runFullPlan := func() error {
		cmd := exec.CommandContext(ctx, "tofu", "plan", "-input=false", "-out="+planFile)
		cmd.Dir = stackDir
		cmd.Env = env
		cmd.Stdout = opts.Out
		cmd.Stderr = opts.Out
		if err := cmd.Run(); err != nil {
			return fmt.Errorf("tofu plan: %w", err)
		}
		return nil
	}

	var (
		targeted         bool
		explicitTargeted bool
		targetAddrs      []string
	)

	// Explicit --target plan: restrict strictly to the caller's addresses.
	if len(opts.Targets) > 0 && opts.Mode != ModeReconcile {
		targetAddrs = append([]string(nil), opts.Targets...)
		targetFile := filepath.Join(planDir, "targets.txt")
		if werr := os.WriteFile(targetFile, []byte(strings.Join(targetAddrs, "\n")+"\n"), 0o600); werr != nil {
			return nil, nil, fmt.Errorf("write target file: %w", werr)
		}
		targeted = true
		explicitTargeted = true
		args := []string{"plan", "-input=false", "-target-file=" + targetFile, "-out=" + planFile}
		cmd := exec.CommandContext(ctx, "tofu", args...)
		cmd.Dir = stackDir
		cmd.Env = env
		cmd.Stdout = opts.Out
		cmd.Stderr = opts.Out
		if err := cmd.Run(); err != nil {
			return nil, nil, fmt.Errorf("tofu targeted plan: %w", err)
		}
	} else if opts.Fast && opts.Mode != ModeReconcile {
		// Optional 2-phase fast plan: -refresh=false -> extract targets -> refreshed targeted plan.
		p1File := filepath.Join(planDir, "phase1.bin")
		cmd1 := exec.CommandContext(ctx, "tofu", "plan", "-refresh=false", "-input=false", "-out="+p1File)
		cmd1.Dir = stackDir
		cmd1.Env = env
		if err := cmd1.Run(); err == nil {
			if raw1, _, serr := runTofuShowJSON(ctx, stackDir, env, p1File); serr == nil {
				if sum1, perr := ParseTofuPlanJSON(raw1); perr == nil && len(sum1.Changes) > 0 && !sum1.HasStructural {
					for _, ch := range sum1.Changes {
						targetAddrs = append(targetAddrs, ch.Address)
					}
					targetFile := filepath.Join(planDir, "targets.txt")
					if werr := os.WriteFile(targetFile, []byte(strings.Join(targetAddrs, "\n")+"\n"), 0o600); werr == nil {
						targeted = true
						args := []string{"plan", "-input=false", "-target-file=" + targetFile, "-out=" + planFile}
						cmd2 := exec.CommandContext(ctx, "tofu", args...)
						cmd2.Dir = stackDir
						cmd2.Env = env
						cmd2.Stdout = opts.Out
						cmd2.Stderr = opts.Out
						if err := cmd2.Run(); err != nil {
							return nil, nil, fmt.Errorf("tofu targeted plan: %w", err)
						}
					}
				}
			}
		}
	}

	if !targeted {
		if err := runFullPlan(); err != nil {
			return nil, nil, err
		}
	}

	// Parse redacted summary from `tofu show -json plan.bin`.
	rawJSON, showStderr, err := runTofuShowJSON(ctx, stackDir, env, planFile)
	if err != nil && targeted && !explicitTargeted && isUntargetedSchemaMismatch(showStderr) {
		if opts.Out != nil {
			fmt.Fprintf(opts.Out, "⚠ --fast targeted plan hit provider schema version mismatch in untargeted state (%s); falling back to full plan\n", showStderr)
		}
		targeted = false
		targetAddrs = nil
		if ferr := runFullPlan(); ferr != nil {
			return nil, nil, ferr
		}
		rawJSON, _, err = runTofuShowJSON(ctx, stackDir, env, planFile)
	}
	if err != nil {
		return nil, nil, err
	}

	// Hash plan.bin for TOCTOU-free approval binding.
	planSHA, err := hashFileSHA256(planFile)
	if err != nil {
		return nil, nil, err
	}
	sum, err := ParseTofuPlanJSON(rawJSON)
	if err != nil {
		return nil, nil, err
	}
	sum.PlanSHA256 = planSHA

	return &PlanArtifact{
		Path:            planFile,
		SHA256:          planSHA,
		EngineVersion:   ver,
		Targeted:        targeted,
		TargetAddresses: targetAddrs,
	}, sum, nil
}

func (t *TofuAdapter) Apply(ctx context.Context, st config.StackConfig, art *PlanArtifact, opts ApplyOptions) (*ApplyResult, error) {
	stackDir := filepath.Join(opts.WorkDir, st.Dir)
	cmd := exec.CommandContext(ctx, "tofu", "apply", "-input=false", "-json", art.Path)
	cmd.Dir = stackDir
	cmd.Env = append(os.Environ(), mergeEnv(opts.Env)...)

	var buf bytes.Buffer
	if opts.Out != nil {
		sw := &syncWriter{w: opts.Out}
		cmd.Stdout = io.MultiWriter(&buf, sw)
		cmd.Stderr = sw
	} else {
		cmd.Stdout = &buf
	}

	if err := cmd.Start(); err != nil {
		return &ApplyResult{Err: err}, err
	}
	opts.Tracker.Set(cmd.Process)
	runErr := cmd.Wait()
	opts.Tracker.Set(nil)

	applied, failed := ParseTofuApplyJSON(&buf)
	var outHash string
	if runErr == nil {
		if h, herr := t.HashOutputs(ctx, st, opts.WorkDir, opts.Env); herr == nil {
			outHash = h
		}
	}
	return &ApplyResult{
		AppliedAddrs:  applied,
		FailedAddrs:   failed,
		OutputsSHA256: outHash,
		Err:           runErr,
	}, runErr
}
