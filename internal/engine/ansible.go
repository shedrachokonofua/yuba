package engine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"strings"

	"github.com/shedrachokonofua/yuba/internal/config"
	"github.com/shedrachokonofua/yuba/internal/ledger"
)

type AnsibleAdapter struct{}

func (a *AnsibleAdapter) Name() string { return "ansible" }

func (a *AnsibleAdapter) Version(ctx context.Context, env map[string]string) (string, error) {
	cmd := exec.CommandContext(ctx, "ansible-playbook", "--version")
	cmd.Env = append(os.Environ(), mergeEnv(env)...)
	out, err := cmd.Output()
	if err != nil {
		return "", err
	}
	first := strings.SplitN(strings.TrimSpace(string(out)), "\n", 2)[0]
	return first, nil
}

// Plan runs `ansible-playbook --check --diff` and explicitly flags PreviewOnly=true.
func (a *AnsibleAdapter) Plan(ctx context.Context, st config.StackConfig, opts PlanOptions) (*PlanArtifact, *PlanSummary, error) {
	ver, _ := a.Version(ctx, opts.Env)
	args := []string{"--check", "--diff"}
	if st.Inventory != "" {
		args = append(args, "-i", st.Inventory)
	}
	args = append(args, st.Playbook)

	cmd := exec.CommandContext(ctx, "ansible-playbook", args...)
	cmd.Dir = opts.WorkDir
	cmd.Env = append(os.Environ(), mergeEnv(opts.Env)...)
	cmd.Stdout = opts.Out
	cmd.Stderr = opts.Out
	if err := cmd.Run(); err != nil {
		return nil, nil, fmt.Errorf("ansible-playbook --check: %w", err)
	}

	h := sha256.Sum256([]byte(st.Playbook + "|" + st.Inventory))
	sha := hex.EncodeToString(h[:])
	sum := &PlanSummary{
		Change:      1,
		PlanSHA256:  sha,
		PreviewOnly: true,
		Changes: []ledger.RedactedChange{
			{
				Address: "ansible." + st.Playbook,
				Type:    "ansible_playbook",
				Actions: []string{"update"},
			},
		},
	}
	return &PlanArtifact{
		Path:          st.Playbook,
		SHA256:        sha,
		EngineVersion: ver,
	}, sum, nil
}

func (a *AnsibleAdapter) Apply(ctx context.Context, st config.StackConfig, art *PlanArtifact, opts ApplyOptions) (*ApplyResult, error) {
	args := []string{"--diff"}
	if st.Inventory != "" {
		args = append(args, "-i", st.Inventory)
	}
	args = append(args, st.Playbook)

	cmd := exec.CommandContext(ctx, "ansible-playbook", args...)
	cmd.Dir = opts.WorkDir
	cmd.Env = append(os.Environ(), mergeEnv(opts.Env)...)
	cmd.Stdout = opts.Out
	cmd.Stderr = opts.Out
	addr := "ansible." + st.Playbook
	if err := cmd.Run(); err != nil {
		return &ApplyResult{FailedAddrs: []string{addr}, Err: err}, err
	}
	return &ApplyResult{AppliedAddrs: []string{addr}}, nil
}
