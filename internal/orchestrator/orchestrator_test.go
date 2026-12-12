package orchestrator

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/shedrachokonofua/yuba/internal/config"
	"github.com/shedrachokonofua/yuba/internal/engine"
	"github.com/shedrachokonofua/yuba/internal/gitx"
	"github.com/shedrachokonofua/yuba/internal/ledger"
)

func gitCmd(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=Tester", "GIT_AUTHOR_EMAIL=test@example.com",
		"GIT_COMMITTER_NAME=Tester", "GIT_COMMITTER_EMAIL=test@example.com",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, string(out))
	}
	return strings.TrimSpace(string(out))
}

func TestEndToEndLifecycleAncestryWIPGateAndDrift(t *testing.T) {
	ctx := context.Background()

	// Setup fake tofu binary on PATH.
	binDir := t.TempDir()
	fakeTofu := `#!/bin/sh
set -eu
cmd="$1"; shift
case "$cmd" in
  version) echo '{"terraform_version":"1.11.0"}' ;;
  plan)
    for a in "$@"; do case "$a" in -out=*) echo "PLAN" > "${a#-out=}" ;; esac; done
    ;;
  show)
    if [ "${FAKE_ACTION:-update}" = "delete" ]; then
      echo '{"resource_changes":[{"address":"helm_release.api","type":"helm_release","change":{"actions":["delete"]}}]}'
    else
      echo '{"resource_changes":[{"address":"helm_release.api","type":"helm_release","change":{"actions":["update"]}}]}'
    fi
    ;;
  apply)
    echo '{"type":"apply_complete","hook":{"resource":{"addr":"helm_release.api"}}}'
    ;;
esac
`
	if err := os.WriteFile(filepath.Join(binDir, "tofu"), []byte(fakeTofu), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	// Setup bare remote + two clones (simulating Laptop A and Laptop B).
	bare := t.TempDir()
	workA := t.TempDir()
	workB := t.TempDir()
	gitCmd(t, bare, "init", "--bare", "-b", "main")
	gitCmd(t, workA, "init", "-b", "main")
	gitCmd(t, workA, "remote", "add", "origin", bare)
	if err := os.MkdirAll(filepath.Join(workA, "tofu"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(workA, "tofu", "main.tf"), []byte("# v1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	gitCmd(t, workA, "add", ".")
	gitCmd(t, workA, "commit", "-m", "v1")
	gitCmd(t, workA, "push", "-u", "origin", "main")
	gitCmd(t, workB, "clone", bare, ".")

	// Laptop A advances main to v2 and pushes.
	if err := os.WriteFile(filepath.Join(workA, "tofu", "main.tf"), []byte("# v2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	gitCmd(t, workA, "add", ".")
	gitCmd(t, workA, "commit", "-m", "v2")
	gitCmd(t, workA, "push", "origin", "main")

	store := ledger.NewMemoryStore()
	store.SetFingerprint("test-bucket", "terraform.tfstate", "vid:1")

	makeOrch := func(dir string) *Orchestrator {
		cfg := &config.Config{
			Version:  1,
			RepoID:   "acme",
			RepoRoot: dir,
			Ledger:   config.LedgerConfig{Backend: "s3", Bucket: "test-bucket"},
			Git: config.GitConfig{
				Remote:   "origin",
				Mainline: "main",
				WIP:      config.WIPConfig{RefPrefix: "refs/yuba/wip/"},
			},
			Defaults: config.DefaultsConfig{Approval: "auto"},
			Stacks: map[string]config.StackConfig{
				"main": {Engine: "tofu", Dir: "tofu", StateKey: "terraform.tfstate", Run: "local"},
			},
		}
		return &Orchestrator{Cfg: cfg, Store: store, Repo: gitx.Open(dir)}
	}

	// 1. Laptop A applies v2 cleanly -> sets LastMainlineSHA & StateFingerprint.
	var outA bytes.Buffer
	if err := makeOrch(workA).RunStacks(ctx, []string{"main"}, Options{
		Mode: engine.ModePatch, ForceLocal: true, AutoApprove: true, Out: &outA,
	}); err != nil {
		t.Fatalf("Laptop A apply v2 failed: %v\n%s", err, outA.String())
	}

	// 2. Laptop B (still on stale v1) MUST be blocked by ancestry guard!
	var outB bytes.Buffer
	err := makeOrch(workB).RunStacks(ctx, []string{"main"}, Options{
		Mode: engine.ModePatch, ForceLocal: true, AutoApprove: true, Out: &outB,
	})
	if err == nil || !strings.Contains(err.Error(), "does not contain last mainline commit") {
		t.Fatalf("expected ancestry guard block on stale Laptop B, got: %v", err)
	}

	// 3. Patch mode MUST block delete; reconcile allows it.
	t.Setenv("FAKE_ACTION", "delete")
	err = makeOrch(workA).RunStacks(ctx, []string{"main"}, Options{
		Mode: engine.ModePatch, ForceLocal: true, AutoApprove: true, Out: &bytes.Buffer{},
	})
	if err == nil || !strings.Contains(err.Error(), "blocked by patch gate") {
		t.Fatalf("expected patch gate to block delete, got: %v", err)
	}

	// 4. Out-of-band state fingerprint change surfaces drift warning on next plan!
	store.SetFingerprint("test-bucket", "terraform.tfstate", "vid:2")
	t.Setenv("FAKE_ACTION", "update")
	var driftOut bytes.Buffer
	if err := makeOrch(workA).RunStacks(ctx, []string{"main"}, Options{
		Mode: engine.ModePlan, ForceLocal: true, Out: &driftOut,
	}); err != nil {
		t.Fatalf("plan with drift failed: %v", err)
	}
	if !strings.Contains(driftOut.String(), "out-of-band drift") {
		t.Fatalf("expected out-of-band drift warning, got:\n%s", driftOut.String())
	}

	// 5. Dirty worktree on Laptop A triggers auto-WIP + pushes hidden ref refs/yuba/wip/main!
	if err := os.WriteFile(filepath.Join(workA, "tofu", "main.tf"), []byte("# v3 dirty wip\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	var wipOut bytes.Buffer
	if err := makeOrch(workA).RunStacks(ctx, []string{"main"}, Options{
		Mode: engine.ModePatch, ForceLocal: true, AutoApprove: true, Out: &wipOut,
	}); err != nil {
		t.Fatalf("WIP apply failed: %v\n%s", err, wipOut.String())
	}
	if !strings.Contains(wipOut.String(), "refs/yuba/wip/main") {
		t.Fatalf("expected WIP snapshot notice, got:\n%s", wipOut.String())
	}
	h, _, err := store.GetHead(ctx, "main")
	if err != nil || h.WIP == nil || h.WIP.SnapshotRef != "refs/yuba/wip/main" {
		t.Fatalf("expected active WIP lease in ledger head, got: %+v err=%v", h, err)
	}
}
