package orchestrator

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/shedrachokonofua/yuba/internal/config"
	"github.com/shedrachokonofua/yuba/internal/engine"
	"github.com/shedrachokonofua/yuba/internal/gitx"
	"github.com/shedrachokonofua/yuba/internal/ledger"
)

func TestBareRunRefusesUnmatchedFiles(t *testing.T) {
	ctx := context.Background()
	repo, bare := t.TempDir(), t.TempDir()
	gitCmd(t, bare, "init", "--bare", "-b", "main")
	gitCmd(t, repo, "init", "-b", "main")
	gitCmd(t, repo, "remote", "add", "origin", bare)
	gitCmd(t, repo, "commit", "--allow-empty", "-m", "v1")
	gitCmd(t, repo, "push", "-u", "origin", "main")
	head := gitCmd(t, repo, "rev-parse", "HEAD")
	if err := os.WriteFile(filepath.Join(repo, "README.md"), []byte("docs"), 0o600); err != nil {
		t.Fatal(err)
	}
	store := ledger.NewMemoryStore()
	if _, err := store.PutHeadCAS(ctx, "app", &ledger.Head{Engine: "tofu", LastConvergedSHA: head, LastAppliedSHA: head, LastMainlineSHA: head}, ""); err != nil {
		t.Fatal(err)
	}
	o := &Orchestrator{Store: store, Repo: gitx.Open(repo), Cfg: &config.Config{
		Version: 1, RepoID: "acme", RepoRoot: repo,
		Ledger: config.LedgerConfig{Backend: "s3", Bucket: "b"},
		Git:    config.GitConfig{Remote: "origin", Mainline: "main"},
		Stacks: map[string]config.StackConfig{"app": {Engine: "tofu", Dir: "app"}},
	}}
	for _, mode := range []engine.Mode{engine.ModePlan, engine.ModePatch, engine.ModeReconcile} {
		var out bytes.Buffer
		opts := Options{Mode: mode, ForceLocal: true, AutoApprove: true, Out: &out}
		err := o.RunStacks(ctx, nil, opts)
		if !errors.Is(err, config.ErrUnmatchedFiles) || !strings.Contains(err.Error(), "README.md") || failureReason(err) != "unmatched_files" {
			t.Fatalf("%s: %v", mode, err)
		}
		if strings.Contains(out.String(), "stack: app") {
			t.Fatalf("%s started a stack:\n%s", mode, out.String())
		}
		// The ledger, not the file list, decides what --changed runs.
		opts.Changed = true
		if err := o.RunStacks(ctx, nil, opts); err != nil {
			t.Fatalf("%s --changed: %v", mode, err)
		}
	}
}

func TestBareRunRefusesWhenGitCannotCompare(t *testing.T) {
	ctx := context.Background()
	repo := t.TempDir()
	gitCmd(t, repo, "init", "-b", "main")
	gitCmd(t, repo, "commit", "--allow-empty", "-m", "v1")
	g := gitx.Open(repo)
	// origin/main was never fetched.
	if files, err := g.ChangedFiles(ctx, "origin/main"); err == nil || files != nil {
		t.Fatalf("failed diff passed for no changes: %v %v", files, err)
	}
	if files, err := g.ChangedFiles(ctx, "HEAD"); err != nil || len(files) != 0 {
		t.Fatalf("clean tree: %v %v", files, err)
	}
	o := &Orchestrator{Store: ledger.NewMemoryStore(), Repo: g, Cfg: &config.Config{
		Version: 1, RepoID: "acme", RepoRoot: repo,
		Ledger: config.LedgerConfig{Backend: "s3", Bucket: "b"},
		Git:    config.GitConfig{Remote: "origin", Mainline: "main"},
		Stacks: map[string]config.StackConfig{"app": {Engine: "tofu", Dir: "app"}},
	}}
	var out bytes.Buffer
	err := o.RunStacks(ctx, nil, Options{Mode: engine.ModePlan, ForceLocal: true, Out: &out})
	if err == nil || !strings.Contains(err.Error(), "list changed files") || strings.Contains(out.String(), "stack: app") {
		t.Fatalf("%v\n%s", err, out.String())
	}
	// Inside a stack directory the comparison is not needed.
	if err := os.Mkdir(filepath.Join(repo, "app"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Chdir(filepath.Join(repo, "app"))
	if o.Cfg.RepoRoot, err = filepath.EvalSymlinks(repo); err != nil {
		t.Fatal(err)
	}
	if cwd, _ := os.Getwd(); o.Cfg.StackAt(cwd) == "" {
		o.Cfg.RepoRoot = repo
	}
	err = o.RunStacks(ctx, nil, Options{Mode: engine.ModePlan, ForceLocal: true, Out: &out})
	if err != nil && strings.Contains(err.Error(), "list changed files") || !strings.Contains(out.String(), "app") {
		t.Fatalf("%v\n%s", err, out.String())
	}
}
