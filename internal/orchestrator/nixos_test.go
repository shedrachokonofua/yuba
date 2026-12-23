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

// No mutating run may reach a NixOS host, and one must not stop other stacks either.
func TestNixOSStackIsNeverApplied(t *testing.T) {
	bin := t.TempDir()
	touched := filepath.Join(bin, "touched")
	for _, tool := range []string{"nix", "ssh"} {
		if err := os.WriteFile(filepath.Join(bin, tool), []byte("#!/bin/sh\necho x >> '"+touched+"'\nexit 1\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	repo := t.TempDir()
	gitCmd(t, repo, "init", "-b", "main")
	gitCmd(t, repo, "commit", "--allow-empty", "-m", "v1")
	store := ledger.NewMemoryStore()
	o := &Orchestrator{Store: store, Repo: gitx.Open(repo), Cfg: &config.Config{
		Version: 1, RepoID: "acme", RepoRoot: repo,
		Ledger: config.LedgerConfig{Backend: "s3", Bucket: "b"},
		Git:    config.GitConfig{Remote: "origin", Mainline: "main"},
		Stacks: map[string]config.StackConfig{"hosts": {Engine: "nixos", Flake: ".#nixosConfigurations", Hosts: map[string]config.Host{
			"web": {Address: "root@web", HostKey: "ssh-ed25519 AAAA"},
		}}},
	}}
	var out bytes.Buffer
	for _, mode := range []engine.Mode{engine.ModePatch, engine.ModeReconcile} {
		err := o.RunStacks(context.Background(), []string{"hosts"}, Options{Mode: mode, ForceLocal: true, AutoApprove: true, Out: &out})
		if !errors.Is(err, engine.ErrPreviewOnly) {
			t.Fatalf("%s by name: %v", mode, err)
		}
		if err := o.RunStacks(context.Background(), nil, Options{Mode: mode, Changed: true, ForceLocal: true, AutoApprove: true, Out: &out}); err != nil {
			t.Fatalf("%s --changed: %v", mode, err)
		}
	}
	if !strings.Contains(out.String(), "stack hosts: not applied") {
		t.Fatalf("skipped without saying so:\n%s", out.String())
	}
	if _, err := os.Stat(touched); !os.IsNotExist(err) {
		t.Fatal("a refused apply still ran nix or ssh")
	}
	if _, _, err := store.GetHead(context.Background(), "hosts"); !errors.Is(err, ledger.ErrNotFound) {
		t.Fatalf("a refused apply was recorded as converged: %v", err)
	}
}
