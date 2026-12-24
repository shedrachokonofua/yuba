package orchestrator

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/shedrachokonofua/yuba/internal/config"
	"github.com/shedrachokonofua/yuba/internal/engine"
	"github.com/shedrachokonofua/yuba/internal/gitx"
	"github.com/shedrachokonofua/yuba/internal/ledger"
)

func TestLocalGooseNeedsVerifiedHost(t *testing.T) {
	repo, bin := t.TempDir(), t.TempDir()
	touched := filepath.Join(bin, "touched")
	for _, tool := range []string{"nix", "ssh"} {
		if err := os.WriteFile(filepath.Join(bin, tool), []byte("#!/bin/sh\necho "+tool+" >> '"+touched+"'\nexit 1\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	bare := t.TempDir()
	gitCmd(t, bare, "init", "--bare", "-b", "main")
	gitCmd(t, repo, "init", "-b", "main")
	gitCmd(t, repo, "remote", "add", "origin", bare)
	gitCmd(t, repo, "commit", "--allow-empty", "-m", "v1")
	gitCmd(t, repo, "push", "-u", "origin", "main")

	now := time.Now().UTC()
	digest := engine.NixOSOutputsSHA256(map[string]string{"db": "/nix/store/0123456789abcdef0123456789abcdef-nixos-db"})
	verified := ledger.Head{Engine: "nixos", LiveOutputsSHA256: digest, MainlineOutputsSHA256: digest}
	for _, tc := range []struct {
		name     string
		head     *ledger.Head
		disabled bool
		both     bool // apply both stacks with --defer-wip
		want     error
	}{
		{name: "missing", want: engine.ErrUnverifiedHost},
		{name: "disabled", head: &verified, disabled: true, want: engine.ErrUnverifiedHost},
		{name: "unverified", head: &ledger.Head{Engine: "nixos"}, want: engine.ErrUnverifiedHost},
		// Its outputs still match mainline, so only the deferral stops goose.
		{name: "deferred", both: true, want: ErrWIPDeferred, head: &ledger.Head{Engine: "nixos", LiveOutputsSHA256: digest, MainlineOutputsSHA256: digest,
			WIP: &ledger.WIPLease{Holder: ledger.Actor{Host: "elsewhere"}, Since: now, ExpiresAt: now.Add(time.Hour)}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			store := ledger.NewMemoryStore()
			if tc.head != nil {
				if _, err := store.PutHeadCAS(ctx, "database", tc.head, ""); err != nil {
					t.Fatal(err)
				}
			}
			o := &Orchestrator{Store: store, Repo: gitx.Open(repo), Cfg: &config.Config{
				Version: 1, RepoID: "acme", RepoRoot: repo,
				Ledger: config.LedgerConfig{Backend: "s3", Bucket: "b"},
				Git:    config.GitConfig{Remote: "origin", Mainline: "main"},
				Stacks: map[string]config.StackConfig{
					"database": {Engine: "nixos", ApplyEnabled: !tc.disabled, Hosts: map[string]config.Host{"db": {}}},
					"migrations": {Engine: "goose", ApplyEnabled: true, Dir: "clickhouse", DependsOn: []string{"database"},
						Goose: config.GooseConfig{Host: "db", ActivationStack: "database"}},
				},
			}}
			names := []string{"migrations"}
			if tc.both {
				names = []string{"database", "migrations"}
			}
			var out bytes.Buffer
			err := o.RunStacks(ctx, names, Options{Mode: engine.ModePatch, ForceLocal: true, AutoApprove: true, DeferWIP: tc.both, Out: &out})
			if !errors.Is(err, tc.want) {
				t.Fatalf("%v\n%s", err, out.String())
			}
			if tc.both && !strings.Contains(out.String(), "migrations: deferred because upstream database") {
				t.Fatalf("not deferred with its upstream:\n%s", out.String())
			}
			if data, err := os.ReadFile(touched); !os.IsNotExist(err) {
				t.Fatalf("refused run reached a host: %s", data)
			}
			if _, _, err := store.GetHead(ctx, "migrations"); !errors.Is(err, ledger.ErrNotFound) {
				t.Fatalf("refused run left a record: %v", err)
			}
		})
	}
}
