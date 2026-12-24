package orchestrator

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/shedrachokonofua/yuba/internal/config"
	"github.com/shedrachokonofua/yuba/internal/engine"
	"github.com/shedrachokonofua/yuba/internal/gitx"
	"github.com/shedrachokonofua/yuba/internal/ledger"
	"golang.org/x/crypto/ssh"
)

func TestGooseAloneWaitsForHostChanges(t *testing.T) {
	const running = "/nix/store/0123456789abcdef0123456789abcdef-nixos-db"
	pub, _, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	key, err := ssh.NewPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	host := config.Host{Address: "root@db", HostKey: strings.TrimSpace(string(ssh.MarshalAuthorizedKey(key))), SSHCAFingerprint: ssh.FingerprintSHA256(key), Probe: []string{"true"}}
	hosts := map[string]config.Host{"db": host}
	digest := engine.NixOSOutputsSHA256(hosts, map[string]string{"db": running})

	for _, tc := range []struct {
		name    string
		current string // database version, 1 of 1 is a no-op
		change  string // file changed after the host was applied
		wip     string // "", "same" or "older" snapshot applied from this worktree
		dirty   bool
		held    bool
		calls   string
	}{
		{name: "migration, host current", current: "0", calls: "observe up status sample"},
		{name: "migration, unrelated change", current: "0", change: "notes.txt", calls: "observe up status sample"},
		{name: "migration, host commit waiting", current: "0", change: "nix/db.nix", held: true, calls: "observe"},
		{name: "no-op, host commit waiting", current: "1", change: "nix/db.nix", calls: "observe status sample"},
		{name: "migration, own WIP applied", current: "0", change: "nix/db.nix", dirty: true, wip: "same", calls: "observe up status sample"},
		{name: "migration, own WIP edited", current: "0", change: "nix/db.nix", dirty: true, wip: "older", held: true, calls: "observe"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			repo, bin, bare := t.TempDir(), t.TempDir(), t.TempDir()
			write := func(name, data string) {
				t.Helper()
				p := filepath.Join(repo, name)
				if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(p, []byte(data), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			gitCmd(t, bare, "init", "--bare", "-b", "main")
			gitCmd(t, repo, "init", "-b", "main")
			gitCmd(t, repo, "remote", "add", "origin", bare)
			write("nix/db.nix", "v1")
			write("clickhouse/migrations/001_baseline.sql", "-- +goose NO TRANSACTION\n-- +goose Up\nSELECT 1;\n")
			write("clickhouse/checks/sample.sql", "SELECT 1;\n")
			gitCmd(t, repo, "add", ".")
			gitCmd(t, repo, "commit", "-m", "v1")
			applied := gitCmd(t, repo, "rev-parse", "HEAD")

			calls := filepath.Join(bin, "calls")
			t.Setenv("CALLS", calls)
			t.Setenv("OBSERVED", "missing")
			fake := `#!/bin/sh
cat >/dev/null
for command do :; done
set -- $command
echo "$4" >> "$CALLS"
if [ "$4" = observe ]; then printf '%s\n' "` + running + `" "$OBSERVED"; else echo 'ok 1'; fi
`
			if err := os.WriteFile(filepath.Join(bin, "ssh"), []byte(fake), 0o755); err != nil {
				t.Fatal(err)
			}
			t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
			st := config.StackConfig{Engine: "goose", ApplyEnabled: true, Dir: "clickhouse", DependsOn: []string{"database"},
				Goose: config.GooseConfig{Host: "db", Target: host, ActivationStack: "database"}}
			art, _, err := (&engine.GooseAdapter{}).Plan(ctx, st, engine.PlanOptions{WorkDir: repo, Mode: engine.ModePlan})
			if err != nil {
				t.Fatal(err)
			}
			var plan struct{ Bundle struct{ Digest string } }
			if err := json.Unmarshal(art.Data, &plan); err != nil {
				t.Fatal(err)
			}
			t.Setenv("OBSERVED", "v1 3.30.0 "+plan.Bundle.Digest+" "+tc.current)
			if err := os.Remove(calls); err != nil {
				t.Fatal(err)
			}

			g := gitx.Open(repo)
			head := &ledger.Head{Engine: "nixos", LiveOutputsSHA256: digest, MainlineOutputsSHA256: digest,
				LastConvergedSHA: applied, LastAppliedSHA: applied, LastMainlineSHA: applied}
			if tc.change != "" {
				write(tc.change, "v2")
			}
			if tc.wip != "" {
				snap, err := g.CreateWorktreeSnapshot(ctx, "wip", nil)
				if err != nil {
					t.Fatal(err)
				}
				head.WIP = &ledger.WIPLease{Holder: CurrentActor(g), SnapshotSHA: snap.CommitSHA, TreeID: snap.TreeID}
			}
			if tc.wip == "older" {
				write(tc.change, "v3")
			}
			if tc.change != "" && !tc.dirty {
				gitCmd(t, repo, "add", ".")
				gitCmd(t, repo, "commit", "-m", "v2")
			}
			gitCmd(t, repo, "push", "-u", "origin", "main")
			store := ledger.NewMemoryStore()
			if _, err := store.PutHeadCAS(ctx, "database", head, ""); err != nil {
				t.Fatal(err)
			}
			o := &Orchestrator{Store: store, Repo: g, Cfg: &config.Config{
				Version: 1, RepoID: "acme", RepoRoot: repo,
				Ledger: config.LedgerConfig{Backend: "s3", Bucket: "b"},
				Git:    config.GitConfig{Remote: "origin", Mainline: "main", WIP: config.WIPConfig{RefPrefix: "refs/yuba/wip/"}},
				Stacks: map[string]config.StackConfig{
					"database":   {Engine: "nixos", ApplyEnabled: true, Hosts: hosts, Watch: []string{"nix/**"}},
					"migrations": st,
				},
			}}
			var out bytes.Buffer
			err = o.RunStacks(ctx, []string{"migrations"}, Options{Mode: engine.ModePatch, ForceLocal: true, AutoApprove: true, Out: &out})
			if errors.Is(err, ErrUpstreamDeferred) != tc.held || (err != nil) != tc.held {
				t.Fatalf("%v\n%s", err, out.String())
			}
			got, _ := os.ReadFile(calls)
			if strings.Join(strings.Fields(string(got)), " ") != tc.calls {
				t.Fatalf("host calls %q\n%s", got, out.String())
			}
			h, _, err := store.GetHead(ctx, "migrations")
			if tc.held != errors.Is(err, ledger.ErrNotFound) || (h != nil && h.Intent != nil) {
				t.Fatalf("head %+v %v", h, err)
			}
		})
	}
}
