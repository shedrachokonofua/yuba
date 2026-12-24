package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/shedrachokonofua/yuba/internal/config"
)

const gooseHeader = "-- +goose NO TRANSACTION\n-- +goose Up\n"

func gooseFixture(t *testing.T) (string, config.StackConfig) {
	t.Helper()
	dir := t.TempDir()
	for _, sub := range []string{"clickhouse/migrations", "clickhouse/checks"} {
		if err := os.MkdirAll(filepath.Join(dir, sub), 0700); err != nil {
			t.Fatal(err)
		}
	}
	for path, data := range map[string]string{
		"migrations/047_baseline.sql": gooseHeader + "SELECT throwIf(0, 'private fixture');\n",
		"migrations/048_extend.sql":   gooseHeader + "ALTER TABLE db.t ADD COLUMN IF NOT EXISTS a String;\n",
		"checks/sample.sql":           "SELECT 1;\n",
	} {
		if err := os.WriteFile(filepath.Join(dir, "clickhouse", path), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	const script = `#!/bin/sh
set -eu
for command do :; done
case "$command" in "bash -s -- "*) ;; *) exit 3 ;; esac
[ "$(cat)" = "$TEST_REMOTE_SCRIPT" ] || exit 4
printf '%s\n' 'set -eu' 'running=$TEST_RUNNING' "$TEST_BODY" | sh -c "$command"
`
	const helper = `#!/bin/sh
set -eu
phase=$1
if [ "$phase" = observe ]; then
  echo observe >> "$TEST_LOG"; echo "$OBSERVED"; exit 0
fi
read -r cli digest current target
echo "$phase $current $target" >> "$TEST_LOG"
[ "$cli" = 3.30.0 ] && [ "$digest" = "$BUNDLE" ] || exit 4
if [ "$phase" = "${FAIL_PHASE:-}" ]; then
  echo 'private fixture' >&2; exit 1
fi
if [ "$phase" = "${BAD_REPLY:-}" ]; then
  echo 'private fixture'; exit 0
fi
echo "ok $target"
`
	if err := os.WriteFile(filepath.Join(dir, "ssh"), []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	// Exercise the actual command after the separately tested Nix readiness
	// prelude, replacing only the installed executable and its system path.
	path := filepath.Join(dir, "goose-helper")
	t.Setenv("TEST_REMOTE_SCRIPT", strings.TrimRight(nixosReady+gooseLaunch, "\n"))
	t.Setenv("TEST_BODY", strings.ReplaceAll(gooseLaunch, gooseHelper, `"$TEST_HELPER"`))
	t.Setenv("TEST_HELPER", path)
	if err := os.WriteFile(path, []byte(helper), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TEST_RUNNING", "/nix/store/0123456789abcdef0123456789abcdef-nixos-db")
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("TEST_LOG", filepath.Join(dir, "calls"))
	t.Setenv("FAIL_PHASE", "")
	t.Setenv("BAD_REPLY", "")
	b, err := readGooseBundle(dir, "clickhouse")
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("BUNDLE", b.Digest)
	t.Setenv("OBSERVED", "v1 3.30.0 "+b.Digest+" 0")
	activation, _ := newNixOSApply(t)
	host := activation.Hosts["web"]
	return dir, config.StackConfig{Engine: "goose", Dir: "clickhouse", ApplyEnabled: true,
		Goose: config.GooseConfig{
			Host: "db", Target: host, ActivationStack: "database",
			VerifiedHostSHA256: NixOSOutputsSHA256(map[string]config.Host{"db": host}, map[string]string{"db": os.Getenv("TEST_RUNNING")}),
		}}
}

func gooseCalls(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile(os.Getenv("TEST_LOG"))
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(b))
}

func TestGooseOrderedReceipts(t *testing.T) {
	for _, tc := range []struct {
		name, fail, bad string
		failAt          int
		calls           string
		outcomes        []string
		applied         int
	}{
		{"success", "", "", 0, "observe\nup 0 48\nstatus 48 48\nsample 48 48", []string{"goose_apply unknown", "goose_apply succeeded", "goose_status succeeded", "goose_sample succeeded"}, 2},
		{"no ledger before up", "", "", 1, "observe", []string{"goose_apply unknown"}, 0},
		{"DDL not acknowledged", "up", "", 0, "observe\nup 0 48", []string{"goose_apply unknown"}, 0},
		{"malformed reply", "", "up", 0, "observe\nup 0 48", []string{"goose_apply unknown"}, 0},
		{"receipt lost after DDL", "", "", 2, "observe\nup 0 48", []string{"goose_apply unknown", "goose_apply succeeded"}, 2},
		{"status failed", "status", "", 0, "observe\nup 0 48\nstatus 48 48", []string{"goose_apply unknown", "goose_apply succeeded", "goose_status failed"}, 2},
		{"ledger lost after status", "", "", 3, "observe\nup 0 48\nstatus 48 48", []string{"goose_apply unknown", "goose_apply succeeded", "goose_status succeeded"}, 2},
		{"sample failed", "sample", "", 0, "observe\nup 0 48\nstatus 48 48\nsample 48 48", []string{"goose_apply unknown", "goose_apply succeeded", "goose_status succeeded", "goose_sample failed"}, 2},
		{"ledger lost after sample", "", "", 4, "observe\nup 0 48\nstatus 48 48\nsample 48 48", []string{"goose_apply unknown", "goose_apply succeeded", "goose_status succeeded", "goose_sample succeeded"}, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir, st := gooseFixture(t)
			t.Setenv("FAIL_PHASE", tc.fail)
			t.Setenv("BAD_REPLY", tc.bad)
			g := &GooseAdapter{}
			art, sum, err := g.Plan(t.Context(), st, PlanOptions{WorkDir: dir, Mode: ModePatch})
			if err != nil {
				t.Fatal(err)
			}
			b, _ := json.Marshal([]any{art, sum})
			if sum.Add != 2 || sum.PlanSHA256 != art.SHA256 || strings.Contains(string(b), "private") || strings.Contains(string(b), "root@") {
				t.Fatalf("incorrect summary %s", b)
			}
			var got []string
			res, err := g.Apply(t.Context(), st, art, ApplyOptions{WorkDir: dir, Record: func(host, phase, outcome string) error {
				if host != "db" {
					t.Fatalf("wrong target %q", host)
				}
				got = append(got, phase+" "+outcome)
				if len(got) == tc.failAt {
					return errors.New("ledger lost")
				}
				return nil
			}})
			if (err == nil) != (tc.name == "success") || strings.Contains(fmt.Sprint(err), "private fixture") || !reflect.DeepEqual(got, tc.outcomes) ||
				gooseCalls(t) != tc.calls || res == nil || len(res.AppliedAddrs) != tc.applied ||
				errors.Is(err, ErrOutcomeUnknown) != (tc.fail == "up" || tc.bad == "up") {
				t.Fatalf("result %+v err %v receipts %v calls %q", res, err, got, gooseCalls(t))
			}
		})
	}
}

func TestGooseNoopStillRequiresHealthyReadback(t *testing.T) {
	for _, fail := range []string{"", "status", "sample"} {
		dir, st := gooseFixture(t)
		t.Setenv("OBSERVED", "v1 3.30.0 "+os.Getenv("BUNDLE")+" 48")
		t.Setenv("FAIL_PHASE", fail)
		g := &GooseAdapter{}
		art, sum, err := g.Plan(t.Context(), st, PlanOptions{WorkDir: dir, Mode: ModePatch})
		if err != nil || !sum.IsNoOp() {
			t.Fatalf("noop: %+v %v", sum, err)
		}
		var receipts []string
		res, err := g.Apply(t.Context(), st, art, ApplyOptions{WorkDir: dir, Record: func(_, phase, outcome string) error {
			receipts = append(receipts, phase+" "+outcome)
			return nil
		}})
		if (err == nil) != (fail == "") || len(res.AppliedAddrs) != 0 || strings.Contains(gooseCalls(t), "up ") ||
			!strings.HasPrefix(strings.Join(receipts, ","), "goose_status ") || (fail != "status" && len(receipts) != 2) {
			t.Fatalf("failed %s noop check: %v %v %q", fail, err, receipts, gooseCalls(t))
		}
	}
}

func TestGooseNoUnboundMutation(t *testing.T) {
	for _, kind := range []string{"off", "nil recorder", "wrong target", "edited SQL", "edited sample", "tampered plan", "nil plan", "stale host key", "stale port", "changed CA", "changed probe"} {
		t.Run(kind, func(t *testing.T) {
			dir, st := gooseFixture(t)
			g := &GooseAdapter{}
			art, _, err := g.Plan(t.Context(), st, PlanOptions{WorkDir: dir, Mode: ModePatch})
			if err != nil {
				t.Fatal(err)
			}
			opts := ApplyOptions{WorkDir: dir, Record: func(string, string, string) error { t.Fatal("unexpected record"); return nil }}
			switch kind {
			case "off":
				st.ApplyEnabled = false
			case "nil recorder":
				opts.Record = nil
			case "wrong target":
				st.Goose.Host = "other"
			case "edited SQL":
				err = os.WriteFile(filepath.Join(dir, "clickhouse/migrations/048_extend.sql"), []byte(gooseHeader+"SELECT throwIf(1);\n"), 0600)
			case "edited sample":
				err = os.WriteFile(filepath.Join(dir, "clickhouse/checks/sample.sql"), []byte("SELECT 2;"), 0600)
			case "tampered plan":
				art.Data[0] ^= 1
			case "nil plan":
				art = nil
			case "stale host key":
				st.Goose.Target.HostKey = "ssh-ed25519 BBBB"
			case "stale port":
				st.Goose.Target.Port = 222
			case "changed CA":
				st.Goose.Target.SSHCAFingerprint = "different"
			case "changed probe":
				st.Goose.Target.Probe = []string{"changed"}
			}
			if err != nil {
				t.Fatal(err)
			}
			if _, err := g.Apply(context.Background(), st, art, opts); err == nil || gooseCalls(t) != "observe" {
				t.Fatalf("unguarded apply: %v %s", err, gooseCalls(t))
			}
		})
	}
}

func TestGooseRequiresVerifiedHostForMigrationAndNoop(t *testing.T) {
	for _, version := range []string{"0", "48"} {
		dir, st := gooseFixture(t)
		t.Setenv("OBSERVED", "v1 3.30.0 "+os.Getenv("BUNDLE")+" "+version)
		g := &GooseAdapter{}
		art, _, err := g.Plan(t.Context(), st, PlanOptions{WorkDir: dir, Mode: ModePatch})
		if err != nil {
			t.Fatal(err)
		}
		hosts := map[string]config.Host{"db": st.Goose.Target, "other": st.Goose.Target}
		for _, tc := range []struct{ source, digest string }{
			{"database", ""},
			{"database", NixOSOutputsSHA256(hosts, map[string]string{"db": "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-nixos-other"})},
			{"database", NixOSOutputsSHA256(hosts, map[string]string{"other": os.Getenv("TEST_RUNNING")})},
			{"other", st.Goose.VerifiedHostSHA256},
		} {
			st.Goose.ActivationStack, st.Goose.VerifiedHostSHA256 = tc.source, tc.digest
			_, err := g.Apply(t.Context(), st, art, ApplyOptions{WorkDir: dir, Record: func(string, string, string) error {
				t.Fatal("unexpected execution receipt")
				return nil
			}})
			if err == nil || gooseCalls(t) != "observe" {
				t.Fatalf("unverified generation reached helper for version %s: %v %q", version, err, gooseCalls(t))
			}
		}
	}
}

func TestGoosePlansNoMutationOnAnUnverifiedHost(t *testing.T) {
	for name, change := range map[string]func(*config.GooseConfig){
		"missing":   func(g *config.GooseConfig) { g.VerifiedHostSHA256 = "" },
		"malformed": func(g *config.GooseConfig) { g.VerifiedHostSHA256 = "'; true #" },
		"stale": func(g *config.GooseConfig) {
			g.VerifiedHostSHA256 = NixOSOutputsSHA256(map[string]config.Host{"db": g.Target}, map[string]string{"db": "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-nixos-other"})
		},
		"replaced machine": func(g *config.GooseConfig) { g.Target.Address = "root@replacement" },
		"another port":     func(g *config.GooseConfig) { g.Target.Port = 2222 },
	} {
		t.Run(name, func(t *testing.T) {
			dir, st := gooseFixture(t)
			change(&st.Goose)
			for _, mode := range []Mode{ModePatch, ModeReconcile} {
				_, _, err := (&GooseAdapter{}).Plan(t.Context(), st, PlanOptions{WorkDir: dir, Mode: mode})
				if !errors.Is(err, ErrUnverifiedHost) {
					t.Fatalf("%s: %v", mode, err)
				}
			}
			if _, err := os.Stat(os.Getenv("TEST_LOG")); !os.IsNotExist(err) {
				t.Fatalf("database helper ran: %q", gooseCalls(t))
			}
			// A preview may still show the pending migration.
			if _, _, err := (&GooseAdapter{}).Plan(t.Context(), st, PlanOptions{WorkDir: dir, Mode: ModePlan}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestGooseRejectsAnInterveningHostActivation(t *testing.T) {
	dir, st := gooseFixture(t)
	g := &GooseAdapter{}
	art, _, err := g.Plan(t.Context(), st, PlanOptions{WorkDir: dir, Mode: ModePatch})
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("TEST_RUNNING", "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-nixos-other")
	_, err = g.Apply(t.Context(), st, art, ApplyOptions{WorkDir: dir, Record: func(string, string, string) error { return nil }})
	if err == nil || gooseCalls(t) != "observe" {
		t.Fatalf("changed generation reached migration helper: %v %q", err, gooseCalls(t))
	}
}

func TestGoosePreviewAndVersionBounds(t *testing.T) {
	dir, st := gooseFixture(t)
	g := &GooseAdapter{}
	opts := PlanOptions{WorkDir: dir, Mode: ModePlan}
	for _, obs := range []string{"missing", "v1 3.30.0 " + strings.Repeat("0", 64) + " 0"} {
		t.Setenv("OBSERVED", obs)
		art, sum, err := g.Plan(t.Context(), st, opts)
		if err != nil || sum.IsNoOp() || sum.Unknown != 1 || !sum.PreviewOnly || art.FullRefresh {
			t.Fatalf("bootstrap must require Nix activation: %v %+v", err, sum)
		}
		if _, _, err := g.Plan(t.Context(), st, PlanOptions{WorkDir: dir, Mode: ModePatch}); err == nil {
			t.Fatal("planned mutation without matching NixOS activation")
		}
	}
	for _, obs := range []string{"v1 3.30.0 " + os.Getenv("BUNDLE") + " 49", "v1 3.30.0 " + os.Getenv("BUNDLE") + " 46", "private fixture"} {
		t.Setenv("OBSERVED", obs)
		if _, _, err := g.Plan(t.Context(), st, opts); err == nil || strings.Contains(err.Error(), "private fixture") {
			t.Fatalf("untrusted history reported as %v", err)
		}
	}
	t.Setenv("OBSERVED", "v1 3.30.0 "+os.Getenv("BUNDLE")+" 47")
	_, sum, err := g.Plan(t.Context(), st, opts)
	if err != nil || sum.Add != 1 || sum.Changes[0].Address != "goose.db.48" {
		t.Fatalf("incorrect remaining migration: %v %+v", err, sum)
	}
}

func TestGooseRejectsNoncanonicalBundles(t *testing.T) {
	for _, tc := range []struct{ filename, sql string }{
		{"049_name.sql", "-- +goose Up\nSELECT 1;"},
		{"049_name.sql", gooseHeader + "SELECT 1;\n-- +goose Down\nSELECT 0;"},
		{"049_baseline.sql", gooseHeader + "SELECT 1;"},
		{"050_gap.sql", gooseHeader + "SELECT 1;"},
		{"048_duplicate.sql", gooseHeader + "SELECT 1;"},
		{"malformed.sql", gooseHeader + "SELECT 1;"},
		{"049_link.sql", ""},
	} {
		dir, _ := gooseFixture(t)
		path := filepath.Join(dir, "clickhouse/migrations", tc.filename)
		var err error
		if tc.sql == "" {
			err = os.Symlink("048_extend.sql", path)
		} else {
			err = os.WriteFile(path, []byte(tc.sql), 0600)
		}
		if err != nil {
			t.Fatal(err)
		}
		if _, err := readGooseBundle(dir, "clickhouse"); err == nil {
			t.Fatalf("accepted %s: %s", tc.filename, tc.sql)
		}
	}
}
