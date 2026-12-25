package orchestrator

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/shedrachokonofua/yuba/internal/config"
	"github.com/shedrachokonofua/yuba/internal/engine"
	"github.com/shedrachokonofua/yuba/internal/gitx"
	"github.com/shedrachokonofua/yuba/internal/ledger"
)

func TestInvocationPreservesPartialAndUnvisited(t *testing.T) {
	t.Setenv("YUBA_AUDIT_FILE", "")
	ctx, a := start(context.Background(), "invocation", fields{"sha": "head"})
	_, one := start(ctx, "stack", fields{"stack": "one", "outcome": "applied", "run_id": "r"})
	one.finish(nil)
	_, two := start(ctx, "stack", fields{"stack": "two"})
	two.finish(engine.ErrStateLock)
	o := &Orchestrator{Store: ledger.NewMemoryStore(), Cfg: &config.Config{}}
	err := o.recordInvocation(ctx, a, []string{"one", "two", "three"}, ledger.Actor{}, Options{Out: io.Discard, Mode: engine.ModePatch}, engine.ErrStateLock)
	if !errors.Is(err, engine.ErrStateLock) {
		t.Fatal(err)
	}
	r, err := o.Store.GetRunRecord(ctx, ledger.InvocationLog, a.Trace)
	if err != nil || r.Outcome != "partial" || len(r.Stacks) != 3 || r.Stacks[0].RunID != "r" || r.Stacks[1].Reason != "state_lock" || r.Stacks[2].Outcome != "not_started" {
		t.Fatalf("%+v %v", r, err)
	}
}
func TestWIPDigestBindsStackAndWatchedInputs(t *testing.T) {
	dir := t.TempDir()
	gitCmd(t, dir, "init", "-b", "main")
	if err := os.Mkdir(filepath.Join(dir, "app"), 0755); err != nil {
		t.Fatal(err)
	}
	commit := func(file, value string) string {
		if err := os.MkdirAll(filepath.Join(dir, "app"), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, file), []byte(value), 0644); err != nil {
			t.Fatal(err)
		}
		gitCmd(t, dir, "add", "-A")
		gitCmd(t, dir, "commit", "-m", value)
		return gitCmd(t, dir, "rev-parse", "HEAD")
	}
	ctx := context.Background()
	o := &Orchestrator{Repo: gitx.Open(dir), Cfg: &config.Config{Stacks: map[string]config.StackConfig{"app": {Dir: "app", Engine: "tofu", Watch: []string{"shared/**", "inputs"}}}}}
	base := commit("inputs", "v1")
	gitCmd(t, dir, "checkout", "-b", "work")
	snap := commit("app/main.tf", "applied")
	resolved := func(main, head string) bool {
		ok, _ := o.WIPResolvedOnMainline(ctx, "app", &ledger.Head{WIP: &ledger.WIPLease{BaseSHA: base, InputDigest: o.digest(ctx, "app", snap)}}, main, head)
		return ok
	}
	gitCmd(t, dir, "checkout", "main")
	other := commit("unrelated", "unrelated")
	landed := commit("app/main.tf", "applied")
	if !resolved(landed, landed) {
		t.Fatal("rebased equivalent inputs blocked")
	}
	for _, rev := range []string{other, commit("inputs", "v2"), commit("app/main.tf", "changed")} {
		if resolved(landed, rev) || resolved(rev, landed) {
			t.Fatal("divergent input accepted")
		}
	}
}

func TestRunIDFitsDynamicUser(t *testing.T) {
	id := NewRunID()
	if len("yuba-"+id) > 31 || len(id) != len("r_")+24 || id[:2] != "r_" {
		t.Fatalf("unexpected run ID for yuba-%%i dynamic user: %q", id)
	}
}
