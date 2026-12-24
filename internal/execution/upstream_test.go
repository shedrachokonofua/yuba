package execution

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/shedrachokonofua/yuba/internal/config"
	"github.com/shedrachokonofua/yuba/internal/engine"
	"github.com/shedrachokonofua/yuba/internal/ledger"
)

func gooseStacks() map[string]config.StackConfig {
	return map[string]config.StackConfig{
		"dep": {Engine: "nixos", ApplyEnabled: true, Hosts: map[string]config.Host{"db": {}}},
		"app": {Engine: "goose", ApplyEnabled: true, DependsOn: []string{"dep"}, Goose: config.GooseConfig{Host: "db", ActivationStack: "dep"}},
	}
}

func TestGooseRequiresCompletedUpstream(t *testing.T) {
	good := ledger.Head{Engine: "nixos", LiveOutputsSHA256: "verified"}
	for _, tc := range []struct {
		name string
		head func(*ledger.Head)
		conf func(map[string]config.StackConfig)
		want error
	}{
		{name: "verified"},
		{name: "missing", head: func(h *ledger.Head) { h.Stack = "absent" }, want: engine.ErrUnverifiedHost},
		{name: "cleared", head: func(h *ledger.Head) { h.LiveOutputsSHA256 = "" }, want: engine.ErrUnverifiedHost},
		{name: "repaired", head: func(h *ledger.Head) { h.RecoveryDebt = "interrupted run" }, want: engine.ErrUnverifiedHost},
		{name: "hook due", head: func(h *ledger.Head) { h.PostApplyDue = true }, want: engine.ErrUnverifiedHost},
		{name: "audit due", head: func(h *ledger.Head) { h.PendingAudit = &ledger.RunRecord{RunID: "x"} }, want: engine.ErrUnverifiedHost},
		{name: "other engine", head: func(h *ledger.Head) { h.Engine = "tofu" }, want: engine.ErrUnverifiedHost},
		{name: "disabled", conf: func(m map[string]config.StackConfig) { u := m["dep"]; u.ApplyEnabled = false; m["dep"] = u }, want: engine.ErrUnverifiedHost},
		{name: "unknown", conf: func(m map[string]config.StackConfig) { delete(m, "dep") }, want: engine.ErrUnverifiedHost},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := ledger.NewMemoryStore()
			h := good
			if tc.head != nil {
				tc.head(&h)
			}
			if h.Stack != "absent" {
				if _, err := store.PutHeadCAS(context.Background(), "dep", &h, ""); err != nil {
					t.Fatal(err)
				}
			}
			s := openTest(t, store, "guard")
			stacks := gooseStacks()
			if tc.conf != nil {
				tc.conf(stacks)
			}
			st := stacks["app"]
			err := s.RequireUpstream(&st, stacks)
			if !errors.Is(err, tc.want) || (tc.want == nil) != (st.Goose.VerifiedHostSHA256 == "verified") {
				t.Fatalf("err=%v digest=%q", err, st.Goose.VerifiedHostSHA256)
			}
		})
	}
}

func TestGooseUpstreamIsPinned(t *testing.T) {
	ctx := context.Background()
	store := ledger.NewMemoryStore()
	tag, err := store.PutHeadCAS(ctx, "dep", &ledger.Head{Engine: "nixos", LiveOutputsSHA256: "verified"}, "")
	if err != nil {
		t.Fatal(err)
	}
	s := openTest(t, store, "pinned")
	stacks := gooseStacks()
	st := stacks["app"]
	if err := s.RequireUpstream(&st, stacks); err != nil {
		t.Fatal(err)
	}
	// The adapter gets the pinned output, whatever its caller passed.
	st.Goose.VerifiedHostSHA256 = "forged"
	s.Record.Engine = "goose"
	if err := s.Begin(ledger.Actor{}); err != nil {
		t.Fatal(err)
	}
	seen := &gooseEffect{}
	if _, err := s.Apply(seen, st, nil, engine.ApplyOptions{}, nil); err != nil || seen.digest != "verified" {
		t.Fatalf("digest %q err %v", seen.digest, err)
	}
	if err := s.Guard.Close(); err != nil {
		t.Fatal(err)
	}

	next := openTest(t, store, "moved")
	if _, err := store.PutHeadCAS(ctx, "dep", &ledger.Head{Engine: "nixos", LiveOutputsSHA256: "newer"}, tag); err != nil {
		t.Fatal(err)
	}
	if err := next.RequireUpstream(&st, stacks); !errors.Is(err, ErrChanged) {
		t.Fatalf("upstream moved: %v", err)
	}
	if err := next.Begin(ledger.Actor{}); !errors.Is(err, ErrChanged) {
		t.Fatalf("begin after upstream moved: %v", err)
	}
}

type gooseEffect struct {
	engine.Adapter
	digest string
}

func (g *gooseEffect) Apply(_ context.Context, st config.StackConfig, _ *engine.PlanArtifact, _ engine.ApplyOptions) (*engine.ApplyResult, error) {
	g.digest = st.Goose.VerifiedHostSHA256
	return &engine.ApplyResult{OutputsSHA256: "bundle"}, nil
}

// A targeted host run has no digest for the whole set. Keeping the previous
// one would let a dependent trust a generation that run replaced.
func TestTargetedHostRunDropsOldOutput(t *testing.T) {
	ctx := context.Background()
	store := ledger.NewMemoryStore()
	if _, err := store.PutHeadCAS(ctx, "app", &ledger.Head{Engine: "nixos", LiveOutputsSHA256: "old"}, ""); err != nil {
		t.Fatal(err)
	}
	s := openTest(t, store, "targeted")
	s.Record.Engine = "nixos"
	s.Planned(&engine.PlanArtifact{FullRefresh: true, Targeted: true}, &engine.PlanSummary{Change: 1})
	if err := s.Begin(ledger.Actor{}); err != nil {
		t.Fatal(err)
	}
	if err := s.Finish(&engine.ApplyResult{AppliedAddrs: []string{"nixos.db"}}, nil, false); err != nil {
		t.Fatal(err)
	}
	if h, _, err := store.GetHead(ctx, "app"); err != nil || h.LiveOutputsSHA256 != "" {
		t.Fatalf("kept outdated digest: %+v %v", h, err)
	}
}

// A replaced worker can neither checkpoint, finish nor release over its successor.
func TestStaleFenceCannotFinish(t *testing.T) {
	ctx := context.Background()
	store := ledger.NewMemoryStore()
	old := openTest(t, store, "old")
	if err := old.Begin(ledger.Actor{}); err != nil {
		t.Fatal(err)
	}
	if err := store.ReleaseLease(ctx, "app", old.Record.Fence); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.AcquireLease(ctx, "app", "new", ledger.Actor{}, time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := old.Checkpoint("db", "goose_apply", "succeeded"); !errors.Is(err, ErrReceipt) || !errors.Is(err, ledger.ErrLeaseLost) {
		t.Fatalf("checkpoint: %v", err)
	}
	if err := old.Finish(&engine.ApplyResult{OutputsSHA256: "x"}, nil, false); !errors.Is(err, ledger.ErrLeaseLost) {
		t.Fatalf("finish: %v", err)
	}
	if err := old.Guard.Close(); !errors.Is(err, ledger.ErrStaleFence) {
		t.Fatalf("release: %v", err)
	}
	h, _, _ := store.GetHead(ctx, "app")
	if h.Intent == nil || h.Intent.RunID != "old" || len(h.Intent.Receipts) != 0 {
		t.Fatalf("lost unresolved intent: %+v", h)
	}
}
