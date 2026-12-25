package execution

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/shedrachokonofua/yuba/internal/config"
	"github.com/shedrachokonofua/yuba/internal/engine"
	"github.com/shedrachokonofua/yuba/internal/ledger"
)

type effect struct {
	engine.Adapter
	calls int
	apply func(engine.ApplyOptions) error
}

func (e *effect) Apply(_ context.Context, _ config.StackConfig, _ *engine.PlanArtifact, opts engine.ApplyOptions) (*engine.ApplyResult, error) {
	e.calls++
	res := &engine.ApplyResult{AppliedAddrs: []string{"resource.safe"}}
	if e.apply != nil {
		return res, e.apply(opts)
	}
	return res, nil
}

func withHook() config.StackConfig {
	return config.StackConfig{Engine: "tofu", Hooks: config.HooksConfig{PostApply: []config.Hook{
		{On: "client", Run: []string{"sh", "-c", "echo DO_NOT_PERSIST >&2; exit 1"}},
	}}}
}

func TestMutationAndPostApplyStayDistinctAcrossRestart(t *testing.T) {
	for _, runner := range []string{"local", "remote"} {
		t.Run(runner, func(t *testing.T) {
			store := ledger.NewMemoryStore()
			s := openTest(t, store, "first")
			s.Record.Runner = runner
			if err := s.Begin(ledger.Actor{}); err != nil {
				t.Fatal(err)
			}
			adp := &effect{}
			callback := func(ctx context.Context, index int) error {
				h, _, err := store.GetHead(ctx, "app")
				if err != nil || h.Intent == nil || h.Intent.Receipts[0].Outcome != "succeeded" || h.ConvergedSHA() != "" || index != 0 {
					t.Fatalf("before verification: %v, %v", h, err)
				}
				return errors.New("DO_NOT_PERSIST")
			}
			_, err := s.Apply(adp, withHook(), nil, engine.ApplyOptions{Out: io.Discard}, callback)
			if !errors.Is(err, ErrPostApply) || strings.Contains(err.Error(), "DO_NOT_PERSIST") {
				t.Fatal(err)
			}
			h, _, _ := store.GetHead(context.Background(), "app")
			if h.Intent != nil || !h.PostApplyDue || h.RecoveryDebt == "" || h.ConvergedSHA() != "" || h.Resources["resource.safe"].RunID != "first" {
				t.Fatalf("unverified: %+v", h)
			}
			if err := s.Guard.Close(); err != nil {
				t.Fatal(err)
			}
			record, err := store.GetRunRecord(context.Background(), "app", "first")
			if err != nil {
				t.Fatal(err)
			}
			data, _ := json.Marshal(record)
			if strings.Contains(string(data), "DO_NOT_PERSIST") || record.Outcome != "unverified" || record.Reason != "post_apply_hook" || len(record.Receipts) != 2 ||
				record.Receipts[0].Phase != "apply" || record.Receipts[0].Outcome != "succeeded" || record.Receipts[1].Phase != "post_apply" || record.Receipts[1].Outcome != "failed" {
				t.Fatalf("unexpected receipts: %s", data)
			}
			// A new process observes no changes. It cannot clear the failed probe
			// by writing a clean no-op receipt, nor can it repeat the mutation.
			recheck := openTest(t, store, "recheck")
			recheck.Record.Runner = runner
			recheck.Planned(&engine.PlanArtifact{FullRefresh: true}, &engine.PlanSummary{})
			if recheck.SkipApply() || !errors.Is(recheck.Finish(nil, nil, true), ErrPostApply) {
				t.Fatal("no-op erased failed verification")
			}
			if err := recheck.Begin(ledger.Actor{}); err != nil {
				t.Fatal(err)
			}
			st := withHook()
			st.Hooks.PostApply[0].Run = []string{"true"}
			_, err = recheck.Apply(adp, st, nil, engine.ApplyOptions{}, func(context.Context, int) error { return nil })
			if err != nil {
				t.Fatal(err)
			}
			h, _, _ = store.GetHead(context.Background(), "app")
			if adp.calls != 1 || h.RecoveryDebt != "" || h.PostApplyDue || h.ConvergedSHA() != "abc" || len(recheck.Record.Receipts) != 1 || recheck.Record.Receipts[0].Phase != "post_apply" {
				t.Fatalf("attempts=%d head=%+v", adp.calls, h)
			}
		})
	}
}

func TestLostLedgerLeavesLastConfirmedCheckpoint(t *testing.T) {
	store := &faultStore{Store: ledger.NewMemoryStore()}
	s := openTest(t, store, "attempt")
	if err := s.Begin(ledger.Actor{}); err != nil {
		t.Fatal(err)
	}
	adp := &effect{apply: func(o engine.ApplyOptions) error {
		if err := o.Record("nixos.vm", "activate", "unknown"); err != nil {
			return err
		}
		if err := o.Record("nixos.vm", "activate", "succeeded"); err != nil {
			return err
		}
		store.failHead = true
		return o.Record("nixos.vm", "probe", "failed")
	}}
	_, err := s.Apply(adp, config.StackConfig{Engine: "nixos"}, nil, engine.ApplyOptions{}, nil)
	if !errors.Is(err, ErrReceipt) || !errors.Is(err, offline) {
		t.Fatal(err)
	}
	store.failHead = false
	_ = s.Guard.Close()
	h, _, _ := store.GetHead(context.Background(), "app")
	if h.Intent == nil || len(h.Intent.Receipts) != 2 || h.Intent.Receipts[1].Outcome != "succeeded" {
		t.Fatalf("lost intermediate receipt: %+v", h)
	}
	if _, err := Capture(context.Background(), store, "app", nil); !errors.Is(err, ErrInterrupted) {
		t.Fatalf("replay allowed: %v", err)
	}
}

func TestReceiptsRejectUnboundedDiagnosticsAndOldFences(t *testing.T) {
	store := ledger.NewMemoryStore()
	s := openTest(t, store, "attempt")
	if err := s.Begin(ledger.Actor{}); err != nil {
		t.Fatal(err)
	}
	for _, r := range [][3]string{{"host and token", "probe", "failed"}, {"host", "probe\nraw", "unknown"}, {"host", "probe", "raw data"}, {"host", strings.Repeat("a", 129), "succeeded"}} {
		if !errors.Is(s.Checkpoint(r[0], r[1], r[2]), ErrReceipt) {
			t.Fatal("accepted diagnostic as receipt")
		}
	}
	_ = s.Guard.Close()
	if !errors.Is(s.Checkpoint("x", "phase", "succeeded"), ErrReceipt) {
		t.Fatal("late worker checkpointed")
	}
}

func TestNoopHostStillChecksHealth(t *testing.T) {
	s := openTest(t, ledger.NewMemoryStore(), "health")
	s.Record.Engine = "nixos"
	s.Planned(&engine.PlanArtifact{FullRefresh: true}, &engine.PlanSummary{})
	if s.SkipApply() {
		t.Fatal("healthy host assumed without checking")
	}
	if err := s.Begin(ledger.Actor{}); err != nil {
		t.Fatal(err)
	}
	a := &effect{apply: func(opts engine.ApplyOptions) error { return opts.Record("nixos.vm", "probe", "succeeded") }}
	_, err := s.Apply(a, config.StackConfig{Engine: "nixos"}, nil, engine.ApplyOptions{}, nil)
	if err != nil || s.Record.Outcome != "noop" || len(s.Record.Receipts) != 2 || s.Record.Receipts[1].Phase != "verify_noop" {
		t.Fatalf("%+v err=%v", s.Record, err)
	}
}

func TestPreflightBlockedClearsIntentWithoutDebtOrUnknown(t *testing.T) {
	store := ledger.NewMemoryStore()
	if _, err := store.PutHeadCAS(context.Background(), "app", &ledger.Head{
		Stack: "app", Engine: "vyos", LastConvergedSHA: "old", LastAppliedSHA: "old",
		LastMainlineSHA: "old", LiveOutputsSHA256: "livehash",
	}, ""); err != nil {
		t.Fatal(err)
	}
	s := openTest(t, store, "preflight")
	s.Record.Engine = "vyos"
	s.Planned(&engine.PlanArtifact{FullRefresh: true, SHA256: "planhash"}, &engine.PlanSummary{Change: 1})
	if err := s.Begin(ledger.Actor{}); err != nil {
		t.Fatal(err)
	}
	adp := &effect{apply: func(opts engine.ApplyOptions) error {
		if err := opts.Record("vyos.config", "preflight", "failed"); err != nil {
			return err
		}
		return errors.Join(errors.New("vyos preflight: image_missing"), engine.ErrPreflightBlocked)
	}}
	_, err := s.Apply(adp, config.StackConfig{Engine: "vyos"}, nil, engine.ApplyOptions{}, nil)
	if !errors.Is(err, engine.ErrPreflightBlocked) || errors.Is(err, engine.ErrOutcomeUnknown) {
		t.Fatalf("unexpected error: %v", err)
	}
	h, _, err := store.GetHead(context.Background(), "app")
	if err != nil {
		t.Fatal(err)
	}
	if h.Intent != nil || h.RecoveryDebt != "" || h.LastAttemptedSHA != "" || h.FailedPlanSHA256 != "" || h.LiveOutputsSHA256 != "livehash" || h.ConvergedSHA() != "old" {
		t.Fatalf("preflight refusal polluted ledger head: %+v", h)
	}
	rec, err := store.GetRunRecord(context.Background(), "app", "preflight")
	if err != nil {
		t.Fatal(err)
	}
	if rec.Outcome != "deferred" || rec.Reason != "preflight_blocked" {
		t.Fatalf("unexpected run record: outcome=%q reason=%q", rec.Outcome, rec.Reason)
	}
}
