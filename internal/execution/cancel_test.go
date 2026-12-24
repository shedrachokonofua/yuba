package execution

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/shedrachokonofua/yuba/internal/config"
	"github.com/shedrachokonofua/yuba/internal/engine"
	"github.com/shedrachokonofua/yuba/internal/ledger"
)

// A host recovers for minutes after the run is cancelled, longer than one
// lease term. The lease must hold and the recovery receipts must be durable.
func TestRecoveryReceiptsSurviveCancellation(t *testing.T) {
	const ttl = 400 * time.Millisecond
	store := ledger.NewMemoryStore()
	proof, err := Capture(context.Background(), store, "app", nil)
	if err != nil {
		t.Fatal(err)
	}
	l, tag, err := store.AcquireLease(context.Background(), "app", "run", ledger.Actor{}, ttl)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := &Session{Store: store, Proof: proof, Guard: ledger.Keep(ctx, store, l, tag, ttl),
		Record: ledger.RunRecord{Stack: "app", RunID: "run", Mode: "patch", Engine: "nixos", BaseSHA: "abc"}}
	if err := s.Open(); err != nil {
		t.Fatal(err)
	}
	if err := s.Begin(ledger.Actor{}); err != nil {
		t.Fatal(err)
	}
	host := &cancelledHost{cancel: cancel, wait: 2 * ttl}
	if _, err := s.Apply(host, config.StackConfig{Engine: "nixos"}, nil, engine.ApplyOptions{}, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled apply: %v", err)
	}
	if host.err != nil {
		t.Fatalf("lost the recovery receipt: %v", host.err)
	}
	if err := s.Begin(ledger.Actor{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled run began another effect: %v", err)
	}
	h, _, err := store.GetHead(context.Background(), "app")
	if err != nil || h.Intent == nil || len(h.Intent.Receipts) != 2 || h.Intent.Receipts[0].Outcome != "rolled_back" || h.LastConvergedSHA != "" {
		t.Fatalf("head %+v err %v", h, err)
	}
	if err := s.Guard.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Checkpoint("nixos.vm", "recover", "succeeded"); !errors.Is(err, ErrReceipt) {
		t.Fatalf("recorded after release: %v", err)
	}
}

type cancelledHost struct {
	engine.Adapter
	cancel context.CancelFunc
	wait   time.Duration
	err    error
}

func (c *cancelledHost) Apply(ctx context.Context, _ config.StackConfig, _ *engine.PlanArtifact, opts engine.ApplyOptions) (*engine.ApplyResult, error) {
	c.cancel()
	<-ctx.Done()
	time.Sleep(c.wait)
	c.err = opts.Record("nixos.vm", "recover", "rolled_back")
	return &engine.ApplyResult{}, ctx.Err()
}

// A lost reply must not become a failure that the next run simply repeats.
func TestUnknownOutcomeKeepsIntentUntilRepair(t *testing.T) {
	for _, name := range []string{"goose", "vyos"} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			store := ledger.NewMemoryStore()
			s := openTest(t, store, "lost")
			s.Record.Engine = name
			if err := s.Begin(ledger.Actor{}); err != nil {
				t.Fatal(err)
			}
			lost := &effect{apply: func(o engine.ApplyOptions) error {
				if err := o.Record("target", "mutate", "unknown"); err != nil {
					return err
				}
				return fmt.Errorf("reply lost: %w", engine.ErrOutcomeUnknown)
			}}
			if _, err := s.Apply(lost, config.StackConfig{Engine: name}, nil, engine.ApplyOptions{}, nil); !errors.Is(err, engine.ErrOutcomeUnknown) || s.Record.Outcome != "unknown" {
				t.Fatalf("%q %v", s.Record.Outcome, err)
			}
			if err := s.Guard.Close(); err != nil {
				t.Fatal(err)
			}
			h, _, _ := store.GetHead(ctx, "app")
			if h.Intent == nil || len(h.Intent.Receipts) != 2 || h.Intent.Receipts[1].Outcome != "unknown" || h.RecoveryDebt != "" {
				t.Fatalf("head %+v", h)
			}
			if _, err := Capture(ctx, store, "app", nil); !errors.Is(err, ErrInterrupted) {
				t.Fatalf("retry allowed: %v", err)
			}
		})
	}
}

func TestMissingHooksOpenNoIntent(t *testing.T) {
	ctx := context.Background()
	store := ledger.NewMemoryStore()
	if _, err := store.PutHeadCAS(ctx, "app", &ledger.Head{PostApplyDue: true, RecoveryDebt: "post_apply failed"}, ""); err != nil {
		t.Fatal(err)
	}
	s := openTest(t, store, "retry")
	st := withHook()
	if err := s.Admit(&st, nil); err != nil {
		t.Fatal(err)
	}
	st.Hooks = config.HooksConfig{}
	if err := s.Admit(&st, nil); !errors.Is(err, ErrPostApply) {
		t.Fatalf("retry without its hooks: %v", err)
	}
	if h, _, _ := store.GetHead(ctx, "app"); h.Intent != nil || !h.PostApplyDue {
		t.Fatalf("head %+v", h)
	}
}

func TestCancelledRunClosesOnlyAfterVerifiedRollback(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    error
		closed bool
	}{
		{"rolled back", fmt.Errorf("nixos.db: %w", errors.Join(context.Canceled, engine.ErrRolledBack)), true},
		{"stopped", context.Canceled, false},
		{"unknown", errors.Join(context.Canceled, engine.ErrOutcomeUnknown), false},
		{"finished", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := ledger.NewMemoryStore()
			proof, err := Capture(context.Background(), store, "app", nil)
			if err != nil {
				t.Fatal(err)
			}
			l, tag, err := store.AcquireLease(context.Background(), "app", "run", ledger.Actor{}, time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			s := &Session{Store: store, Proof: proof, Guard: ledger.Keep(ctx, store, l, tag, time.Minute),
				Record: ledger.RunRecord{Stack: "app", RunID: "run", Mode: "patch", Engine: "nixos", BaseSHA: "abc"}}
			defer s.Guard.Close()
			if err := s.Open(); err != nil {
				t.Fatal(err)
			}
			if err := s.Begin(ledger.Actor{}); err != nil {
				t.Fatal(err)
			}
			host := &effect{apply: func(engine.ApplyOptions) error { cancel(); return tc.err }}
			if _, err := s.Apply(host, config.StackConfig{Engine: "nixos"}, nil, engine.ApplyOptions{}, nil); err == nil {
				t.Fatal("cancelled run succeeded")
			}
			h, _, _ := store.GetHead(context.Background(), "app")
			record, _ := store.GetRunRecord(context.Background(), "app", "run")
			if (h.Intent == nil) != tc.closed || (record != nil) != tc.closed || h.LastConvergedSHA != "" {
				t.Fatalf("head %+v record %+v", h, record)
			}
			if tc.closed && (record.Status != "FAILED" || record.Reason != "cancelled" || h.RecoveryDebt == "" || h.PendingAudit != nil) {
				t.Fatalf("head %+v record %+v", h, record)
			}
		})
	}
}
