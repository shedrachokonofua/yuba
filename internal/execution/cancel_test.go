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
