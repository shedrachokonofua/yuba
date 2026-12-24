package execution

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/shedrachokonofua/yuba/internal/ledger"
)

func interrupted(t *testing.T, store ledger.Store) *ledger.Intent {
	t.Helper()
	s := openTest(t, store, "lost")
	s.Record.Engine = "goose"
	s.Record.Changes = []ledger.RedactedChange{{Address: "goose.db.48", Actions: []string{"create"}}}
	if err := s.Begin(ledger.Actor{User: "approver"}); err != nil {
		t.Fatal(err)
	}
	if err := s.Checkpoint("db", "goose_apply", "unknown"); err != nil {
		t.Fatal(err)
	}
	// The owner must be gone. A live run is never repaired from under it.
	if _, err := Repair(context.Background(), store, "app", "acme", "head", "", ledger.Actor{}); !errors.Is(err, ledger.ErrLeaseHeld) {
		t.Fatalf("repaired a live run: %v", err)
	}
	if err := s.Guard.Close(); err != nil {
		t.Fatal(err)
	}
	h, _, err := store.GetHead(context.Background(), "app")
	if err != nil || h.Intent == nil {
		t.Fatalf("%+v %v", h, err)
	}
	return h.Intent
}

func TestRepairKeepsReceipts(t *testing.T) {
	ctx := context.Background()
	store := ledger.NewMemoryStore()
	intent := interrupted(t, store)
	if _, err := Repair(ctx, store, "app", "acme", "head", "state", ledger.Actor{User: "operator"}); err != nil {
		t.Fatal(err)
	}
	h, _, _ := store.GetHead(ctx, "app")
	if h.Intent != nil || h.PendingAudit != nil || h.RecoveryDebt == "" || h.LastAppliedSHA != "head" || h.StateFingerprint != "state" || h.LastConvergedSHA != "" {
		t.Fatalf("head %+v", h)
	}
	saved, err := store.GetRunRecord(ctx, "app", "lost")
	if err != nil {
		t.Fatal(err)
	}
	if len(saved.Receipts) != 1 || saved.Receipts[0] != intent.Receipts[0] || saved.Outcome != "unknown" || saved.Status != "FAILED" ||
		saved.Engine != "goose" || saved.Fence != intent.Fence || saved.InvocationID != "trace" || saved.RepairedBy.User != "operator" || saved.Changes[0].Address != "goose.db.48" {
		t.Fatalf("record %+v", saved)
	}
	before, _ := json.Marshal(saved)
	// Later repairs and runs leave the historical record alone.
	if r, err := Repair(ctx, store, "app", "acme", "later", "", ledger.Actor{User: "other"}); r != nil || err != nil {
		t.Fatalf("second repair %+v %v", r, err)
	}
	next := openTest(t, store, "next")
	if err := next.Begin(ledger.Actor{}); err != nil {
		t.Fatal(err)
	}
	if err := next.Finish(nil, nil, false); err != nil {
		t.Fatal(err)
	}
	saved, _ = store.GetRunRecord(ctx, "app", "lost")
	if after, _ := json.Marshal(saved); string(after) != string(before) {
		t.Fatalf("history changed:\n%s\n%s", before, after)
	}
}

func TestInterruptedRepairLosesNothing(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name               string
		head, audit, reply bool
	}{
		{name: "head write failed", head: true},
		{name: "record write failed", audit: true},
		{name: "record reply lost", reply: true},
	} {
		for _, by := range []string{"repair", "next run"} {
			t.Run(tc.name+"/"+by, func(t *testing.T) {
				store := &faultStore{Store: ledger.NewMemoryStore()}
				intent := interrupted(t, store)
				store.failHead, store.failAudit, store.lostResponse = tc.head, tc.audit, tc.reply
				if _, err := Repair(ctx, store, "app", "acme", "head", "", ledger.Actor{}); !errors.Is(err, offline) {
					t.Fatal(err)
				}
				store.failHead, store.failAudit, store.lostResponse = false, false, false
				h, _, _ := store.GetHead(ctx, "app")
				if tc.head {
					if h.Intent == nil || len(h.Intent.Receipts) != 1 {
						t.Fatalf("lost the intent: %+v", h)
					}
				} else if h.PendingAudit == nil || len(h.PendingAudit.Receipts) != 1 {
					t.Fatalf("lost the receipts: %+v", h)
				}
				if by == "repair" || tc.head {
					if _, err := Repair(ctx, store, "app", "acme", "head", "", ledger.Actor{}); err != nil {
						t.Fatal(err)
					}
				} else {
					openTest(t, store, "next")
				}
				saved, err := store.GetRunRecord(ctx, "app", "lost")
				h, _, _ = store.GetHead(ctx, "app")
				if err != nil || len(saved.Receipts) != 1 || saved.Receipts[0] != intent.Receipts[0] || h.PendingAudit != nil || h.Intent != nil {
					t.Fatalf("%+v %+v %v", saved, h, err)
				}
			})
		}
	}
}
