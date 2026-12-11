package ledger

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestFencedLeaseAndStaleWriterRejection(t *testing.T) {
	ctx := context.Background()
	st := NewMemoryStore()
	a1 := Actor{User: "alice", Host: "mbp-1", Worktree: "main"}
	a2 := Actor{User: "alice", Host: "mbp-2", Worktree: "feat"}

	l1, etag1, err := st.AcquireLease(ctx, "apps", "r_1", a1, 50*time.Millisecond)
	if err != nil || l1.Fence != 1 {
		t.Fatalf("AcquireLease 1: %v fence=%v", err, l1)
	}

	// Second concurrent writer must be blocked while lease is active.
	if _, _, err := st.AcquireLease(ctx, "apps", "r_2", a2, time.Minute); !errors.Is(err, ErrLeaseHeld) {
		t.Fatalf("expected ErrLeaseHeld, got %v", err)
	}

	// Renew succeeds with matching etag.
	if _, err := st.RenewLease(ctx, "apps", l1, etag1, 20*time.Millisecond); err != nil {
		t.Fatalf("RenewLease failed: %v", err)
	}

	// Wait for lease 1 to expire; writer 2 acquires fence 2.
	time.Sleep(35 * time.Millisecond)
	l2, _, err := st.AcquireLease(ctx, "apps", "r_2", a2, time.Minute)
	if err != nil || l2.Fence != 2 {
		t.Fatalf("AcquireLease 2 after expiry: err=%v lease=%+v", err, l2)
	}

	// Writer 2 commits head with fence 2.
	if _, _, err := WriteHeadFenced(ctx, st, "apps", l2.Fence, func(h *Head) error {
		h.LastMainlineSHA = "aaaa1111"
		return nil
	}); err != nil {
		t.Fatalf("WriteHeadFenced(2) failed: %v", err)
	}

	// Waking writer 1 with stale fence 1 MUST be rejected!
	if _, _, err := WriteHeadFenced(ctx, st, "apps", l1.Fence, func(h *Head) error {
		h.LastMainlineSHA = "bbbb2222"
		return nil
	}); !errors.Is(err, ErrStaleFence) {
		t.Fatalf("expected ErrStaleFence for stale writer 1, got %v", err)
	}

	// Immutable run record rejects duplicate run IDs.
	rec := &RunRecord{RunID: "r_2", Stack: "apps", Status: "SUCCEEDED", FinishedAt: time.Now().UTC()}
	if err := st.PutRunRecord(ctx, "apps", rec); err != nil {
		t.Fatalf("PutRunRecord failed: %v", err)
	}
	if err := st.PutRunRecord(ctx, "apps", rec); !errors.Is(err, ErrCASConflict) {
		t.Fatalf("expected ErrCASConflict on duplicate run record, got %v", err)
	}
}
