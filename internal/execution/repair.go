package execution

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/shedrachokonofua/yuba/internal/ledger"
)

// Repair accepts the live state of a stack after an operator inspected it.
// An open intent holds the only evidence of what its run did, so it becomes an
// immutable run record. The same write clears the intent and stores a pending
// copy: a repair that stops halfway loses nothing, and repeating it or the
// next guarded run finishes the record. It returns nil without an intent.
func Repair(ctx context.Context, s ledger.Store, stack, repoID, sha, fingerprint string, by ledger.Actor) (*ledger.RunRecord, error) {
	h, _, err := s.GetHead(ctx, stack)
	if err != nil && !errors.Is(err, ledger.ErrNotFound) {
		return nil, err
	}
	if err == nil && h.PendingAudit != nil {
		if _, err := flush(ctx, s, stack, 0, h.PendingAudit); err != nil {
			return nil, err
		}
	}
	var record *ledger.RunRecord
	_, _, err = ledger.WriteHeadFenced(ctx, s, stack, 0, func(h *ledger.Head) error {
		if h.PendingAudit != nil {
			return ErrChanged
		}
		if i := h.Intent; i != nil {
			record = &ledger.RunRecord{RunID: i.RunID, InvocationID: i.InvocationID, RepoID: repoID, Stack: stack,
				Engine: h.Engine, Mode: i.Mode, Actor: i.Actor, RepairedBy: &by, Fence: i.Fence, BaseSHA: i.BaseSHA, PlanSHA256: i.PlanSHA256,
				Receipts: i.Receipts, Status: "FAILED", Outcome: "unknown", Reason: "interrupted", Error: "interrupted",
				StartedAt: i.StartedAt, FinishedAt: time.Now().UTC()}
			for _, addr := range i.Planned {
				record.Changes = append(record.Changes, ledger.RedactedChange{Address: addr, Actions: []string{"unknown"}})
			}
			h.PendingAudit = record
			h.RecoveryDebt = fmt.Sprintf("interrupted run %s requires verification", i.RunID)
		} else {
			h.FailedPlanSHA256 = ""
		}
		h.AppliedDigest = ""
		h.LastMainlineSHA = sha
		h.LastAppliedSHA = sha
		if fingerprint != "" {
			h.StateFingerprint = fingerprint
		}
		h.Intent = nil
		return nil
	})
	if err != nil {
		return nil, err
	}
	if record != nil {
		_, err = flush(ctx, s, stack, 0, record)
	}
	return record, err
}
