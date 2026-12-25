// Package execution owns the mutation boundary shared by CLI and SSH runners.
// It does not perform Git operations: clients pin the heads they validated.
package execution

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/shedrachokonofua/yuba/internal/config"
	"github.com/shedrachokonofua/yuba/internal/engine"
	"github.com/shedrachokonofua/yuba/internal/ledger"
)

var (
	ErrInterrupted = errors.New("unresolved apply intent")
	ErrChanged     = errors.New("ledger changed since validation; re-plan")
	ErrAudit       = errors.New("audit persistence incomplete")
)

// Proof binds a client-side Git decision to the exact stack and upstream
// records observed before validation. An absent record is pinned as "".
type Proof struct {
	Heads                           map[string]string
	Outputs                         map[string]string
	WIPResolved                     bool
	InputDigest                     string
	Inputs                          []ledger.InputPin
	Bypasses                        []string
	InvocationID, CIJob, CIPipeline string
}

func Capture(ctx context.Context, s ledger.Store, stack string, deps []string) (Proof, error) {
	p := Proof{Heads: map[string]string{}, Outputs: map[string]string{}}
	for _, name := range append([]string{stack}, deps...) {
		h, etag, err := s.GetHead(ctx, name)
		if errors.Is(err, ledger.ErrNotFound) {
			p.Heads[name] = ""
			continue
		}
		if err != nil {
			return Proof{}, fmt.Errorf("read %s: %w", name, err)
		}
		if h.Intent != nil {
			return Proof{}, fmt.Errorf("%w on %s (run %s): inspect state and run history before explicit ledger repair", ErrInterrupted, name, h.Intent.RunID)
		}
		p.Heads[name] = etag
		if name != stack && h.LiveOutputsSHA256 != "" {
			p.Outputs[name] = h.LiveOutputsSHA256
		}
	}
	return p, nil
}

type Session struct {
	planPath                  string
	verified                  bool
	plannedNoop, postApplyDue bool
	Store                     ledger.Store
	Guard                     *ledger.Guard
	Proof                     Proof
	Dependencies              []string
	Record                    ledger.RunRecord
	WIP                       *ledger.WIPLease
	StateBucket, StateKey     string
}

func (s *Session) check() error {
	if err := s.Guard.Check(); err != nil {
		return err
	}
	p, err := Capture(s.Guard.Context, s.Store, s.Record.Stack, s.Dependencies)
	if err != nil {
		return err
	}
	if !maps.Equal(s.Proof.Heads, p.Heads) || !maps.Equal(s.Proof.Outputs, p.Outputs) {
		return ErrChanged
	}
	return nil
}

// Open runs after lease acquisition. Replay only the immutable audit write
// when a previous process exited between finalizing the head and appending it.
func (s *Session) Open() error {
	if err := s.check(); err != nil {
		return err
	}
	r := &s.Record
	r.Fence = s.Guard.Lease.Fence
	if r.RunID != s.Guard.Lease.RunID || r.Stack != s.Guard.Lease.Stack {
		return ledger.ErrStaleFence
	}
	r.InvocationID, r.CIJob, r.CIPipeline = s.Proof.InvocationID, s.Proof.CIJob, s.Proof.CIPipeline
	r.Inputs, r.Bypasses = s.Proof.Inputs, s.Proof.Bypasses
	if s.WIP != nil {
		s.WIP.InputDigest = s.Proof.InputDigest
		r.TreeID = s.WIP.TreeID
	}
	h, tag, err := s.Store.GetHead(s.Guard.Context, r.Stack)
	if errors.Is(err, ledger.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if tag != s.Proof.Heads[r.Stack] {
		return ErrChanged
	}
	s.postApplyDue = h.PostApplyDue
	if h.PendingAudit != nil {
		return s.flush(s.Guard.Context, h.PendingAudit)
	}
	return nil
}

// Admit refuses a run that could not finish. Both runners call it before
// planning, so a refusal opens no intent and contacts no target.
func (s *Session) Admit(st *config.StackConfig, stacks map[string]config.StackConfig) error {
	if s.postApplyDue && len(st.Hooks.PostApply) == 0 {
		return fmt.Errorf("%w: required hooks missing", ErrPostApply)
	}
	return s.requireUpstream(st, stacks)
}

// requireUpstream admits a migration only behind the pinned, completed NixOS
// run that vouches for its host. Later changes to the
// upstream head fail check, and the adapter compares the running generation.
func (s *Session) requireUpstream(st *config.StackConfig, stacks map[string]config.StackConfig) error {
	if st.Engine != "goose" {
		return nil
	}
	name := st.Goose.ActivationStack
	refuse := func(why string) error {
		return fmt.Errorf("upstream %q %s: %w", name, why, engine.ErrUnverifiedHost)
	}
	up, ok := stacks[name]
	switch {
	case !ok || up.Engine != "nixos" || !slices.Contains(s.Dependencies, name):
		return refuse("is not a NixOS dependency")
	case !up.ApplyEnabled:
		return refuse("is preview-only")
	}
	h, tag, err := s.Store.GetHead(s.Guard.Context, name)
	if errors.Is(err, ledger.ErrNotFound) {
		return refuse("was never applied")
	}
	if err != nil {
		return fmt.Errorf("read %s: %w", name, err)
	}
	// Ledger repair and an incomplete run may retain an older output digest.
	switch {
	case tag != s.Proof.Heads[name]:
		return ErrChanged
	case h.Engine != "nixos":
		return refuse("has no NixOS record")
	case h.Intent != nil:
		return fmt.Errorf("%w on upstream %s", ErrInterrupted, name)
	case h.RecoveryDebt != "" || h.PostApplyDue:
		return refuse("requires recovery")
	case h.PendingAudit != nil:
		return refuse("has an incomplete audit")
	case h.LiveOutputsSHA256 == "":
		return refuse("has no verified output")
	}
	st.Goose.VerifiedHostSHA256 = s.Proof.Outputs[name]
	return nil
}

func (s *Session) flush(ctx context.Context, r *ledger.RunRecord) error {
	tag, err := flush(ctx, s.Store, s.Record.Stack, s.Guard.Lease.Fence, r)
	if err == nil {
		s.Proof.Heads[r.Stack] = tag
	}
	return err
}

func flush(ctx context.Context, store ledger.Store, stack string, fence uint64, r *ledger.RunRecord) (string, error) {
	if r.Stack != stack {
		return "", ErrAudit
	}
	err := store.PutRunRecord(ctx, r.Stack, r)
	if errors.Is(err, ledger.ErrCASConflict) {
		old, getErr := store.GetRunRecord(ctx, r.Stack, r.RunID)
		if getErr == nil {
			a, _ := json.Marshal(old)
			b, _ := json.Marshal(r)
			if bytes.Equal(a, b) {
				err = nil
			}
		}
	}
	if err != nil {
		return "", fmt.Errorf("%w for %s: %w", ErrAudit, r.RunID, err)
	}
	_, tag, err := ledger.WriteHeadFenced(ctx, store, r.Stack, fence, func(h *ledger.Head) error {
		if h.PendingAudit == nil || h.PendingAudit.RunID != r.RunID {
			return ErrChanged
		}
		h.PendingAudit = nil
		return nil
	})
	if err != nil {
		return "", fmt.Errorf("%w for %s: %w", ErrAudit, r.RunID, err)
	}
	return tag, nil
}

func (s *Session) Planned(art *engine.PlanArtifact, summary *engine.PlanSummary) {
	r := &s.Record
	r.EngineVersion, r.Targeted, r.PlanSHA256 = art.EngineVersion, art.Targeted, art.SHA256
	s.planPath = art.Path
	r.Changes = summary.Changes
	s.plannedNoop = summary.IsNoOp()
	s.verified = art.FullRefresh && !art.Targeted && !summary.PreviewOnly && summary.IsNoOp()
}

// Begin must succeed before invoking the engine. No earlier intent is
// overwritten, including one left behind by an expired worker.
func (s *Session) Begin(approver ledger.Actor) error {
	if err := s.check(); err != nil {
		return err
	}
	r := &s.Record
	if r.Engine == "tofu" && s.planPath != "" {
		if err := engine.VerifySavedPlan(s.planPath, r.PlanSHA256); err != nil {
			return err
		}
	}
	r.ApprovedBy = &approver
	intent := &ledger.Intent{InvocationID: r.InvocationID, PlanSHA256: r.PlanSHA256, BaseSHA: r.BaseSHA, RunID: r.RunID, Fence: r.Fence, Actor: r.Actor, Mode: r.Mode, StartedAt: time.Now().UTC()}
	for _, c := range r.Changes {
		intent.Planned = append(intent.Planned, c.Address)
	}
	_, tag, err := ledger.WriteHeadAt(s.Guard.Context, s.Store, r.Stack, r.Fence, s.Proof.Heads[r.Stack], func(h *ledger.Head) error {
		if h.Intent != nil || h.PendingAudit != nil {
			return ErrInterrupted
		}
		h.Engine = r.Engine
		h.Intent = intent
		return nil
	})
	if err != nil {
		return fmt.Errorf("write pre-apply intent: %w", err)
	}
	s.Proof.Heads[r.Stack] = tag
	return s.Guard.Check()
}

// Finish persists the outcome and a replayable receipt in the same CAS.
// A failed CAS leaves the original intent intact. Never retry the engine here.
//
// A cancelled run closes itself only after a verified rollback, where nothing
// is left to inspect. Success is not enough: its hooks never ran, and a
// cancelled run may not advance the converged revision.
func (s *Session) Finish(res *engine.ApplyResult, applyErr error, noop bool) error {
	if noop && s.postApplyDue {
		return ErrPostApply
	}
	if noop {
		if err := s.check(); err != nil {
			return err
		}
	}
	ctx := s.Guard.Context
	if errors.Is(applyErr, engine.ErrRolledBack) {
		var err error
		if ctx, err = s.Guard.Owned(); err != nil {
			return errors.Join(applyErr, err)
		}
	} else if err := s.Guard.Check(); err != nil {
		return errors.Join(applyErr, err)
	}
	r := &s.Record
	r.FinishedAt = time.Now().UTC()
	r.Status, r.Outcome = "SUCCEEDED", "applied"
	if noop || s.plannedNoop {
		r.Outcome = "noop"
	}
	if res != nil {
		r.AppliedAddrs = res.AppliedAddrs
		r.FailedAddrs = res.FailedAddrs
	}
	if applyErr != nil {
		r.Status, r.Outcome, r.Reason = "FAILED", "failed", engine.FailureReason(applyErr)
		if errors.Is(applyErr, engine.ErrPreflightBlocked) {
			r.Outcome = "deferred"
		} else if len(r.AppliedAddrs) > 0 {
			r.Outcome = "partial"
		}
		if errors.Is(applyErr, ErrPostApply) {
			r.Outcome, r.Reason = "unverified", "post_apply_hook"
		}
		r.Error = r.Reason // never persist provider output
	}
	if s.StateKey != "" {
		fp, err := s.Store.HeadObjectFingerprint(ctx, s.StateBucket, s.StateKey)
		if err == nil {
			r.StateFingerprint = fp
		}
	}
	_, _, err := ledger.WriteHeadAt(ctx, s.Store, r.Stack, r.Fence, s.Proof.Heads[r.Stack], func(h *ledger.Head) error {
		if h.PendingAudit != nil {
			return ErrAudit
		}
		if noop && h.Intent != nil {
			return ErrInterrupted
		}
		if !noop && (h.Intent == nil || h.Intent.RunID != r.RunID || h.Intent.Fence != r.Fence) {
			return ErrChanged
		}
		h.Intent = nil
		h.PendingAudit = r
		h.Engine = r.Engine
		if r.EngineVersion != "" {
			h.EngineVersion = r.EngineVersion
		}
		h.LastRunID = r.RunID
		if errors.Is(applyErr, engine.ErrPreflightBlocked) {
			// Preflight refused before touching the target: clear the intent
			// without recording recovery debt, wiping live outputs, or
			// advancing LastAttemptedSHA/FailedPlanSHA256.
			return nil
		}
		h.LastAttemptedSHA = r.BaseSHA
		if r.StateFingerprint != "" {
			h.StateFingerprint = r.StateFingerprint
		}
		if r.Targeted {
			h.Targeted = true
		}
		if s.WIP != nil && !noop {
			s.WIP.Touched = r.AppliedAddrs
			h.WIP = s.WIP
		}
		for _, addr := range r.AppliedAddrs {
			h.Resources[addr] = ledger.ResourceProvenance{LastSHA: r.BaseSHA, RunID: r.RunID, Action: r.Mode, Actor: r.Actor, AppliedAt: r.FinishedAt}
		}
		if errors.Is(applyErr, ErrPostApply) {
			h.PostApplyDue = true
			h.RecoveryDebt = fmt.Sprintf("post_apply failed at %.8s (run %s)", r.BaseSHA, r.RunID)
			h.LiveOutputsSHA256 = ""
			return nil
		}
		if applyErr != nil {
			h.RecoveryDebt = fmt.Sprintf("apply failed at %.8s (run %s)", r.BaseSHA, r.RunID)
			h.LiveOutputsSHA256 = ""
			if engine.PausesOnFailure(r.Engine) && r.PlanSHA256 != "" {
				h.FailedPlanSHA256 = r.PlanSHA256
			}
			return nil
		}
		h.PostApplyDue = false
		h.FailedPlanSHA256 = ""
		// A targeted run returns no host digest. Never keep the one it outdated.
		h.LiveOutputsSHA256 = ""
		h.Inputs = r.Inputs
		if res != nil && res.OutputsSHA256 != "" {
			h.LiveOutputsSHA256 = res.OutputsSHA256
		}
		if r.Targeted || noop && r.WIP {
			return nil
		}
		h.RecoveryDebt = ""
		h.ConsumedUpstreamOutputs = s.Proof.Outputs
		h.LastAppliedBy, h.LastAppliedAt = &r.Actor, &r.FinishedAt
		h.LastConvergedSHA, h.LastAppliedSHA = r.BaseSHA, r.BaseSHA
		h.AppliedDigest = s.Proof.InputDigest
		if !r.WIP {
			h.LastMainlineSHA = r.BaseSHA
			h.MainlineOutputsSHA256 = ""
			if res != nil && res.OutputsSHA256 != "" {
				h.MainlineOutputsSHA256 = res.OutputsSHA256
			}
			if h.WIP != nil && (s.Proof.WIPResolved || h.WIP.Holder.Host == r.Actor.Host && h.WIP.Holder.Worktree == r.Actor.Worktree || r.Mode == "reconcile") {
				h.WIP = nil
			}
			if r.Mode == "reconcile" || noop && s.verified && r.Engine == "tofu" && s.Proof.InputDigest != "" {
				h.Targeted = false
			}
		}
		return nil
	})
	if err != nil {
		return errors.Join(applyErr, fmt.Errorf("finalize ledger head: %w", err))
	}
	return errors.Join(applyErr, s.flush(ctx, r))
}

// Reason maps failures to a bounded label set, never provider diagnostics.
func Reason(err error) string {
	switch {
	case errors.Is(err, ledger.ErrLeaseLost), errors.Is(err, ledger.ErrStaleFence):
		return "lease_lost"
	case errors.Is(err, ledger.ErrLeaseHeld):
		return "lease_held"
	case errors.Is(err, ErrPostApply):
		return "post_apply_hook"
	case errors.Is(err, ErrReceipt):
		return "receipt_incomplete"
	case errors.Is(err, ErrAudit):
		return "audit_incomplete"
	case errors.Is(err, ledger.ErrCASConflict):
		return "cas_conflict"
	case errors.Is(err, ErrChanged):
		return "ledger_changed"
	case errors.Is(err, ErrInterrupted):
		return "unresolved_intent"
	default:
		return engine.FailureReason(err)
	}
}
