package ledger

import "time"

// Actor identifies who initiated a run or holds a lease.
type Actor struct {
	User     string `json:"user"`
	Host     string `json:"host"`
	Worktree string `json:"worktree"`
	Kind     string `json:"kind,omitempty"` // "human" | "ci" | "agent"
	KeyID    string `json:"key_id,omitempty"`
}

// Lease is the S3 CAS critical-section lock covering plan -> approve -> apply -> finalize.
type Lease struct {
	Stack     string    `json:"stack"`
	RunID     string    `json:"run_id"`
	Fence     uint64    `json:"fence"`
	Holder    Actor     `json:"holder"`
	Acquired  time.Time `json:"acquired_at"`
	ExpiresAt time.Time `json:"expires_at"`
}

// InputPin records the exact git state of a declared external input repo.
type InputPin struct {
	Path  string `json:"path"`
	SHA   string `json:"sha"`
	Dirty bool   `json:"dirty"`
}

// WIPLease tracks an unmerged/dirty apply so other machines and CI never silently revert it.
type WIPLease struct {
	InputDigest string    `json:"input_digest,omitempty"`
	Holder      Actor     `json:"holder"`
	SnapshotRef string    `json:"snapshot_ref"`
	SnapshotSHA string    `json:"snapshot_sha"`
	TreeID      string    `json:"tree_id"`
	BaseSHA     string    `json:"base_sha"`
	Touched     []string  `json:"touched,omitempty"`
	Since       time.Time `json:"since"`
	ExpiresAt   time.Time `json:"expires_at"`
}

// IsExpired reports whether the WIP lease has exceeded its configured TTL.
func (w *WIPLease) IsExpired(now time.Time) bool {
	if w == nil || w.ExpiresAt.IsZero() {
		return false
	}
	return !now.Before(w.ExpiresAt)
}

// Intent records an in-flight apply before mutation begins (crash safety).
type Intent struct {
	Receipts     []Receipt `json:"receipts,omitempty"`
	InvocationID string    `json:"invocation_id,omitempty"`
	PlanSHA256   string    `json:"plan_sha256,omitempty"`
	BaseSHA      string    `json:"base_sha,omitempty"`
	RunID        string    `json:"run_id"`
	Fence        uint64    `json:"fence"`
	Actor        Actor     `json:"actor"`
	Mode         string    `json:"mode"` // "patch" | "reconcile"
	Planned      []string  `json:"planned_addrs"`
	StartedAt    time.Time `json:"started_at"`
}

// ResourceProvenance records the last known mutation of a single resource address.
type ResourceProvenance struct {
	LastSHA   string    `json:"last_sha"`
	RunID     string    `json:"run_id"`
	Action    string    `json:"action"`
	Actor     Actor     `json:"actor"`
	AppliedAt time.Time `json:"applied_at"`
}

// Head is the compact, CAS-updated pointer for a stack (`head.json`).
type Head struct {
	PostApplyDue            bool                          `json:"post_apply_due,omitempty"`
	PendingAudit            *RunRecord                    `json:"pending_audit,omitempty"`
	AppliedDigest           string                        `json:"applied_digest,omitempty"`
	RepoID                  string                        `json:"repo_id"`
	Stack                   string                        `json:"stack"`
	Engine                  string                        `json:"engine"`
	EngineVersion           string                        `json:"engine_version,omitempty"`
	LastFence               uint64                        `json:"last_fence"`
	LastMainlineSHA         string                        `json:"last_mainline_sha,omitempty"`
	LastConvergedSHA        string                        `json:"last_converged_sha,omitempty"`
	LastAttemptedSHA        string                        `json:"last_attempted_sha,omitempty"`
	FailedPlanSHA256        string                        `json:"failed_plan_sha256,omitempty"`
	LastAppliedSHA          string                        `json:"last_applied_sha,omitempty"`
	LastRunID               string                        `json:"last_run_id,omitempty"`
	LastAppliedBy           *Actor                        `json:"last_applied_by,omitempty"`
	LastAppliedAt           *time.Time                    `json:"last_applied_at,omitempty"`
	StateFingerprint        string                        `json:"state_fingerprint,omitempty"`
	LiveOutputsSHA256       string                        `json:"live_outputs_sha256,omitempty"`
	MainlineOutputsSHA256   string                        `json:"mainline_outputs_sha256,omitempty"`
	ConsumedUpstreamOutputs map[string]string             `json:"consumed_upstream_outputs,omitempty"`
	RecoveryDebt            string                        `json:"recovery_debt,omitempty"`
	Targeted                bool                          `json:"targeted,omitempty"`
	Inputs                  []InputPin                    `json:"inputs,omitempty"`
	WIP                     *WIPLease                     `json:"wip,omitempty"`
	Intent                  *Intent                       `json:"intent,omitempty"`
	Resources               map[string]ResourceProvenance `json:"resources,omitempty"`
}

// ConvergedSHA returns the last successfully converged revision (falling back to LastAppliedSHA
// for ledger heads written before LastConvergedSHA was introduced).
func (h *Head) ConvergedSHA() string {
	if h == nil {
		return ""
	}
	if h.LastConvergedSHA != "" {
		return h.LastConvergedSHA
	}
	return h.LastAppliedSHA
}

// OutputsDivergedFromMainline reports whether the stack's live outputs differ from
// (or have an unknown baseline relative to) its last converged mainline outputs.
func (h *Head) OutputsDivergedFromMainline() bool {
	if h == nil {
		return true
	}
	if h.LiveOutputsSHA256 == "" || h.MainlineOutputsSHA256 == "" {
		return true
	}
	return h.LiveOutputsSHA256 != h.MainlineOutputsSHA256
}

// RedactedChange is a secret-free summary of one planned/applied resource action.
type RedactedChange struct {
	Address string   `json:"address"`
	Type    string   `json:"type,omitempty"`
	Actions []string `json:"actions"` // e.g. ["update"], ["delete","create"]
	// Kinds names the Kubernetes objects a manifest resource holds, before and after.
	Kinds []string `json:"kinds,omitempty"`
	// Attributes names what changes, never the values.
	Attributes []string `json:"attributes,omitempty"`
}

// Receipt records one observation at the mutation boundary. The enclosing
// intent/run binds the ordered sequence to the plan, actor and fencing token.
// Never store command text, arguments, secrets or provider output here.
type Receipt struct {
	Target  string    `json:"target"`
	Phase   string    `json:"phase"`
	Outcome string    `json:"outcome"`
	At      time.Time `json:"at"`
}

// RunRecord is written immutably once per run (`runs/r_<id>.json`, If-None-Match: *).
type RunRecord struct {
	Receipts         []Receipt        `json:"receipts,omitempty"`
	Stacks           []StackOutcome   `json:"stacks,omitempty"`
	InvocationID     string           `json:"invocation_id,omitempty"`
	Outcome          string           `json:"outcome,omitempty"`
	Reason           string           `json:"reason,omitempty"`
	CIJob            string           `json:"ci_job,omitempty"`
	CIPipeline       string           `json:"ci_pipeline,omitempty"`
	RunID            string           `json:"run_id"`
	RepoID           string           `json:"repo_id"`
	Stack            string           `json:"stack"`
	Engine           string           `json:"engine"`
	EngineVersion    string           `json:"engine_version,omitempty"`
	Mode             string           `json:"mode"`   // "plan" | "patch" | "reconcile"
	Runner           string           `json:"runner"` // "local" | runner name
	Actor            Actor            `json:"actor"`
	ApprovedBy       *Actor           `json:"approved_by,omitempty"`
	RepairedBy       *Actor           `json:"repaired_by,omitempty"` // closed by ledger repair, not by its own run
	Fence            uint64           `json:"fence"`
	BaseSHA          string           `json:"base_sha"`
	TreeID           string           `json:"tree_id,omitempty"`
	WIP              bool             `json:"wip,omitempty"`
	Targeted         bool             `json:"targeted,omitempty"`
	PlanSHA256       string           `json:"plan_sha256,omitempty"`
	Changes          []RedactedChange `json:"changes,omitempty"`
	AppliedAddrs     []string         `json:"applied_addrs,omitempty"`
	FailedAddrs      []string         `json:"failed_addrs,omitempty"`
	Bypasses         []string         `json:"bypasses,omitempty"`
	Inputs           []InputPin       `json:"inputs,omitempty"`
	Status           string           `json:"status"` // SUCCEEDED | FAILED | CANCELLED | EXPIRED
	Error            string           `json:"error,omitempty"`
	StartedAt        time.Time        `json:"started_at"`
	FinishedAt       time.Time        `json:"finished_at"`
	StateFingerprint string           `json:"state_fingerprint,omitempty"`
}

const InvocationLog = "_invocations"

type StackOutcome struct {
	Stack      string `json:"stack"`
	Outcome    string `json:"outcome"`
	Reason     string `json:"reason,omitempty"`
	RunID      string `json:"run_id,omitempty"`
	DurationMS int64  `json:"duration_ms,omitempty"`
}
