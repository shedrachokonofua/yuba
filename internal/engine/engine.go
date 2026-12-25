package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/bmatcuk/doublestar/v4"
	"github.com/shedrachokonofua/yuba/internal/config"
	"github.com/shedrachokonofua/yuba/internal/ledger"
)

// ErrPreflightBlocked marks a refusal completed before any mutating command
// reached the target. It leaves no unknown outcome and requires no ledger repair.
var ErrPreflightBlocked = errors.New("blocked by preflight check (target not touched)")

// PausesOnFailure reports whether a failed apply should stop automatic retries
// under --changed until desired config changes or an operator runs it explicitly.
func PausesOnFailure(engineName string) bool {
	return engineName == "vyos"
}

type Mode string

const (
	ModePlan      Mode = "plan"
	ModePatch     Mode = "patch"
	ModeReconcile Mode = "reconcile"
)

// PlanArtifact is an engine-specific handle bound to the exact reviewed preview
// (e.g., a saved OpenTofu plan or exact NixOS closure).
type PlanArtifact struct {
	Data            []byte `json:"-"` // Local engine payload, never serialized to the ledger or sent to clients.
	FullRefresh     bool   // full, refreshed plan with no opaque CLI overrides
	Cleanup         func() `json:"-"`
	Path            string
	SHA256          string
	EngineVersion   string
	Targeted        bool
	TargetAddresses []string
}

// PlanSummary is ALWAYS redacted—zero secret attribute values ever cross this boundary.
type PlanSummary struct {
	Add              int                     `json:"add"`
	Change           int                     `json:"change"`
	Destroy          int                     `json:"destroy"`
	Replace          int                     `json:"replace"`
	Forget           int                     `json:"forget"`
	Unknown          int                     `json:"unknown,omitempty"` // targets whose live state could not be read
	HasStructural    bool                    `json:"has_structural"`
	HasOutputChanges bool                    `json:"has_output_changes,omitempty"`
	StructuralWhy    []string                `json:"structural_reasons,omitempty"`
	Changes          []ledger.RedactedChange `json:"changes,omitempty"`
	PlanSHA256       string                  `json:"plan_sha256,omitempty"`
	PreviewOnly      bool                    `json:"preview_only,omitempty"`
	Hosts            []HostPlan              `json:"hosts,omitempty"` // NixOS only
}

// IsNoOp reports whether the plan makes zero resource, structural, or output changes.
func (s *PlanSummary) IsNoOp() bool {
	if s == nil {
		return true
	}
	return s.Add == 0 && s.Change == 0 && s.Destroy == 0 && s.Replace == 0 && s.Forget == 0 && s.Unknown == 0 && len(s.Changes) == 0 && !s.HasOutputChanges && !s.HasStructural
}

type PlanOptions struct {
	WorkDir   string
	Env       map[string]string
	Fast      bool
	Targets   []string
	Mode      Mode
	MirrorDir string // optional read-only provider filesystem_mirror
	Tracker   *ProcessTracker
	Out       io.Writer
}

type ApplyOptions struct {
	// Record persists a redacted checkpoint before the next irreversible step.
	Record  func(target, phase, outcome string) error
	WorkDir string
	Env     map[string]string
	Tracker *ProcessTracker
	Out     io.Writer
}

type ApplyResult struct {
	AppliedAddrs  []string
	FailedAddrs   []string
	OutputsSHA256 string
	Err           error
}

// OutputsHasher is optionally implemented by adapters that expose stack outputs
// (such as OpenTofu) so yuba can track canonical output fingerprints without storing values.
type OutputsHasher interface {
	HashOutputs(ctx context.Context, st config.StackConfig, workDir string, env map[string]string) (string, error)
}

type GatePolicy struct {
	Mode         Mode
	Remote       bool
	AllowAddrs   map[string]bool
	AllowReplace map[string]bool
	ProtectGlobs []string
}

type GateViolation struct {
	Address string
	Reason  string
}

// Adapter binds a reviewed plan to the corresponding engine operation.
type Adapter interface {
	Name() string
	Version(ctx context.Context, env map[string]string) (string, error)
	Plan(ctx context.Context, st config.StackConfig, opts PlanOptions) (*PlanArtifact, *PlanSummary, error)
	Apply(ctx context.Context, st config.StackConfig, art *PlanArtifact, opts ApplyOptions) (*ApplyResult, error)
}

// New returns the concrete Adapter for a stack engine.
func New(engineName string) (Adapter, error) {
	switch engineName {
	case "tofu":
		return &TofuAdapter{}, nil
	case "nixos":
		return &NixOSAdapter{}, nil
	case "goose":
		return &GooseAdapter{}, nil
	case "vyos":
		return &VyOSAdapter{}, nil
	default:
		return nil, fmt.Errorf("unsupported engine %q", engineName)
	}
}

// EvaluateGate checks a RedactedSummary against Formae-style patch/reconcile & runner protection rules.
func EvaluateGate(sum *PlanSummary, pol GatePolicy) []GateViolation {
	var violations []GateViolation
	for _, ch := range sum.Changes {
		// Protected resource globs are blocked on remote runners.
		if pol.Remote {
			for _, g := range pol.ProtectGlobs {
				if ok, err := doublestar.Match(g, ch.Address); err == nil && ok {
					violations = append(violations, GateViolation{
						Address: ch.Address,
						Reason:  fmt.Sprintf("protected resource (%s) cannot be modified from a remote runner; use --local", g),
					})
				}
			}
		}

		if pol.Mode != ModePatch {
			continue
		}

		actionKind := classifyActions(ch.Actions)
		switch actionKind {
		case "delete", "forget":
			if !pol.AllowAddrs[ch.Address] {
				violations = append(violations, GateViolation{
					Address: ch.Address,
					Reason:  fmt.Sprintf("patch mode blocks %s (re-run with --allow=%s or use `yuba reconcile`)", actionKind, ch.Address),
				})
			}
		case "replace":
			if !pol.AllowAddrs[ch.Address] && !pol.AllowReplace[ch.Type] {
				violations = append(violations, GateViolation{
					Address: ch.Address,
					Reason:  fmt.Sprintf("patch mode blocks replace on %s (re-run with --allow=%s or add %q to gate.allow_replace)", ch.Type, ch.Address, ch.Type),
				})
			}
		}
	}
	return violations
}

func classifyActions(actions []string) string {
	joined := strings.Join(actions, ",")
	switch joined {
	case "create":
		return "create"
	case "update":
		return "update"
	case "delete":
		return "delete"
	case "forget":
		return "forget"
	case "delete,create", "create,delete":
		return "replace"
	case "no-op", "read", "":
		return "no-op"
	default:
		return joined
	}
}

func mergeEnv(extra map[string]string) []string {
	if len(extra) == 0 {
		return nil
	}
	res := make([]string, 0, len(extra))
	for k, v := range extra {
		res = append(res, k+"="+v)
	}
	return res
}
