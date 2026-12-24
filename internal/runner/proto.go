package runner

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/shedrachokonofua/yuba/internal/config"
	"github.com/shedrachokonofua/yuba/internal/creds"
	"github.com/shedrachokonofua/yuba/internal/engine"
	"github.com/shedrachokonofua/yuba/internal/execution"
	"github.com/shedrachokonofua/yuba/internal/ledger"
)

const ProtocolVersion = 1

// BuildVersion is the yuba binary version advertised in HelloMsg frames.
// cmd/yuba sets this from its ldflags-injected version at startup.
var BuildVersion = "dev"

type FrameType uint8

const (
	FrameHello   FrameType = 1
	FrameSubmit  FrameType = 2
	FrameAttach  FrameType = 3
	FrameOutput  FrameType = 4
	FrameSummary FrameType = 5
	FrameApprove FrameType = 6
	FrameCancel  FrameType = 7
	FrameStatus  FrameType = 8
	FrameError   FrameType = 9
	FrameList    FrameType = 10
	FrameVerify  FrameType = 11
)

const maxFrameBytes = 128 * 1024 * 1024 // 128 MiB cap

type HelloMsg struct {
	Receipts bool   `json:"receipts,omitempty"`
	Fenced   bool   `json:"fenced,omitempty"`
	Proto    int    `json:"proto"`
	Role     string `json:"role,omitempty"`
	Version  string `json:"version,omitempty"`
}

func versionLabel(v string) string {
	if strings.TrimSpace(v) == "" {
		return "unknown"
	}
	return v
}

func formatProtoMismatch(clientProto int, clientVersion string, runnerProto int, runnerVersion string) string {
	return fmt.Sprintf(
		"protocol version mismatch: client proto=%d (version=%s), runner proto=%d (version=%s); upgrade client or runner so both speak the same protocol",
		clientProto, versionLabel(clientVersion), runnerProto, versionLabel(runnerVersion),
	)
}

type SubmitMsg struct {
	Receipts       bool                 `json:"receipts,omitempty"`
	ClientHook     execution.ClientHook `json:"-"`
	Proof          execution.Proof      `json:"proof"`
	Approver       ledger.Actor         `json:"-"`
	RunID          string               `json:"run_id"`
	RepoID         string               `json:"repo_id"`
	Stack          string               `json:"stack"`
	Mode           engine.Mode          `json:"mode"`
	Fast           bool                 `json:"fast"`
	Targets        []string             `json:"targets,omitempty"`
	BaseSHA        string               `json:"base_sha"`
	TreeID         string               `json:"tree_id,omitempty"`
	WIP            bool                 `json:"wip,omitempty"`
	WIPRef         string               `json:"wip_ref,omitempty"`
	WIPSnapshotSHA string               `json:"wip_snapshot_sha,omitempty"`
	Actor          ledger.Actor         `json:"actor"`
	PlanCreds      *creds.Payload       `json:"plan_creds,omitempty"`
	BundleTar      []byte               `json:"bundle_tar"`
	ApprovalTTL    time.Duration        `json:"approval_ttl"`
	AllowAddrs     []string             `json:"allow_addrs,omitempty"`
	Ledger         *config.LedgerConfig `json:"ledger,omitempty"`
	BackendConfig  map[string]string    `json:"backend_config,omitempty"`
}

type AttachMsg struct {
	RunID  string `json:"run_id"`
	Offset int64  `json:"offset"`
}

type OutputMsg struct {
	RunID  string `json:"run_id"`
	Offset int64  `json:"offset"`
	Data   []byte `json:"data"`
	EOF    bool   `json:"eof,omitempty"`
}

type SummaryMsg struct {
	RunID      string                 `json:"run_id"`
	State      RunState               `json:"state"`
	Summary    *engine.PlanSummary    `json:"summary"`
	Violations []engine.GateViolation `json:"violations,omitempty"`
}

type ApproveMsg struct {
	RunID      string         `json:"run_id"`
	PlanSHA256 string         `json:"plan_sha256"`
	Actor      ledger.Actor   `json:"actor"`
	ApplyCreds *creds.Payload `json:"apply_creds,omitempty"`
}

type CancelMsg struct {
	RunID string `json:"run_id"`
	Mode  string `json:"mode"` // "graceful" | "force" | "kill"
}

// VerifyMsg only acknowledges an existing client hook for the approved plan.
// The bridge derives actor identity from the SSH session.
type VerifyMsg struct {
	RunID      string `json:"run_id"`
	PlanSHA256 string `json:"plan_sha256"`
	Index      int    `json:"index"`
	Passed     bool   `json:"passed"`
	KeyID      string `json:"key_id,omitempty"`
}

type StatusMsg struct {
	HookIndex  int                 `json:"hook_index,omitempty"`
	Reason     string              `json:"reason,omitempty"`
	Partial    bool                `json:"partial,omitempty"`
	RunID      string              `json:"run_id"`
	Stack      string              `json:"stack"`
	State      RunState            `json:"state"`
	Actor      ledger.Actor        `json:"actor"`
	ApprovedBy *ledger.Actor       `json:"approved_by,omitempty"`
	PlanSHA256 string              `json:"plan_sha256,omitempty"`
	Summary    *engine.PlanSummary `json:"summary,omitempty"`
	Error      string              `json:"error,omitempty"`
	LogOffset  int64               `json:"log_offset,omitempty"`
	StartedAt  time.Time           `json:"started_at"`
	UpdatedAt  time.Time           `json:"updated_at"`
}

type ErrorMsg struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type RunState string

const (
	StatePlanning  RunState = "PLANNING"
	StateAwaiting  RunState = "AWAITING"
	StateApplying  RunState = "APPLYING"
	StateVerifying RunState = "VERIFYING"
	StateSucceeded RunState = "SUCCEEDED"
	StateFailed    RunState = "FAILED"
	StateCancelled RunState = "CANCELLED"
	StateExpired   RunState = "EXPIRED"
)

func (s RunState) IsTerminal() bool {
	switch s {
	case StateSucceeded, StateFailed, StateCancelled, StateExpired:
		return true
	default:
		return false
	}
}

// WriteFrame writes: [1 byte type][4 bytes big-endian length][JSON payload].
func WriteFrame(w io.Writer, typ FrameType, payload any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	if len(body) > maxFrameBytes {
		return fmt.Errorf("frame too large: %d bytes", len(body))
	}
	var hdr [5]byte
	hdr[0] = byte(typ)
	binary.BigEndian.PutUint32(hdr[1:], uint32(len(body)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	_, err = w.Write(body)
	return err
}

// ReadFrame reads one length-prefixed frame.
func ReadFrame(r io.Reader) (FrameType, []byte, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, nil, err
	}
	typ := FrameType(hdr[0])
	n := binary.BigEndian.Uint32(hdr[1:])
	if n > maxFrameBytes {
		return 0, nil, fmt.Errorf("incoming frame exceeds limit: %d bytes", n)
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(r, body); err != nil {
		return 0, nil, err
	}
	return typ, body, nil
}
