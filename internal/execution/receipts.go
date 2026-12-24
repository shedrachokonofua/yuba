package execution

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"regexp"
	"time"

	"github.com/shedrachokonofua/yuba/internal/config"
	"github.com/shedrachokonofua/yuba/internal/engine"
	"github.com/shedrachokonofua/yuba/internal/ledger"
)

var (
	ErrUnconfirmed = errors.New("verification acknowledgement missing")
	ErrPostApply   = errors.New("post_apply verification failed")
	ErrReceipt     = errors.New("could not persist execution receipt")
	label          = regexp.MustCompile(`^[a-zA-Z0-9_.:-]{1,128}$`)
)

// Checkpoint appends to the fenced intent before another effect can begin.
// A fresh worker sees exactly the same evidence if this one disappears. A
// lost CAS leaves the intent unresolved. No engine command is retried here.
func (s *Session) Checkpoint(target, phase, outcome string) error {
	if !label.MatchString(target) || !label.MatchString(phase) {
		return fmt.Errorf("%w: invalid target or phase", ErrReceipt)
	}
	switch outcome {
	case "succeeded", "failed", "unknown", "rolled_back":
	default:
		return fmt.Errorf("%w: invalid outcome", ErrReceipt)
	}
	// Recovery outlives a cancelled run. Its evidence must still be written.
	ctx, err := s.Guard.Owned()
	if err != nil {
		return errors.Join(ErrReceipt, err)
	}
	r := &s.Record
	entry := ledger.Receipt{Target: target, Phase: phase, Outcome: outcome, At: time.Now().UTC()}
	_, tag, err := ledger.WriteHeadAt(ctx, s.Store, r.Stack, r.Fence, s.Proof.Heads[r.Stack], func(h *ledger.Head) error {
		i := h.Intent
		if h.PendingAudit != nil || i == nil || i.RunID != r.RunID || i.Fence != r.Fence || i.PlanSHA256 != r.PlanSHA256 {
			return ErrChanged
		}
		i.Receipts = append(i.Receipts, entry)
		return nil
	})
	if err != nil {
		return errors.Join(ErrReceipt, err)
	}
	s.Proof.Heads[r.Stack] = tag
	r.Receipts = append(r.Receipts, entry)
	return nil
}

// A clean OpenTofu refresh needs no mutation. Host and database adapters
// still have to prove service health, even when their planned diff is empty.
func (s *Session) SkipApply() bool {
	return s.Record.Engine == "tofu" && s.plannedNoop && !s.postApplyDue
}

// ClientHook runs a reviewed client-side hook by index. A remote runner
// never supplies executable arguments to the submitting client.
type ClientHook func(context.Context, int) error

func RunHook(ctx context.Context, hook config.Hook, dir string, out io.Writer) error {
	if len(hook.Run) == 0 {
		return ErrPostApply
	}
	cmd := exec.CommandContext(ctx, hook.Run[0], hook.Run[1:]...)
	cmd.Dir, cmd.Stdout, cmd.Stderr = dir, out, out
	return cmd.Run()
}

// Apply keeps the existing lease through the last probe. A successful
// engine call is durable before invoking a hook, never evidence that the
// hook succeeded. Hook errors carry no arguments or command output.
func (s *Session) Apply(adapter engine.Adapter, st config.StackConfig, art *engine.PlanArtifact, opts engine.ApplyOptions, client ClientHook) (*engine.ApplyResult, error) {
	ctx := s.Guard.Context
	if s.postApplyDue && len(st.Hooks.PostApply) == 0 {
		return nil, fmt.Errorf("%w: required hooks missing", ErrPostApply)
	}
	opts.Record = s.Checkpoint
	res := &engine.ApplyResult{}
	if !s.plannedNoop || st.Engine != "tofu" {
		if st.Engine == "goose" {
			// Begin rechecked this pinned output under the lease.
			st.Goose.VerifiedHostSHA256 = s.Proof.Outputs[st.Goose.ActivationStack]
		}
		var err error
		res, err = adapter.Apply(ctx, st, art, opts)
		if err == nil && res != nil {
			err = res.Err
		}
		if errors.Is(err, ErrReceipt) {
			return res, err
		}
		phase := "apply"
		if s.plannedNoop {
			phase = "verify_noop"
		}
		if errors.Is(err, engine.ErrOutcomeUnknown) {
			// Finishing would clear the intent and let the next run repeat it.
			s.Record.Outcome, s.Record.Reason = "unknown", engine.FailureReason(err)
			return res, errors.Join(err, s.Checkpoint(st.Engine, phase, "unknown"))
		}
		outcome := "succeeded"
		if err != nil {
			outcome = "failed"
		}
		if checkpoint := s.Checkpoint(st.Engine, phase, outcome); checkpoint != nil {
			return res, errors.Join(err, checkpoint)
		}
		if err != nil {
			return res, s.Finish(res, err, false)
		}
	}
	if !s.plannedNoop || s.postApplyDue {
		for index, hook := range st.Hooks.PostApply {
			if err := s.Guard.Check(); err != nil {
				return res, err
			}
			var hookErr error
			if hook.On == "client" && s.Record.Runner != "local" {
				if client == nil {
					return res, fmt.Errorf("%w: client unavailable", ErrPostApply)
				}
				hookErr = client(ctx, index)
			} else {
				hookErr = RunHook(ctx, hook, opts.WorkDir, opts.Out)
			}
			outcome := "succeeded"
			if hookErr != nil {
				outcome = "failed"
			}
			if errors.Is(hookErr, ErrUnconfirmed) {
				outcome = "unknown"
			}
			target := fmt.Sprintf("%s.%d", hook.On, index)
			if err := s.Checkpoint(target, "post_apply", outcome); err != nil {
				return res, err
			}
			if hookErr != nil {
				return res, s.Finish(res, fmt.Errorf("%w (%s)", ErrPostApply, target), false)
			}
		}
	}
	return res, s.Finish(res, nil, false)
}
