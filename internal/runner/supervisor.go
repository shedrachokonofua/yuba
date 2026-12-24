package runner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/shedrachokonofua/yuba/internal/creds"
	"github.com/shedrachokonofua/yuba/internal/engine"
	"github.com/shedrachokonofua/yuba/internal/execution"
	"github.com/shedrachokonofua/yuba/internal/ledger"
)

// PlanExecutor executes the plan & apply phases inside the supervisor (injectable for tests).
type PlanExecutor interface {
	RunPlan(ctx context.Context, req *SubmitMsg, out io.Writer) (*engine.PlanArtifact, *engine.PlanSummary, []engine.GateViolation, error)
	RunApply(ctx context.Context, req *SubmitMsg, art *engine.PlanArtifact, applyCreds *creds.Payload, out io.Writer) (*engine.ApplyResult, error)
}

// Supervisor owns the single-run state machine inside `yuba-run@<id>.service`.
type Supervisor struct {
	stopApply  context.CancelFunc // set for an engine that recovers its target when cancelled
	RunID      string
	SocketPath string
	LogPath    string
	Executor   PlanExecutor
	Tracker    *engine.ProcessTracker

	mu         sync.Mutex
	state      RunState
	submitReq  *SubmitMsg
	artifact   *engine.PlanArtifact
	summary    *engine.PlanSummary
	violations []engine.GateViolation
	approvedBy *ledger.Actor
	reason     string
	partial    bool
	errMsg     string
	startedAt  time.Time
	updatedAt  time.Time

	hookIndex int
	verified  chan bool
	approveCh chan ApproveMsg
	cancelCh  chan string
	doneCh    chan struct{}
}

func NewSupervisor(runID, socketPath, logPath string, exec PlanExecutor) *Supervisor {
	now := time.Now().UTC()
	return &Supervisor{
		RunID:      runID,
		SocketPath: socketPath,
		LogPath:    logPath,
		Executor:   exec,
		state:      StatePlanning,
		startedAt:  now,
		updatedAt:  now,
		approveCh:  make(chan ApproveMsg, 1),
		cancelCh:   make(chan string, 4),
		doneCh:     make(chan struct{}),
	}
}

// Serve binds control.sock, sends sd_notify READY=1 if NOTIFY_SOCKET is set,
// and serves control frames until the run reaches a terminal state and ctx ends.
func (s *Supervisor) Serve(ctx context.Context) error {
	if err := os.MkdirAll(filepath.Dir(s.SocketPath), 0o750); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(s.LogPath), 0o750); err != nil {
		return err
	}
	_ = os.Remove(s.SocketPath)
	ln, err := net.Listen("unix", s.SocketPath)
	if err != nil {
		return fmt.Errorf("listen %s: %w", s.SocketPath, err)
	}
	defer ln.Close()
	// Leaving earlier would kill an apply that is still recovering its host.
	defer func() {
		s.mu.Lock()
		started := s.submitReq != nil
		s.mu.Unlock()
		if started {
			<-s.doneCh
		}
	}()
	_ = os.Chmod(s.SocketPath, 0o660)

	// Notify systemd that control.sock is listening (Type=notify -> zero startup race).
	sdNotifyReady()

	serveCtx, cancelServe := context.WithCancel(ctx)
	defer cancelServe()

	// Exit cleanly shortly after the run reaches a terminal state so systemd reaps yuba-run@<id>.service.
	go func() {
		select {
		case <-s.doneCh:
			t := time.NewTimer(30 * time.Second)
			defer t.Stop()
			select {
			case <-t.C:
				cancelServe()
			case <-serveCtx.Done():
			}
		case <-serveCtx.Done():
		}
	}()

	go func() {
		<-serveCtx.Done()
		_ = ln.Close()
	}()

	for {
		conn, err := ln.Accept()
		if err != nil {
			if serveCtx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		go s.handleConn(serveCtx, conn)
	}
}

func (s *Supervisor) handleConn(ctx context.Context, conn net.Conn) {
	defer conn.Close()

	// Verify peer identity via Unix socket peer credentials where supported.
	if err := verifyPeerCred(conn); err != nil {
		_ = WriteFrame(conn, FrameError, ErrorMsg{Code: "unauthorized", Message: err.Error()})
		return
	}

	for {
		typ, body, err := ReadFrame(conn)
		if err != nil {
			return
		}
		switch typ {
		case FrameHello:
			var h HelloMsg
			if err := json.Unmarshal(body, &h); err != nil {
				_ = WriteFrame(conn, FrameError, ErrorMsg{Code: "bad_hello", Message: fmt.Sprintf("invalid hello payload: %v", err)})
				return
			}
			if h.Proto != ProtocolVersion {
				_ = WriteFrame(conn, FrameError, ErrorMsg{
					Code:    "proto_mismatch",
					Message: formatProtoMismatch(h.Proto, h.Version, ProtocolVersion, BuildVersion),
				})
				return
			}
			_ = WriteFrame(conn, FrameHello, HelloMsg{Proto: ProtocolVersion, Role: "supervisor", Version: BuildVersion})

		case FrameSubmit:
			var req SubmitMsg
			if err := json.Unmarshal(body, &req); err != nil {
				_ = WriteFrame(conn, FrameError, ErrorMsg{Code: "bad_request", Message: err.Error()})
				continue
			}
			s.mu.Lock()
			if s.submitReq != nil {
				s.mu.Unlock()
				_ = WriteFrame(conn, FrameError, ErrorMsg{Code: "already_submitted", Message: "run already submitted"})
				continue
			}
			s.submitReq = &req
			s.mu.Unlock()
			go s.runLifecycle(ctx, &req)
			_ = WriteFrame(conn, FrameStatus, s.snapshotStatus())

		case FrameApprove:
			var msg ApproveMsg
			if err := json.Unmarshal(body, &msg); err != nil {
				_ = WriteFrame(conn, FrameError, ErrorMsg{Code: "bad_request", Message: err.Error()})
				continue
			}
			if err := s.tryApprove(msg); err != nil {
				_ = WriteFrame(conn, FrameError, ErrorMsg{Code: "approve_rejected", Message: err.Error()})
				continue
			}
			_ = WriteFrame(conn, FrameStatus, s.snapshotStatus())

		case FrameVerify:
			var msg VerifyMsg
			if err := json.Unmarshal(body, &msg); err != nil {
				_ = WriteFrame(conn, FrameError, ErrorMsg{Code: "bad_request", Message: err.Error()})
				continue
			}
			if err := s.verify(msg); err != nil {
				_ = WriteFrame(conn, FrameError, ErrorMsg{Code: "verification_rejected", Message: err.Error()})
				continue
			}
			_ = WriteFrame(conn, FrameStatus, s.snapshotStatus())

		case FrameCancel:
			var msg CancelMsg
			_ = json.Unmarshal(body, &msg)
			// Graceful cancel sends SIGINT directly to the running child (e.g. tofu) so it can persist state.
			if s.Tracker != nil {
				switch msg.Mode {
				case "force":
					_ = s.Tracker.Signal(syscall.SIGINT)
					_ = s.Tracker.Signal(syscall.SIGINT)
				default:
					_ = s.Tracker.Signal(syscall.SIGINT)
				}
			}
			s.mu.Lock()
			if s.state == StateApplying && s.stopApply != nil {
				s.stopApply()
			}
			s.mu.Unlock()
			select {
			case s.cancelCh <- msg.Mode:
			default:
			}
			_ = WriteFrame(conn, FrameStatus, s.snapshotStatus())

		case FrameStatus:
			_ = WriteFrame(conn, FrameStatus, s.snapshotStatus())

		case FrameAttach:
			var msg AttachMsg
			if err := json.Unmarshal(body, &msg); err != nil {
				_ = WriteFrame(conn, FrameError, ErrorMsg{Code: "bad_request", Message: err.Error()})
				continue
			}
			s.streamLog(ctx, conn, msg.Offset)
			return

		default:
			_ = WriteFrame(conn, FrameError, ErrorMsg{
				Code:    "unsupported_frame",
				Message: fmt.Sprintf("unsupported frame type %d (supervisor proto=%d version=%s)", typ, ProtocolVersion, versionLabel(BuildVersion)),
			})
		}
	}
}

func (s *Supervisor) tryApprove(msg ApproveMsg) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if msg.Actor.Kind == "agent" {
		return errors.New("agents cannot approve runs")
	}
	if s.state == StateApplying || s.state == StateSucceeded {
		who := "unknown"
		if s.approvedBy != nil {
			who = s.approvedBy.User
			if s.approvedBy.KeyID != "" {
				who = s.approvedBy.KeyID
			}
		}
		return fmt.Errorf("already approved by %s", who)
	}
	if s.state != StateAwaiting {
		return fmt.Errorf("cannot approve run in state %s", s.state)
	}
	if s.artifact == nil {
		return errors.New("no plan artifact")
	}
	if msg.PlanSHA256 != s.artifact.SHA256 {
		return fmt.Errorf("plan hash mismatch (TOCTOU guard): expected %s", s.artifact.SHA256)
	}
	s.state = StateApplying
	actorCopy := msg.Actor
	s.approvedBy = &actorCopy
	s.updatedAt = time.Now().UTC()

	select {
	case s.approveCh <- msg:
		return nil
	default:
		return errors.New("approval channel busy")
	}
}

func (s *Supervisor) verify(msg VerifyMsg) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != StateVerifying || s.verified == nil || s.artifact == nil || s.approvedBy == nil ||
		msg.RunID != s.RunID || msg.Index != s.hookIndex || msg.PlanSHA256 != s.artifact.SHA256 ||
		msg.KeyID != s.approvedBy.KeyID {
		return errors.New("verification does not match the pending client hook")
	}
	s.verified <- msg.Passed
	s.verified, s.state, s.updatedAt = nil, StateApplying, time.Now().UTC()
	return nil
}

func (s *Supervisor) clientHook(ctx context.Context, index int) error {
	reply := make(chan bool, 1)
	s.mu.Lock()
	s.state, s.hookIndex, s.verified, s.updatedAt = StateVerifying, index, reply, time.Now().UTC()
	s.mu.Unlock()
	ttl := s.submitReq.ApprovalTTL
	if ttl <= 0 {
		ttl = 15 * time.Minute
	}
	timer := time.NewTimer(ttl)
	defer timer.Stop()
	select {
	case ok := <-reply:
		if ok {
			return nil
		}
		return execution.ErrPostApply
	case <-s.cancelCh:
	case <-ctx.Done():
	case <-timer.C:
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// A matching reply may have won the race while we waited for the lock.
	if s.verified == nil {
		if <-reply {
			return nil
		}
		return execution.ErrPostApply
	}
	s.verified, s.state = nil, StateApplying
	return execution.ErrUnconfirmed
}

func (s *Supervisor) runLifecycle(ctx context.Context, req *SubmitMsg) {
	defer close(s.doneCh)
	if closer, ok := s.Executor.(io.Closer); ok {
		defer func() {
			if err := closer.Close(); err != nil {
				s.mu.Lock()
				s.errMsg += fmt.Sprintf(" cleanup: %v", err)
				if s.state == StateSucceeded {
					s.state = StateFailed
				}
				s.mu.Unlock()
			}
		}()
	}

	logFile, err := os.OpenFile(s.LogPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o640)
	if err != nil {
		s.fail(fmt.Errorf("open output log: %w", err))
		return
	}
	defer logFile.Close()

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	// Phase 1: PLAN using read-only PlanCreds.
	art, sum, viols, err := s.Executor.RunPlan(runCtx, req, logFile)
	// Scrub PLAN credentials immediately before entering AWAITING!
	req.PlanCreds = nil

	if err != nil {
		s.fail(err)
		return
	}

	s.mu.Lock()
	s.artifact = art
	s.summary = sum
	s.violations = viols
	var lost <-chan struct{}
	noop := false
	if live, ok := s.Executor.(interface {
		LeaseDone() <-chan struct{}
		Noop() bool
	}); ok {
		lost = live.LeaseDone()
		noop = live.Noop()
	}
	if e, ok := s.Executor.(interface{ StopOnCancel() bool }); ok && e.StopOnCancel() {
		s.stopApply = cancelRun
	}
	if len(viols) > 0 || req.Mode == engine.ModePlan || noop {
		if len(viols) > 0 {
			s.state = StateFailed
			s.reason = "plan_gate"
			s.errMsg = fmt.Sprintf("gate blocked %d change(s)", len(viols))
		} else {
			s.state = StateSucceeded
		}
		s.updatedAt = time.Now().UTC()
		s.mu.Unlock()
		return
	}
	s.state = StateAwaiting
	s.updatedAt = time.Now().UTC()
	s.mu.Unlock()

	ttl := req.ApprovalTTL
	if ttl <= 0 {
		ttl = 15 * time.Minute
	}
	timer := time.NewTimer(ttl)
	defer timer.Stop()

	var approval ApproveMsg
	select {
	case <-lost:
		s.fail(ledger.ErrLeaseLost)
		return
	case approval = <-s.approveCh:

	case <-timer.C:
		s.mu.Lock()
		if s.state == StateApplying {
			// Approval won the mutex immediately before the timeout fired.
			s.mu.Unlock()
			approval = <-s.approveCh
			break
		}
		if s.state == StateAwaiting {
			s.state = StateExpired
			s.reason = "approval_expired"
			s.errMsg = "approval TTL expired"
			s.updatedAt = time.Now().UTC()
		}
		s.mu.Unlock()
		return
	case <-s.cancelCh:
		s.mu.Lock()
		s.state = StateCancelled
		s.errMsg = "cancelled while awaiting approval"
		s.updatedAt = time.Now().UTC()
		s.mu.Unlock()
		return
	case <-ctx.Done():
		s.mu.Lock()
		s.state = StateCancelled
		s.updatedAt = time.Now().UTC()
		s.mu.Unlock()
		return
	}

	req.Approver = approval.Actor
	req.ClientHook = s.clientHook
	// Phase 2: APPLY using freshly minted ApplyCreds received in ApproveMsg.
	res, applyErr := s.Executor.RunApply(runCtx, req, art, approval.ApplyCreds, logFile)
	// Immediately scrub APPLY credentials after child process exits.
	approval.ApplyCreds = nil

	s.mu.Lock()
	if applyErr != nil {
		s.state = StateFailed
		s.reason = execution.Reason(applyErr)
		s.partial = res != nil && len(res.AppliedAddrs) > 0
		s.errMsg = applyErr.Error()
	} else {
		s.state = StateSucceeded
	}
	s.updatedAt = time.Now().UTC()
	s.mu.Unlock()
}

func (s *Supervisor) fail(err error) {
	s.mu.Lock()
	s.state = StateFailed
	s.reason = execution.Reason(err)
	s.errMsg = err.Error()
	s.updatedAt = time.Now().UTC()
	s.mu.Unlock()
}

func (s *Supervisor) snapshotStatus() StatusMsg {
	s.mu.Lock()
	defer s.mu.Unlock()
	msg := StatusMsg{Reason: s.reason, Partial: s.partial, HookIndex: s.hookIndex,
		RunID:      s.RunID,
		State:      s.state,
		ApprovedBy: s.approvedBy,
		Summary:    s.summary,
		Error:      s.errMsg,
		StartedAt:  s.startedAt,
		UpdatedAt:  s.updatedAt,
	}
	if s.submitReq != nil {
		msg.Stack = s.submitReq.Stack
		msg.Actor = s.submitReq.Actor
	}
	if s.artifact != nil {
		msg.PlanSHA256 = s.artifact.SHA256
	}
	return msg
}

func (s *Supervisor) streamLog(ctx context.Context, conn net.Conn, offset int64) {
	pos := offset
	buf := make([]byte, 32*1024)
	sentSummary := false

	for {
		if f, err := os.Open(s.LogPath); err == nil {
			if _, err := f.Seek(pos, io.SeekStart); err == nil {
				for {
					n, rerr := f.Read(buf)
					if n > 0 {
						chunk := append([]byte(nil), buf[:n]...)
						if werr := WriteFrame(conn, FrameOutput, OutputMsg{
							RunID:  s.RunID,
							Offset: pos,
							Data:   chunk,
						}); werr != nil {
							_ = f.Close()
							return
						}
						pos += int64(n)
					}
					if rerr != nil {
						break
					}
				}
			}
			_ = f.Close()
		}

		st := s.snapshotStatus()
		if !sentSummary && (st.State == StateAwaiting || st.State.IsTerminal()) && st.Summary != nil {
			s.mu.Lock()
			viols := s.violations
			s.mu.Unlock()
			_ = WriteFrame(conn, FrameSummary, SummaryMsg{
				RunID:      s.RunID,
				State:      st.State,
				Summary:    st.Summary,
				Violations: viols,
			})
			sentSummary = true
		}

		if st.State == StateAwaiting || st.State == StateVerifying {
			st.LogOffset = pos
			_ = WriteFrame(conn, FrameStatus, st)
			return
		}

		if st.State.IsTerminal() {
			select {
			case <-s.doneCh:
			case <-ctx.Done():
				return
			}
			st = s.snapshotStatus()
			st.LogOffset = pos
			_ = WriteFrame(conn, FrameOutput, OutputMsg{RunID: s.RunID, Offset: pos, EOF: true})
			_ = WriteFrame(conn, FrameStatus, st)
			return
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(40 * time.Millisecond):
		}
	}
}

// sdNotifyReady sends READY=1 to systemd's NOTIFY_SOCKET if running under systemd.
func sdNotifyReady() {
	sock := os.Getenv("NOTIFY_SOCKET")
	if sock == "" {
		return
	}
	conn, err := net.DialUnix("unixgram", nil, &net.UnixAddr{Name: sock, Net: "unixgram"})
	if err != nil {
		return
	}
	defer conn.Close()
	_, _ = conn.Write([]byte("READY=1"))
}
