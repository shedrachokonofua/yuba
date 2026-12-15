package runner

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/shedrachokonofua/yuba/internal/engine"
)

type cleanupExecutor struct {
	fakeExecutor
	lost   chan struct{}
	closed bool
	noop   bool
}

func (e *cleanupExecutor) Noop() bool                 { return e.noop }
func (e *cleanupExecutor) LeaseDone() <-chan struct{} { return e.lost }
func (e *cleanupExecutor) Close() error               { e.closed = true; return nil }

func TestTerminalCleanup(t *testing.T) {
	for _, tc := range []struct {
		name string
		want RunState
	}{
		{"expiry", StateExpired}, {"cancel", StateCancelled}, {"lost", StateFailed}, {"noop", StateSucceeded}, {"plan", StateSucceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := &cleanupExecutor{lost: make(chan struct{})}
			s := NewSupervisor("r", "", filepath.Join(t.TempDir(), "log"), e)
			req := &SubmitMsg{RunID: "r", Mode: engine.ModePatch, ApprovalTTL: time.Second}
			switch tc.name {
			case "expiry":
				req.ApprovalTTL = time.Millisecond
			case "cancel":
				s.cancelCh <- "graceful"
			case "lost":
				close(e.lost)
			case "noop":
				e.noop = true
			case "plan":
				req.Mode = engine.ModePlan
			}
			s.runLifecycle(context.Background(), req)
			if !e.closed || s.snapshotStatus().State != tc.want {
				t.Fatalf("closed=%t status=%+v", e.closed, s.snapshotStatus())
			}
		})
	}
}

func TestAgentApprovalRejected(t *testing.T) {
	s := NewSupervisor("r", "", "", &fakeExecutor{})
	s.state = StateAwaiting
	s.artifact = &engine.PlanArtifact{SHA256: "match"}
	msg := ApproveMsg{PlanSHA256: "match"}
	msg.Actor.Kind = "agent"
	if err := s.tryApprove(msg); err == nil || s.state != StateAwaiting {
		t.Fatal("agent approval advanced state")
	}
}
