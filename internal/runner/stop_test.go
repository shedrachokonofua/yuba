package runner

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/shedrachokonofua/yuba/internal/creds"
	"github.com/shedrachokonofua/yuba/internal/engine"
)

type recoveringExecutor struct {
	fakeExecutor
	applying  chan struct{}
	recovered bool
}

func (e *recoveringExecutor) RunApply(ctx context.Context, _ *SubmitMsg, _ *engine.PlanArtifact, _ *creds.Payload, _ io.Writer) (*engine.ApplyResult, error) {
	close(e.applying)
	<-ctx.Done()
	time.Sleep(100 * time.Millisecond)
	e.recovered = true
	return nil, ctx.Err()
}

// systemd stops the unit by signalling only the supervisor. It must not exit
// while the engine is still recovering the host and writing receipts.
func TestStopWaitsForRecovery(t *testing.T) {
	dir, err := os.MkdirTemp("", "y")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	e := &recoveringExecutor{applying: make(chan struct{})}
	s := NewSupervisor("r", filepath.Join(dir, "s"), filepath.Join(dir, "log"), e)
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	served := make(chan error, 1)
	go func() { served <- s.Serve(ctx) }()
	conn := dialSupervisor(t, s.SocketPath)
	defer conn.Close()
	if err := WriteFrame(conn, FrameSubmit, SubmitMsg{RunID: "r", Mode: engine.ModePatch, ApprovalTTL: time.Minute}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := ReadFrame(conn); err != nil {
		t.Fatal(err)
	}
	for until := time.Now().Add(5 * time.Second); s.snapshotStatus().State != StateAwaiting; time.Sleep(time.Millisecond) {
		if time.Now().After(until) {
			t.Fatal("no plan")
		}
	}
	if err := s.tryApprove(ApproveMsg{PlanSHA256: "deadbeef1234"}); err != nil {
		t.Fatal(err)
	}
	<-e.applying
	stop()
	select {
	case err := <-served:
		if err != nil || !e.recovered {
			t.Fatalf("exited during recovery: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("did not stop")
	}
}
