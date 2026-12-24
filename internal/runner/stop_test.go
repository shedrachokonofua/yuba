package runner

import (
	"context"
	"io"
	"net"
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

type stoppableExecutor struct {
	recoveringExecutor
	stop bool
}

func (e *stoppableExecutor) StopOnCancel() bool         { return e.stop }
func (e *stoppableExecutor) Noop() bool                 { return false }
func (e *stoppableExecutor) LeaseDone() <-chan struct{} { return nil }

func TestCancelStopsOnlyARecoverableApply(t *testing.T) {
	for _, stop := range []bool{true, false} {
		e := &stoppableExecutor{recoveringExecutor{applying: make(chan struct{})}, stop}
		s := NewSupervisor("r", "", filepath.Join(t.TempDir(), "log"), e)
		ctx, end := context.WithCancel(context.Background())
		defer end()
		go s.runLifecycle(ctx, &SubmitMsg{RunID: "r", Mode: engine.ModePatch, ApprovalTTL: time.Minute})
		for until := time.Now().Add(5 * time.Second); s.snapshotStatus().State != StateAwaiting; time.Sleep(time.Millisecond) {
			if time.Now().After(until) {
				t.Fatal("no plan")
			}
		}
		if err := s.tryApprove(ApproveMsg{PlanSHA256: "deadbeef1234"}); err != nil {
			t.Fatal(err)
		}
		<-e.applying
		// Use a real Unix socket because verifyPeerCred rejects net.Pipe on Linux.
		dir, err := os.MkdirTemp("", "y")
		if err != nil {
			t.Fatal(err)
		}
		defer os.RemoveAll(dir)
		ln, err := net.Listen("unix", filepath.Join(dir, "s"))
		if err != nil {
			t.Fatal(err)
		}
		client, err := net.Dial("unix", ln.Addr().String())
		if err != nil {
			ln.Close()
			t.Fatal(err)
		}
		defer client.Close()
		server, err := ln.Accept()
		ln.Close()
		if err != nil {
			t.Fatal(err)
		}
		go s.handleConn(ctx, server)
		if err := WriteFrame(client, FrameCancel, CancelMsg{RunID: "r", Mode: "graceful"}); err != nil {
			t.Fatal(err)
		}
		if typ, _, err := ReadFrame(client); err != nil || typ != FrameStatus {
			t.Fatalf("cancel reply %d %v", typ, err)
		}
		client.Close()
		select {
		case <-s.doneCh:
			if !stop || !e.recovered {
				t.Fatalf("stop=%t recovered=%t", stop, e.recovered)
			}
		case <-time.After(300 * time.Millisecond):
			if stop {
				t.Fatal("cancel ignored")
			}
			end()
			<-s.doneCh
		}
	}
}
