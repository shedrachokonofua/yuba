package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/shedrachokonofua/yuba/internal/creds"
	"github.com/shedrachokonofua/yuba/internal/engine"
	"github.com/shedrachokonofua/yuba/internal/ledger"
)

type fakeExecutor struct {
	sawPlanCred  string
	sawApplyCred string
}

func (f *fakeExecutor) RunPlan(_ context.Context, req *SubmitMsg, out io.Writer) (*engine.PlanArtifact, *engine.PlanSummary, []engine.GateViolation, error) {
	if req.PlanCreds != nil {
		f.sawPlanCred = req.PlanCreds.Env["PHASE_TOKEN"]
	}
	_, _ = io.WriteString(out, "planning...\n")
	return &engine.PlanArtifact{SHA256: "deadbeef1234"}, &engine.PlanSummary{
		Change:     1,
		PlanSHA256: "deadbeef1234",
		Changes:    []ledger.RedactedChange{{Address: "helm_release.api", Actions: []string{"update"}}},
	}, nil, nil
}

func (f *fakeExecutor) RunApply(_ context.Context, _ *SubmitMsg, _ *engine.PlanArtifact, applyCreds *creds.Payload, out io.Writer) (*engine.ApplyResult, error) {
	if applyCreds != nil {
		f.sawApplyCred = applyCreds.Env["PHASE_TOKEN"]
	}
	_, _ = io.WriteString(out, "applying...\ndone!\n")
	return &engine.ApplyResult{AppliedAddrs: []string{"helm_release.api"}}, nil
}

func dialSupervisor(t *testing.T, sock string) net.Conn {
	t.Helper()
	var conn net.Conn
	var err error
	for i := 0; i < 40; i++ {
		conn, err = net.Dial("unix", sock)
		if err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("dial %s: %v", sock, err)
	}
	if err := WriteFrame(conn, FrameHello, HelloMsg{Proto: ProtocolVersion}); err != nil {
		t.Fatal(err)
	}
	if typ, _, err := ReadFrame(conn); err != nil || typ != FrameHello {
		t.Fatalf("hello failed: typ=%d err=%v", typ, err)
	}
	return conn
}

func TestSupervisorPhaseSplitCredsAndByteExactReconnect(t *testing.T) {
	tmp := t.TempDir()
	sock := filepath.Join(tmp, "control.sock")
	logPath := filepath.Join(tmp, "output.log")
	exec := &fakeExecutor{}
	sup := NewSupervisor("r_test1", sock, logPath, exec)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = sup.Serve(ctx) }()

	// 1. Submit with PLAN-only credentials.
	c1 := dialSupervisor(t, sock)
	defer c1.Close()
	if err := WriteFrame(c1, FrameSubmit, SubmitMsg{
		RunID:       "r_test1",
		Stack:       "apps",
		Mode:        engine.ModePatch,
		Actor:       ledger.Actor{User: "alice", Host: "mbp-1"},
		PlanCreds:   &creds.Payload{Env: map[string]string{"PHASE_TOKEN": "plan-ro"}},
		ApprovalTTL: 5 * time.Second,
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := ReadFrame(c1); err != nil {
		t.Fatal(err)
	}

	// Wait until AWAITING.
	var st StatusMsg
	for i := 0; i < 50; i++ {
		_ = WriteFrame(c1, FrameStatus, StatusMsg{RunID: "r_test1"})
		_, body, _ := ReadFrame(c1)
		_ = json.Unmarshal(body, &st)
		if st.State == StateAwaiting {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if st.State != StateAwaiting {
		t.Fatalf("expected AWAITING, got %s", st.State)
	}

	// Verify PLAN creds were scrubbed from supervisor memory!
	sup.mu.Lock()
	if sup.submitReq.PlanCreds != nil {
		t.Fatal("PlanCreds were NOT dropped on entering AWAITING")
	}
	sup.mu.Unlock()

	// 1b. Attach while AWAITING must return Summary + Status (with LogOffset) rather than hanging!
	cAwait := dialSupervisor(t, sock)
	defer cAwait.Close()
	_ = WriteFrame(cAwait, FrameAttach, AttachMsg{RunID: "r_test1", Offset: 0})
	var awaitSt StatusMsg
	var gotSummary bool
	for {
		ft, fb, err := ReadFrame(cAwait)
		if err != nil {
			t.Fatalf("await attach read: %v", err)
		}
		if ft == FrameSummary {
			gotSummary = true
		}
		if ft == FrameStatus {
			_ = json.Unmarshal(fb, &awaitSt)
			break
		}
	}
	if !gotSummary || awaitSt.State != StateAwaiting || awaitSt.LogOffset != 12 {
		t.Fatalf("expected Summary + AWAITING(LogOffset=12), got summary=%v st=%+v", gotSummary, awaitSt)
	}

	// 2. Wrong plan_sha MUST be rejected (TOCTOU guard).
	_ = WriteFrame(c1, FrameApprove, ApproveMsg{
		RunID:      "r_test1",
		PlanSHA256: "wrong-hash",
		Actor:      ledger.Actor{User: "alice"},
	})
	if typ, _, _ := ReadFrame(c1); typ != FrameError {
		t.Fatalf("expected FrameError for wrong plan hash, got %d", typ)
	}

	// 3. Matching approval mints & sends APPLY credentials.
	_ = WriteFrame(c1, FrameApprove, ApproveMsg{
		RunID:      "r_test1",
		PlanSHA256: "deadbeef1234",
		Actor:      ledger.Actor{User: "alice", KeyID: "alice@acme"},
		ApplyCreds: &creds.Payload{Env: map[string]string{"PHASE_TOKEN": "apply-rw"}},
	})
	if typ, _, err := ReadFrame(c1); err != nil || typ != FrameStatus {
		t.Fatalf("approve failed: typ=%d err=%v", typ, err)
	}

	// 4. Duplicate approval MUST be rejected with owner attribution.
	_ = WriteFrame(c1, FrameApprove, ApproveMsg{
		RunID:      "r_test1",
		PlanSHA256: "deadbeef1234",
		Actor:      ledger.Actor{User: "bob"},
	})
	typ, body, _ := ReadFrame(c1)
	if typ != FrameError || !strings.Contains(string(body), "alice@acme") {
		t.Fatalf("expected duplicate approval error citing alice@acme, got typ=%d body=%s", typ, string(body))
	}

	// 5. Simulate second laptop re-attaching byte-exact from awaitSt.LogOffset ("applying...\ndone!\n").
	c2 := dialSupervisor(t, sock)
	defer c2.Close()
	_ = WriteFrame(c2, FrameAttach, AttachMsg{RunID: "r_test1", Offset: awaitSt.LogOffset})
	var got bytes.Buffer
	for {
		ft, fb, err := ReadFrame(c2)
		if err != nil {
			t.Fatalf("attach read: %v", err)
		}
		if ft == FrameOutput {
			var o OutputMsg
			_ = json.Unmarshal(fb, &o)
			got.Write(o.Data)
		}
		if ft == FrameStatus {
			break
		}
	}
	if exec.sawPlanCred != "plan-ro" || exec.sawApplyCred != "apply-rw" {
		t.Fatalf("phase-split creds mismatch: plan=%q apply=%q", exec.sawPlanCred, exec.sawApplyCred)
	}
	if got.String() != "applying...\ndone!\n" {
		t.Fatalf("byte-exact reconnect mismatch: got %q", got.String())
	}
}
