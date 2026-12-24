package runner

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/shedrachokonofua/yuba/internal/engine"
	"github.com/shedrachokonofua/yuba/internal/execution"
	"github.com/shedrachokonofua/yuba/internal/ledger"
)

func TestVerifyBindsRunPlanIndexAndApprover(t *testing.T) {
	s := NewSupervisor("one", "", "", nil)
	s.submitReq = &SubmitMsg{ApprovalTTL: time.Second}
	s.artifact = &engine.PlanArtifact{SHA256: "approved"}
	s.approvedBy = &ledger.Actor{KeyID: "ssh-user"}
	s.state = StateApplying
	done := make(chan error, 1)
	go func() { done <- s.clientHook(context.Background(), 1) }()
	until := time.Now().Add(time.Second)
	for s.snapshotStatus().State != StateVerifying {
		if time.Now().After(until) {
			t.Fatal("did not await client")
		}
		time.Sleep(time.Millisecond)
	}
	v := VerifyMsg{RunID: "one", PlanSHA256: "approved", Index: 1, Passed: true, KeyID: "ssh-user"}
	for _, tamper := range []func(*VerifyMsg){
		func(x *VerifyMsg) { x.RunID = "older" },
		func(x *VerifyMsg) { x.PlanSHA256 = "other" },
		func(x *VerifyMsg) { x.Index = 0 },
		func(x *VerifyMsg) { x.KeyID = "other" },
	} {
		bad := v
		tamper(&bad)
		if err := s.verify(bad); err == nil {
			t.Fatal("accepted stale or foreign acknowledgement")
		}
	}
	if err := s.verify(v); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := s.verify(v); err == nil {
		t.Fatal("accepted reused acknowledgement")
	}
}

func TestLostClientNeverConfirms(t *testing.T) {
	s := NewSupervisor("run", "", "", nil)
	s.submitReq = &SubmitMsg{ApprovalTTL: time.Millisecond}
	s.artifact = &engine.PlanArtifact{SHA256: "approved"}
	s.approvedBy = &ledger.Actor{}
	s.state = StateApplying
	if err := s.clientHook(context.Background(), 0); !errors.Is(err, execution.ErrUnconfirmed) {
		t.Fatalf("missing ack: %v", err)
	}
	if err := s.verify(VerifyMsg{RunID: "run", PlanSHA256: "approved", Index: 0, Passed: true}); err == nil {
		t.Fatal("accepted late verification")
	}
}
