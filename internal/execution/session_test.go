package execution

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/shedrachokonofua/yuba/internal/engine"
	"github.com/shedrachokonofua/yuba/internal/ledger"
)

type faultStore struct {
	ledger.Store
	failHead, failAudit, lostResponse bool
}

var offline = errors.New("store offline")

func (f *faultStore) PutHeadCAS(c context.Context, k string, h *ledger.Head, tag string) (string, error) {
	if f.failHead {
		return "", offline
	}
	return f.Store.PutHeadCAS(c, k, h, tag)
}
func (f *faultStore) PutRunRecord(c context.Context, k string, r *ledger.RunRecord) error {
	if f.failAudit {
		return offline
	}
	err := f.Store.PutRunRecord(c, k, r)
	if f.lostResponse && err == nil {
		return offline
	}
	return err
}
func openTest(t *testing.T, st ledger.Store, id string) *Session {
	t.Helper()
	ctx := context.Background()
	deps := []string{"dep"}
	p, err := Capture(ctx, st, "app", deps)
	if err != nil {
		t.Fatal(err)
	}
	p.InputDigest = "digest"
	p.InvocationID = "trace"
	l, tag, err := st.AcquireLease(ctx, "app", id, ledger.Actor{}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	g := ledger.Keep(ctx, st, l, tag, time.Minute)
	t.Cleanup(func() { _ = g.Close() })
	s := &Session{Store: st, Proof: p, Guard: g, Dependencies: deps, Record: ledger.RunRecord{Stack: "app", RunID: id, Mode: "patch", Engine: "tofu", BaseSHA: "abc"}}
	if err = s.Open(); err != nil {
		t.Fatal(err)
	}
	return s
}
func TestGuardsBeforeApply(t *testing.T) {
	ctx := context.Background()
	f := &faultStore{Store: ledger.NewMemoryStore()}
	s := openTest(t, f, "a")
	f.failHead = true
	if err := s.Begin(ledger.Actor{}); !errors.Is(err, offline) {
		t.Fatalf("missing intent allowed: %v", err)
	}
	f.failHead = false
	if _, err := f.PutHeadCAS(ctx, "dep", &ledger.Head{LiveOutputsSHA256: "new"}, ""); err != nil {
		t.Fatal(err)
	}
	if err := s.Begin(ledger.Actor{}); !errors.Is(err, ErrChanged) {
		t.Fatal(err)
	}
	if _, _, err := f.GetHead(ctx, "app"); !errors.Is(err, ledger.ErrNotFound) {
		t.Fatal("wrote intent after dependency changed")
	}
}
func TestInterruptedApplyCannotBeReplayed(t *testing.T) {
	f := &faultStore{Store: ledger.NewMemoryStore()}
	s := openTest(t, f, "crash")
	if err := s.Begin(ledger.Actor{}); err != nil {
		t.Fatal(err)
	}
	f.failHead = true
	if err := s.Finish(nil, nil, false); !errors.Is(err, offline) {
		t.Fatal(err)
	}
	if err := s.Guard.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := Capture(context.Background(), f, "app", nil); !errors.Is(err, ErrInterrupted) {
		t.Fatal(err)
	}
}
func TestAuditRecovery(t *testing.T) {
	for _, lost := range []bool{false, true} {
		f := &faultStore{Store: ledger.NewMemoryStore(), failAudit: !lost, lostResponse: lost}
		s := openTest(t, f, "once")
		if err := s.Begin(ledger.Actor{}); err != nil {
			t.Fatal(err)
		}
		if err := s.Finish(nil, nil, false); !errors.Is(err, ErrAudit) {
			t.Fatal(err)
		}
		h, _, _ := f.GetHead(context.Background(), "app")
		if h.Intent != nil || h.PendingAudit == nil || h.LastConvergedSHA != "abc" {
			t.Fatalf("missing receipt %+v", h)
		}
		if err := s.Guard.Close(); err != nil {
			t.Fatal(err)
		}
		f.failAudit = false
		f.lostResponse = false
		_ = openTest(t, f, "next")
		h, _, _ = f.GetHead(context.Background(), "app")
		rr, err := f.ListRuns(context.Background(), "app", 10)
		if err != nil || h.PendingAudit != nil || len(rr) != 1 || rr[0].RunID != "once" || rr[0].InvocationID != "trace" {
			t.Fatalf("audit replay: %+v %v", rr, err)
		}
	}
}
func TestPartialFailureRecordsProvenance(t *testing.T) {
	st := ledger.NewMemoryStore()
	s := openTest(t, st, "partial")
	s.Record.WIP = true
	s.WIP = &ledger.WIPLease{SnapshotSHA: "dirty"}
	if err := s.Begin(ledger.Actor{}); err != nil {
		t.Fatal(err)
	}
	input := errors.New("sensitive error")
	if err := s.Finish(&engine.ApplyResult{AppliedAddrs: []string{"a"}, FailedAddrs: []string{"b"}}, input, false); !errors.Is(err, input) {
		t.Fatal(err)
	}
	h, _, _ := st.GetHead(context.Background(), "app")
	r, err := st.GetRunRecord(context.Background(), "app", "partial")
	if err != nil || r.Error == input.Error() || r.Outcome != "partial" || h.Resources["a"].RunID != "partial" || h.LastConvergedSHA != "" || h.WIP == nil || h.RecoveryDebt == "" {
		t.Fatalf("%+v %+v %v", h, r, err)
	}
}
func TestTargetedDebtRequiresFullCleanProof(t *testing.T) {
	for _, test := range []struct {
		name                          string
		targeted, wip, refresh, clear bool
	}{
		{"targeted", true, false, true, false}, {"wip", false, true, true, false}, {"unverified", false, false, false, false}, {"full", false, false, true, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			st := ledger.NewMemoryStore()
			ctx := context.Background()
			if _, err := st.PutHeadCAS(ctx, "app", &ledger.Head{Targeted: true}, ""); err != nil {
				t.Fatal(err)
			}
			s := openTest(t, st, "verify")
			s.Record.WIP = test.wip
			s.Planned(&engine.PlanArtifact{FullRefresh: test.refresh, Targeted: test.targeted}, &engine.PlanSummary{})
			if err := s.Finish(nil, nil, true); err != nil {
				t.Fatal(err)
			}
			h, _, _ := st.GetHead(ctx, "app")
			if h.Targeted == test.clear {
				t.Fatalf("wrong targeted status: %+v", h)
			}
		})
	}
}

func TestChangedPlanRejectedBeforeIntent(t *testing.T) {
	st := ledger.NewMemoryStore()
	s := openTest(t, st, "badplan")
	path := t.TempDir() + "/plan.bin"
	if err := os.WriteFile(path, []byte("changed"), 0600); err != nil {
		t.Fatal(err)
	}
	s.Planned(&engine.PlanArtifact{Path: path, SHA256: "original"}, &engine.PlanSummary{Change: 1})
	if err := s.Begin(ledger.Actor{}); !errors.Is(err, engine.ErrPlanChanged) {
		t.Fatal(err)
	}
	if _, _, err := st.GetHead(context.Background(), "app"); !errors.Is(err, ledger.ErrNotFound) {
		t.Fatal("intent written")
	}
}
