package engine

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/shedrachokonofua/yuba/internal/config"
)

type fakeVyOS struct {
	compare vyosCompare
	steps   []string
	fail    string
}

func (f *fakeVyOS) Compare(vyosConfig) (vyosCompare, error) {
	return f.compare, f.Step("compare")
}

func (f *fakeVyOS) Step(s string) error {
	f.steps = append(f.steps, s)
	if s == f.fail {
		return errors.New("injected " + s)
	}
	return nil
}
func (f *fakeVyOS) FreshSSH(context.Context) error { return f.Step("fresh") }
func (f *fakeVyOS) Close()                         { f.steps = append(f.steps, "close") }

func vyosFixture(t *testing.T, noOp bool) (*VyOSAdapter, config.StackConfig, *fakeVyOS) {
	t.Helper()
	f := &fakeVyOS{compare: vyosCompare{
		Active: strings.Repeat("a", 64), Candidate: strings.Repeat("b", 64),
		Diff: []string{"delete service ssh port", "set service ssh port"},
	}}
	if noOp {
		f.compare.Candidate = f.compare.Active
		f.compare.Diff = nil
	}
	st := config.StackConfig{Engine: "vyos", ApplyEnabled: true,
		VyOS: &config.VyOS{
			Address: "user@192.0.2.1", UserCA: "ca.pub",
			Render: []string{"printf", "%s", `{"commands":["set system login user a authentication encrypted-password secret-test-only"]}`},
			Probe:  []string{"true"},
		}}
	ad := &VyOSAdapter{connect: func(context.Context, *config.VyOS, string, map[string]string) (vyosTxn, error) { return f, nil }}
	return ad, st, f
}

func TestVyOSPlanBindsPreviewAndDiscards(t *testing.T) {
	v, st, f := vyosFixture(t, false)
	st.ApplyEnabled = false
	art, summary, err := v.Plan(t.Context(), st, PlanOptions{})
	if err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal([]any{art, summary})
	if strings.Contains(string(b), "secret-test-only") || strings.Contains(string(art.Data), "secret-test-only") ||
		!strings.Contains(string(b), "set service ssh port") || !summary.PreviewOnly ||
		!reflect.DeepEqual(f.steps, []string{"compare", "discard", "close"}) {
		t.Fatal("incomplete or unredacted preview")
	}
	if _, err := v.Apply(t.Context(), st, art, ApplyOptions{Record: func(string, string, string) error { return nil }}); err == nil {
		t.Fatal("preview stack mutated")
	}
	for _, opt := range []PlanOptions{{Fast: true}, {Targets: []string{"x"}}} {
		if _, _, err := v.Plan(t.Context(), st, opt); err == nil {
			t.Fatal("unsafe partial plan")
		}
	}
}

func TestVyOSRejectsMovedReview(t *testing.T) {
	for _, cause := range []string{"receipt", "artifact", "active", "candidate", "render", "target", "probe", "trust", "read-error"} {
		t.Run(cause, func(t *testing.T) {
			v, st, f := vyosFixture(t, false)
			art, _, err := v.Plan(t.Context(), st, PlanOptions{})
			if err != nil {
				t.Fatal(err)
			}
			opts := ApplyOptions{Record: func(string, string, string) error { return nil }}
			switch cause {
			case "receipt":
				opts.Record = nil
			case "artifact":
				art.Data[0] ^= 1
			case "active":
				f.compare.Active = strings.Repeat("c", 64)
			case "candidate":
				f.compare.Candidate = strings.Repeat("c", 64)
			case "render":
				st.VyOS.Render[2] = `{"commands":["set system host-name changed"]}`
			case "target":
				st.VyOS.Address = "other@192.0.2.1"
			case "probe":
				st.VyOS.Probe[0] = "false"
			case "trust":
				f.compare.Trust = "changed"
			case "read-error":
				f.fail = "compare"
			}
			if _, err := v.Apply(t.Context(), st, art, opts); err == nil ||
				strings.Contains(strings.Join(f.steps, " "), "commit") {
				t.Fatalf("accepted changed preview: %v", f.steps)
			}
		})
	}
}

func TestVyOSCommitRequiresFreshSSHAndProbeReceipts(t *testing.T) {
	for _, tc := range []struct {
		fail string
		noOp bool
		want string
	}{
		{"", false, "compare preflight commit trust fresh confirm save readback close"},
		{"", true, "compare trust fresh readback close"},
		{"preflight", false, "compare preflight close"},
		{"trust", false, "compare preflight commit trust close"},
		{"fresh", false, "compare preflight commit trust fresh close"},
		{"probe", false, "compare preflight commit trust fresh close"},
		{"probe", true, "compare trust fresh close"},
		{"receipt", false, "compare preflight close"},
		{"ledger", false, "compare preflight commit close"},
		{"after-probe", false, "compare preflight commit trust fresh close"},
		{"commit", false, "compare preflight commit close"},
		{"confirm", false, "compare preflight commit trust fresh confirm close"},
		{"save", false, "compare preflight commit trust fresh confirm save close"},
		{"readback", false, "compare preflight commit trust fresh confirm save readback close"},
	} {
		t.Run(tc.fail, func(t *testing.T) {
			v, st, f := vyosFixture(t, tc.noOp)
			marker := filepath.Join(t.TempDir(), "probe")
			st.VyOS.Probe = []string{"touch", marker}
			if tc.fail == "probe" {
				st.VyOS.Probe = []string{"false"}
			}
			art, _, err := v.Plan(t.Context(), st, PlanOptions{})
			if err != nil {
				t.Fatal(err)
			}
			f.steps, f.fail = nil, tc.fail
			var events []string
			result, err := v.Apply(t.Context(), st, art, ApplyOptions{Record: func(target, phase, outcome string) error {
				if target != vyosTarget {
					t.Fatalf("bad target: %s", target)
				}
				event := phase + "=" + outcome
				events = append(events, event)
				if (tc.fail == "receipt" && event == "commit_confirm=unknown") ||
					(tc.fail == "ledger" && event == "commit_confirm=succeeded") ||
					(tc.fail == "after-probe" && event == "external_probe=succeeded") {
					return errors.New("ledger unavailable")
				}
				return nil
			}})
			if (err == nil) != (tc.fail == "") || strings.Join(f.steps, " ") != tc.want {
				t.Fatalf("steps %v err %v", f.steps, err)
			}
			lost := tc.fail == "commit" || tc.fail == "confirm" || tc.fail == "save"
			if errors.Is(err, ErrOutcomeUnknown) != lost {
				t.Fatalf("lost reply misreported: %v", err)
			}
			if (err == nil && result.OutputsSHA256 != f.compare.Candidate) || (err != nil && result.OutputsSHA256 != "") {
				t.Fatal("published an unverified configuration digest")
			}
			if tc.fail == "" {
				if _, err := os.Stat(marker); err != nil {
					t.Fatal("probe not executed")
				}
			}
			if tc.fail == "probe" && !tc.noOp && strings.Join(events, " ") != "preflight=succeeded commit_confirm=unknown commit_confirm=succeeded ssh_ca=succeeded external_probe=failed" {
				t.Fatalf("mutation receipt lost: %v", events)
			}
		})
	}
}

func TestVyOSInvalidSettingsAndTrust(t *testing.T) {
	for _, c := range []*config.VyOS{
		nil, {}, {Address: "-x@host", UserCA: "user.pub", Render: []string{"render"}, Probe: []string{"probe"}},
		{Address: "root@host", UserCA: "../user.pub", Render: []string{"render"}, Probe: []string{"probe"}},
		{Address: "root@host", UserCA: "user.pub", Render: []string{"render"}},
		{Address: "root@host", UserCA: "user.pub", HostKey: "wrong", Render: []string{"render"}, Probe: []string{"probe"}},
	} {
		if c.Validate() == nil {
			t.Fatalf("accepted invalid settings: %+v", c)
		}
	}
	_, st, _ := vyosFixture(t, false)
	conn := &vyosSSH{}
	if err := conn.credentials(t.Context(), st.VyOS, t.TempDir(), map[string]string{"YUBA_VYOS_HOST_KEY": ""}); !errors.Is(err, ErrPreflightBlocked) {
		t.Fatalf("missing host pin must return ErrPreflightBlocked, got: %v", err)
	}
}

func TestVyOSPreflightRefusalIsNotUnknown(t *testing.T) {
	for _, tc := range []struct {
		name      string
		step      string
		reply     string
		wantBlock bool
		wantUnk   bool
		wantNoUnk bool
	}{
		{name: "preflight image_missing", step: "preflight", reply: "image_missing", wantBlock: true, wantNoUnk: true},
		{name: "preflight rollback_unsafe", step: "preflight", reply: "rollback_unsafe", wantBlock: true, wantNoUnk: true},
		{name: "preflight stale", step: "preflight", reply: "stale", wantBlock: true, wantNoUnk: true},
		{name: "commit race image_missing", step: "commit", reply: "image_missing", wantBlock: true},
		{name: "commit post-write commit_unverified", step: "commit", reply: "commit_unverified", wantUnk: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v, st, f := vyosFixture(t, false)
			art, _, err := v.Plan(t.Context(), st, PlanOptions{})
			if err != nil {
				t.Fatal(err)
			}
			f.steps = nil
			errFn := func(op string) error {
				if op == tc.step {
					switch tc.reply {
					case "image_missing", "rollback_unsafe", "stale":
						return errors.Join(errors.New("vyos "+op+": "+tc.reply), ErrPreflightBlocked)
					default:
						return errors.New("vyos " + op + ": " + tc.reply)
					}
				}
				return nil
			}
			v.connect = func(context.Context, *config.VyOS, string, map[string]string) (vyosTxn, error) {
				return &stepErrVyOS{fakeVyOS: f, errFn: errFn}, nil
			}
			var events []string
			res, err := v.Apply(t.Context(), st, art, ApplyOptions{Record: func(_, phase, outcome string) error {
				events = append(events, phase+"="+outcome)
				return nil
			}})
			if errors.Is(err, ErrPreflightBlocked) != tc.wantBlock || errors.Is(err, ErrOutcomeUnknown) != tc.wantUnk {
				t.Fatalf("err=%v wantBlock=%v wantUnk=%v", err, tc.wantBlock, tc.wantUnk)
			}
			if tc.wantBlock && len(res.FailedAddrs) != 0 {
				t.Fatalf("preflight refusal marked target failed: %+v", res.FailedAddrs)
			}
			if tc.wantNoUnk && strings.Contains(strings.Join(events, " "), "unknown") {
				t.Fatalf("preflight refusal recorded unknown receipt: %v", events)
			}
			if tc.wantBlock && strings.Contains(strings.Join(f.steps, " "), "confirm") {
				t.Fatalf("preflight refusal proceeded past commit: %v", f.steps)
			}
		})
	}
}

type stepErrVyOS struct {
	*fakeVyOS
	errFn func(string) error
}

func (s *stepErrVyOS) Step(step string) error {
	s.steps = append(s.steps, step)
	return s.errFn(step)
}

func TestVyOSExchangeClassifiesPreflightVsUnknown(t *testing.T) {
	for _, tc := range []struct {
		op, reply string
		wantBlock bool
	}{
		{"compare", "unsaved", true},
		{"compare", "pending", true},
		{"compare", "locked", true},
		{"compare", "missing_required", true},
		{"compare", "trust_missing", true},
		{"compare", "stale", true},
		{"compare", "native_load", true},
		{"compare", "native_compare", true},
		{"preflight", "image_missing", true},
		{"preflight", "rollback_unsafe", true},
		{"preflight", "stale", true},
		{"commit", "image_missing", true},
		{"commit", "rollback_unsafe", true},
		{"commit", "stale", true},
		{"commit", "commit_unverified", false},
		{"confirm", "stale", false},
		{"save", "stale", false},
		{"commit", "failure", false},
	} {
		t.Run(tc.op+"_"+tc.reply, func(t *testing.T) {
			var buf strings.Builder
			_ = json.NewEncoder(&buf).Encode(map[string]any{"step": tc.reply})
			var discard strings.Builder
			v := &vyosSSH{
				input:  nopWriteCloser{&discard},
				output: json.NewDecoder(strings.NewReader(buf.String())),
			}
			_, err := v.exchange(tc.op, tc.op)
			if err == nil || errors.Is(err, ErrPreflightBlocked) != tc.wantBlock {
				t.Fatalf("op=%s reply=%s err=%v wantBlock=%v", tc.op, tc.reply, err, tc.wantBlock)
			}
		})
	}
}

type nopWriteCloser struct{ *strings.Builder }

func (nopWriteCloser) Close() error { return nil }

func TestVyOSMissingImageAndContainerFailure(t *testing.T) {
	v, st, f := vyosFixture(t, false)
	f.compare.Containers = true
	art, _, err := v.Plan(t.Context(), st, PlanOptions{})
	if err != nil {
		t.Fatal(err)
	}
	f.fail = "containers"
	var receipts []string
	_, err = v.Apply(t.Context(), st, art, ApplyOptions{Record: func(_, phase, outcome string) error {
		receipts = append(receipts, phase+"="+outcome)
		return nil
	}})
	if err == nil || strings.Contains(strings.Join(f.steps, " "), "confirm") || receipts[len(receipts)-1] != "containers=failed" {
		t.Fatalf("unexpected container outcomes: %v, %v", receipts, f.steps)
	}
}

func TestVyOSNoRendererDisclosure(t *testing.T) {
	v, st, f := vyosFixture(t, false)
	for _, invalid := range []string{
		`{}`, `{"commands":["set a b"],"secret":"oops"}`, `{"commands":["delete x y"]}`,
		`{"commands":["set x y\nset a b"]}`, `{"commands":["set a b"]} {"secret":"oops"}`,
	} {
		st.VyOS.Render = []string{"printf", "%s", invalid}
		if _, _, err := v.Plan(t.Context(), st, PlanOptions{}); err == nil || strings.Contains(err.Error(), "oops") || len(f.steps) > 0 {
			t.Fatalf("accepted or disclosed renderer output: %v", err)
		}
	}
}
