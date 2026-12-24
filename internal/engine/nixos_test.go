package engine

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/shedrachokonofua/yuba/internal/config"
)

func sp(hash byte, name string) string {
	return "/nix/store/" + strings.Repeat(string(hash), 32) + "-" + name
}

// fakeHost puts a nix and an ssh on PATH: nix "builds" candidate, ssh reports
// the host's running system and profile, or fails when running is empty.
func fakeHost(t *testing.T, candidate string, closure []string, running, profile string, live []string) string {
	t.Helper()
	bin := t.TempDir()
	write := func(name, body string) {
		if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\n"+body), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	write("nix", `echo "$*" >> "`+bin+`/nix.log"
case "$*" in
*" eval "*) echo '{"system":"`+candidate+`","enabled":true,"setting":"/etc/ssh/ca_user_key.pub","key":"ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIN5OHuSOhGLpru8VHcl5OP58vdYRAbnzwF7eQdhRQgXB"}' ;;
*path-info*) cat <<'X'
`+strings.Join(closure, "\n")+`
X
;;
*build*) echo '`+candidate+`' ;;
*) echo nix 2 ;;
esac
`)
	if running == "" {
		write("ssh", "echo 'connect timed out' >&2; exit 255\n")
	} else {
		write("ssh", `cat > "`+bin+`/ssh.stdin"
echo "$*" > "`+bin+`/ssh.args"
for a in "$@"; do case "$a" in UserKnownHostsFile=*) cat "${a#*=}" > "`+bin+`/ssh.known" ;; esac; done
cat <<'X'
`+strings.Join(append([]string{running, profile, profile}, live...), "\n")+`
X
`)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	return bin
}

var oneHost = config.StackConfig{Engine: "nixos", Flake: "github:acme/infra#nixosConfigurations", Hosts: map[string]config.Host{
	"web": {Attr: "web-01", Address: "root@10.0.0.5", HostKey: "ssh-ed25519 AAAAkey", SSHCAFingerprint: "SHA256:bVQ7IJVIvUh9J04HnVYehaQCLUzE5sxXYOQTgZiACZM"},
}}

func planOne(t *testing.T, st config.StackConfig, dir string) *PlanSummary {
	t.Helper()
	art, sum, err := (&NixOSAdapter{}).Plan(context.Background(), st, PlanOptions{WorkDir: dir, Mode: ModePlan})
	if err != nil {
		t.Fatal(err)
	}
	if art.SHA256 == "" || art.SHA256 != sum.PlanSHA256 {
		t.Fatalf("plan is not bound to its summary: %q %q", art.SHA256, sum.PlanSHA256)
	}
	return sum
}

func TestNixOSPlanComparesCandidateWithBothBaselines(t *testing.T) {
	a, b := sp('a', "nixos-system-web-1"), sp('b', "nixos-system-web-2")
	for _, tc := range []struct {
		name             string
		running, profile string
		status           HostStatus
		differs          []string
		noop             bool
	}{
		{"same system", b, b, HostUnchanged, nil, true},
		{"new system", a, a, HostChanged, []string{"running system", "boot default"}, false},
		{"only the boot default differs", b, a, HostChanged, []string{"boot default"}, false},
		{"already the boot default, not running", a, b, HostChanged, []string{"running system"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fakeHost(t, b, []string{b}, tc.running, tc.profile, []string{tc.running})
			sum := planOne(t, oneHost, t.TempDir())
			h := sum.Hosts[0]
			if h.Status != tc.status || h.Running != tc.running || h.Profile != tc.profile || h.Candidate != b {
				t.Fatalf("host plan: %+v", h)
			}
			if sum.IsNoOp() != tc.noop {
				t.Fatalf("IsNoOp = %v", sum.IsNoOp())
			}
			var differs []string
			for _, c := range sum.Changes {
				differs = append(differs, c.Attributes...)
			}
			if !reflect.DeepEqual(differs, tc.differs) {
				t.Fatalf("differs: %v", differs)
			}
		})
	}
}

func TestNixOSUnreachableHostIsUnknownNotUnchanged(t *testing.T) {
	b := sp('b', "nixos-system-web-2")
	fakeHost(t, b, []string{b}, "", "", nil)
	sum := planOne(t, oneHost, t.TempDir())
	if sum.IsNoOp() || sum.Unknown != 1 || sum.Hosts[0].Status != HostUnknown {
		t.Fatalf("unreachable host passed as known: %+v", sum)
	}
	if !strings.Contains(sum.Hosts[0].Reason, "timed out") {
		t.Fatalf("no reason given: %q", sum.Hosts[0].Reason)
	}
}

func TestNixOSGarbledHostAnswerIsUnknown(t *testing.T) {
	a, b := sp('a', "nixos-system-web-1"), sp('b', "nixos-system-web-2")
	for name, live := range map[string][]string{
		"no closure":            nil,
		"closure without root":  {sp('c', "glibc-2.42")},
		"not store paths":       {a, "bash:", "error"},
		"running is not a path": {b},
	} {
		t.Run(name, func(t *testing.T) {
			running := a
			if name == "running is not a path" {
				running = "/run/current-system"
			}
			fakeHost(t, b, []string{b}, running, a, live)
			if sum := planOne(t, oneHost, t.TempDir()); sum.Hosts[0].Status != HostUnknown {
				t.Fatalf("%+v", sum.Hosts[0])
			}
		})
	}
}

func TestNixOSPlanTrustsOnlyTheReviewedHostKey(t *testing.T) {
	b := sp('b', "nixos-system-web-2")
	bin := fakeHost(t, b, []string{b}, b, b, []string{b})
	planOne(t, oneHost, t.TempDir())
	known, _ := os.ReadFile(filepath.Join(bin, "ssh.known"))
	args, _ := os.ReadFile(filepath.Join(bin, "ssh.args"))
	if strings.TrimSpace(string(known)) != "yuba-host ssh-ed25519 AAAAkey" {
		t.Fatalf("known_hosts: %q", known)
	}
	if !strings.Contains(string(args), "StrictHostKeyChecking=yes") || !strings.Contains(string(args), "root@10.0.0.5") {
		t.Fatalf("ssh args: %s", args)
	}
	// The flake attribute and the ssh address are independent.
	log, _ := os.ReadFile(filepath.Join(bin, "nix.log"))
	if !strings.Contains(string(log), `nixosConfigurations."web-01".config`) {
		t.Fatalf("nix args: %s", log)
	}
}

func TestNixOSPlanHashCoversIdentityAndBaselines(t *testing.T) {
	base := HostPlan{Name: "web", Attr: "web", Address: "root@a", HostKey: "k", Candidate: "c", Running: "r", Profile: "p", Status: HostChanged}
	want, err := bindHosts([]HostPlan{base})
	if err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*HostPlan){
		"address":   func(h *HostPlan) { h.Address = "root@b" },
		"host key":  func(h *HostPlan) { h.HostKey = "other" },
		"candidate": func(h *HostPlan) { h.Candidate = "c2" },
		"running":   func(h *HostPlan) { h.Running = "r2" },
		"profile":   func(h *HostPlan) { h.Profile = "p2" },
	} {
		h := base
		change(&h)
		if got, _ := bindHosts([]HostPlan{h}); got == want {
			t.Errorf("a different %s kept the same plan hash", name)
		}
	}
}

func TestNixOSPlanRejectsFilesNixCannotSee(t *testing.T) {
	b := sp('b', "nixos-system-web-2")
	fakeHost(t, b, []string{b}, b, b, []string{b})
	repo := t.TempDir()
	if out, err := exec.Command("git", "init", repo).CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	st := oneHost
	st.Flake = ".#nixosConfigurations"
	planOne(t, st, repo)
	if err := os.WriteFile(filepath.Join(repo, "generated.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, _, err := (&NixOSAdapter{}).Plan(context.Background(), st, PlanOptions{WorkDir: repo, Mode: ModePlan})
	if err == nil || !strings.Contains(err.Error(), "generated.json") {
		t.Fatalf("untracked input accepted: %v", err)
	}
}

func TestNixOSRejectsEmptyBuildAndUnknownTarget(t *testing.T) {
	a := sp('a', "nixos-system-web-1")
	fakeHost(t, "", nil, a, a, []string{a})
	n := &NixOSAdapter{}
	if _, _, err := n.Plan(context.Background(), oneHost, PlanOptions{WorkDir: t.TempDir(), Mode: ModePlan}); err == nil {
		t.Fatal("empty build output accepted")
	}
	if _, _, err := n.Plan(context.Background(), oneHost, PlanOptions{WorkDir: t.TempDir(), Targets: []string{"typo"}}); err == nil {
		t.Fatal("unknown target accepted")
	}
}

func TestNixOSApplyRefuses(t *testing.T) {
	res, err := (&NixOSAdapter{}).Apply(context.Background(), oneHost, &PlanArtifact{}, ApplyOptions{})
	if !errors.Is(err, ErrPreviewOnly) || len(res.AppliedAddrs) != 0 {
		t.Fatalf("%v %+v", err, res)
	}
}

func TestDiffClosures(t *testing.T) {
	before := []string{
		sp('1', "openssl-3.0.14"), sp('2', "openssl-3.0.14-bin"), sp('3', "zlib-1.3"), sp('4', "nmap-7.95"),
		sp('5', "unit-sshd.service"), sp('6', "unit-old.timer"), sp('7', "nginx.conf"), sp('8', "same-1.0"), sp('9', "tool"),
	}
	after := []string{
		sp('a', "openssl-3.0.15"), sp('b', "openssl-3.0.15-bin"), sp('c', "zlib-1.3"), sp('d', "python3.13-requests-2.32"),
		sp('e', "unit-sshd.service"), sp('f', "unit-new.service"), sp('g', "nginx.conf"), sp('8', "same-1.0"), sp('9', "tool"),
	}
	got := DiffClosures(before, after)
	want := &ClosureDiff{
		Packages: NameDiff{
			Added: []string{"python3.13-requests 2.32"}, Removed: []string{"nmap 7.95"},
			Changed: []string{"openssl 3.0.14 -> 3.0.15"}, Rebuilt: []string{"zlib 1.3"},
		},
		Units: NameDiff{Added: []string{"new.service"}, Removed: []string{"old.timer"}, Changed: []string{"sshd.service"}},
		Files: NameDiff{Changed: []string{"nginx.conf"}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got  %+v\nwant %+v", got, want)
	}
}
