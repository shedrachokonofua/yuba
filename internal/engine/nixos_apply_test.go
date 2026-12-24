package engine

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/shedrachokonofua/yuba/internal/config"
	"golang.org/x/crypto/ssh"
)

func newNixOSApply(t *testing.T) (config.StackConfig, HostPlan) {
	t.Helper()
	pub, _, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	key, err := ssh.NewPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	h := config.Host{Address: "root@host", HostKey: strings.TrimSpace(string(ssh.MarshalAuthorizedKey(key))), SSHCAFingerprint: ssh.FingerprintSHA256(key), Probe: []string{"service-probe", "--private-argument"}}
	st := config.StackConfig{ApplyEnabled: true, Engine: "nixos", Flake: ".#nixosConfigurations", Hosts: map[string]config.Host{"web": h}}
	plan := hostIdentity("web", st)
	plan.Status = HostChanged
	plan.Running = sp('a', "system-old")
	plan.Profile = plan.Running
	plan.Boot = plan.Running
	plan.Candidate = sp('b', "system-new")
	return st, plan
}

func reviewedNixOS(t *testing.T, plans ...HostPlan) *PlanArtifact {
	t.Helper()
	raw, err := json.Marshal(plans)
	if err != nil {
		t.Fatal(err)
	}
	sha, err := bindHosts(plans)
	if err != nil {
		t.Fatal(err)
	}
	return &PlanArtifact{SHA256: sha, Data: raw}
}

func TestNixOSTrustRequiresMatchingEffectiveCA(t *testing.T) {
	st, p := newNixOSApply(t)
	trust := nixosTrust{System: p.Candidate, Enabled: true, Extra: "  TrustedUserCAKeys " + caFile + "\n", Key: p.HostKey + "\n"}
	dir := t.TempDir()
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	verify := func(trust nixosTrust) error {
		raw, err := json.Marshal(trust)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "nix"), []byte("#!/bin/sh\ncat <<'EOF'\n"+string(raw)+"\nEOF\n"), 0700); err != nil {
			t.Fatal(err)
		}
		return verifyNixOSTrust(context.Background(), st, p, dir, os.Environ())
	}
	if err := verify(trust); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*nixosTrust){
		"no key":              func(c *nixosTrust) { c.Key = "" },
		"more keys":           func(c *nixosTrust) { c.Key += p.HostKey },
		"wrong key":           func(c *nixosTrust) { _, q := newNixOSApply(t); c.Key = q.HostKey },
		"wrong system":        func(c *nixosTrust) { c.System = p.Running },
		"no ssh":              func(c *nixosTrust) { c.Enabled = false },
		"unused key":          func(c *nixosTrust) { c.Extra = "" },
		"conflicting setting": func(c *nixosTrust) { c.Setting = "/etc/ssh/another.pub" },
	} {
		t.Run(name, func(t *testing.T) {
			c := trust
			change(&c)
			if err := verify(c); err == nil {
				t.Error("accepted untrusted candidate")
			}
		})
	}
}

func TestNixOSPrivatePlanRequired(t *testing.T) {
	st, p := newNixOSApply(t)
	a := reviewedNixOS(t, p)
	if strings.Contains(string(a.Data), "--private-argument") {
		t.Fatal("probe arguments leaked")
	}
	if _, err := approvedHosts(st, a); err != nil {
		t.Fatal(err)
	}
	if _, err := (&NixOSAdapter{}).Apply(context.Background(), st, a, ApplyOptions{}); err == nil || !strings.Contains(err.Error(), "checkpoint") {
		t.Fatalf("missing recorder: %v", err)
	}
	for name, change := range map[string]func(*config.StackConfig, *HostPlan){
		"unknown":             func(_ *config.StackConfig, p *HostPlan) { p.Status = HostUnknown },
		"boot split":          func(_ *config.StackConfig, p *HostPlan) { p.Profile = p.Candidate },
		"candidate injection": func(_ *config.StackConfig, p *HostPlan) { p.Candidate += " '" },
		"different port":      func(_ *config.StackConfig, p *HostPlan) { p.Port = 2000 },
		"different source":    func(st *config.StackConfig, _ *HostPlan) { st.BuildStore = "file:///other" },
		"different probe": func(st *config.StackConfig, _ *HostPlan) {
			h := st.Hosts["web"]
			h.Probe = []string{"true"}
			st.Hosts["web"] = h
		},
	} {
		t.Run(name, func(t *testing.T) {
			st, p := newNixOSApply(t)
			change(&st, &p)
			if _, err := approvedHosts(st, reviewedNixOS(t, p)); err == nil {
				t.Error("accepted changed or unsafe plan")
			}
		})
	}
	a.SHA256 = "other"
	if _, err := approvedHosts(st, a); err == nil {
		t.Fatal("accepted plan with wrong hash")
	}
}

func TestNixOSOutputsRequireFullVerifiedRun(t *testing.T) {
	st, p := newNixOSApply(t)
	h := st.Hosts["web"]
	h.Probe = []string{"true"}
	st.Hosts["web"] = h
	p = hostIdentity("web", st)
	p.Status = HostUnchanged
	p.Candidate = sp('a', "system")
	p.Running, p.Profile, p.Boot = p.Candidate, p.Candidate, p.Candidate
	web := map[string]string{"web": p.Candidate}
	want := NixOSOutputsSHA256(st.Hosts, web)
	if want == "" || want == NixOSOutputsSHA256(map[string]config.Host{"other": h}, map[string]string{"other": p.Candidate}) ||
		want == NixOSOutputsSHA256(st.Hosts, map[string]string{"web": sp('b', "system")}) {
		t.Fatal("digest lost host or generation")
	}
	for name, change := range map[string]func(*config.Host){
		"address":  func(h *config.Host) { h.Address = "root@replacement" },
		"port":     func(h *config.Host) { h.Port = 2222 },
		"host key": func(h *config.Host) { h.HostKey = "ssh-ed25519 BBBB" },
	} {
		moved := h
		change(&moved)
		if got := NixOSOutputsSHA256(map[string]config.Host{"web": moved}, web); got == "" || got == want {
			t.Errorf("digest does not bind the %s", name)
		}
	}
	if h.Port = 22; NixOSOutputsSHA256(map[string]config.Host{"web": h}, web) != want {
		t.Error("an explicit default port changed the digest")
	}
	bin := t.TempDir()
	if err := os.WriteFile(filepath.Join(bin, "ssh"), []byte("#!/bin/sh\ncat >/dev/null\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	opts := ApplyOptions{Record: func(_, _, _ string) error { return nil }}
	a := &NixOSAdapter{}
	art := reviewedNixOS(t, p)
	result, err := a.Apply(context.Background(), st, art, opts)
	if err != nil || result.OutputsSHA256 != want {
		t.Fatalf("full verification %v %+v", err, result)
	}
	art.Targeted = true
	result, err = a.Apply(context.Background(), st, art, opts)
	if err != nil || result.OutputsSHA256 != "" {
		t.Fatalf("targeted verification %v %+v", err, result)
	}
	art.Targeted = false
	opts.Record = func(_, _, _ string) error { return context.Canceled }
	result, err = a.Apply(context.Background(), st, art, opts)
	if err == nil || result.OutputsSHA256 != "" {
		t.Fatalf("failed verification %v %+v", err, result)
	}
}
