package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/shedrachokonofua/yuba/internal/config"
)

// This is opt-in and only dials a loopback port forwarded to an isolated VyOS
// guest. The throwaway guest's bootstrapped CA, host pin and client identity
// must be supplied explicitly. Never resolve an inventory host here.
func vyosGuest(t *testing.T) (config.StackConfig, string, map[string]string) {
	t.Helper()
	dir := os.Getenv("YUBA_VYOS_GUEST")
	if dir == "" {
		t.Skip("needs an isolated VyOS guest")
	}
	port, err := strconv.Atoi(os.Getenv("YUBA_VYOS_GUEST_PORT"))
	if err != nil || port < 1024 || port > 65535 {
		t.Fatal("requires isolated loopback port")
	}
	pin, err := os.ReadFile(filepath.Join(dir, "server.pub"))
	if err != nil {
		t.Fatal(err)
	}
	env := map[string]string{
		"SSH_CA_PUBKEY":         "",
		"YUBA_VYOS_IDENTITY":    filepath.Join(dir, "runner"),
		"YUBA_VYOS_CERTIFICATE": filepath.Join(dir, "runner-cert.pub"),
	}
	st := config.StackConfig{Engine: "vyos", ApplyEnabled: true, VyOS: &config.VyOS{
		Address: "vyos@127.0.0.1", Port: port, UserCA: "ca.pub",
		HostKey: strings.TrimSpace(string(pin)),
	}}
	return st, dir, env
}

func TestVyOSGuest(t *testing.T) {
	st, dir, env := vyosGuest(t)
	adapter := &VyOSAdapter{}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	run := func(name string, badProbe, expectNoOp bool) ([]string, error) {
		cfg, _ := json.Marshal(vyosConfig{
			Commands: []string{"set system host-name " + name},
			Preserve: []string{"interfaces", "service", "system console", "system option", "system syslog", "system login operator-group default"},
			Require:  []string{"system login user vyos", "system config-management"},
		})
		st.VyOS.Render = []string{"printf", "%s", string(cfg)}
		st.VyOS.Probe = []string{"true"}
		if badProbe {
			st.VyOS.Probe = []string{"false"}
		}
		art, sum, err := adapter.Plan(ctx, st, PlanOptions{WorkDir: dir, Env: env})
		if err != nil {
			return nil, err
		}
		t.Logf("native compare %v", sum.Changes)
		if expectNoOp != sum.IsNoOp() {
			t.Fatal("unexpected hostname baseline")
		}
		var receipts []string
		_, err = adapter.Apply(ctx, st, art, ApplyOptions{
			WorkDir: dir, Env: env,
			Record: func(target, phase, outcome string) error {
				receipts = append(receipts, phase+"="+outcome)
				t.Logf("%s %s %s", target, phase, outcome)
				return nil
			},
		})
		return receipts, err
	}
	t.Run("missed_confirm", func(t *testing.T) {
		got, err := run("yuba-unconfirmed", true, false)
		if err == nil || fmt.Sprint(got) != "[preflight=succeeded commit_confirm=unknown commit_confirm=succeeded ssh_ca=succeeded external_probe=failed]" {
			t.Fatalf("failed probe should leave commit-confirm armed: %v (%v)", err, got)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(320 * time.Second):
		}
		got, err = run("vyos", false, true)
		if err != nil || fmt.Sprint(got) != "[ssh_ca=succeeded external_probe=succeeded readback=succeeded]" {
			t.Fatalf("missed confirm did not recover the saved hostname: %v (%v)", err, got)
		}
	})
	t.Run("confirm_and_save", func(t *testing.T) {
		for _, name := range []string{"yuba-confirmed", "vyos"} {
			got, err := run(name, false, false)
			if err != nil || fmt.Sprint(got) != "[preflight=succeeded commit_confirm=unknown commit_confirm=succeeded ssh_ca=succeeded external_probe=succeeded confirm=unknown confirm=succeeded save=unknown save=succeeded readback=succeeded]" {
				t.Fatalf("successful change did not persist: %v (%v)", err, got)
			}
		}
	})
}

func TestVyOSGuestPreview(t *testing.T) {
	st, dir, env := vyosGuest(t)
	file := filepath.Join(dir, "guest-config.json")
	if _, err := os.Stat(file); os.IsNotExist(err) {
		t.Skip("optional preview-only fixture guest-config.json missing")
	}
	st.ApplyEnabled = false
	st.VyOS.Render = []string{"cat", file}
	st.VyOS.Probe = []string{"false"}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	_, sum, err := (&VyOSAdapter{}).Plan(ctx, st, PlanOptions{WorkDir: dir, Env: env})
	if err != nil {
		t.Fatal(err)
	}
	if !sum.PreviewOnly || len(sum.Changes) != 1 {
		t.Fatal("expected changes to preview")
	}
	t.Logf("native compare returned %d redacted operations and discarded candidate", len(sum.Changes[0].Attributes))
}

func TestVyOSGuestSSH(t *testing.T) {
	st, dir, env := vyosGuest(t)
	cfg := vyosConfig{
		Commands: []string{"set system config-management commit-confirm action reboot"},
		Preserve: []string{"interfaces", "system host-name", "system console", "system option", "system syslog",
			"system login operator-group default", "service ntp", "service ssh port", "service ssh disable-password-authentication"},
		Require: []string{"system login user vyos", "system config-management commit-revisions"},
	}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	adapter := &VyOSAdapter{}
	for _, mode := range []string{"enable", "remove", "restore"} {
		request := cfg
		switch mode {
		case "enable":
			request.Commands = append(request.Commands, "set service ssh client-keepalive-interval 35")
		case "restore":
			request.Commands = []string{"set system config-management commit-confirm action reload"}
		}
		b, _ := json.Marshal(request)
		st.VyOS.Render = []string{"printf", "%s", string(b)}
		st.VyOS.Probe = []string{"true"}
		art, sum, err := adapter.Plan(ctx, st, PlanOptions{WorkDir: dir, Env: env})
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("SSH drill %s: %v", mode, sum.Changes)
		if sum.IsNoOp() {
			t.Fatal("expected an SSH or rollback mode change")
		}
		_, err = adapter.Apply(ctx, st, art, ApplyOptions{WorkDir: dir, Env: env, Record: func(target, phase, outcome string) error {
			t.Logf("%s %s %s", target, phase, outcome)
			return nil
		}})
		if err != nil {
			t.Fatal(err)
		}
	}
}

// The local VyOS ISO includes /usr/share/vyos/busybox-stable.tar. Load that
// archive in the guest before this test. Nothing is pulled over the network.
func TestVyOSGuestContainer(t *testing.T) {
	if os.Getenv("YUBA_VYOS_GUEST_CONTAINER") != "1" {
		t.Skip("requires a staged local BusyBox image")
	}
	st, dir, env := vyosGuest(t)
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	ad := &VyOSAdapter{}
	for _, install := range []bool{true, false} {
		cfg := vyosConfig{
			Require:  []string{"system login user vyos"},
			Preserve: []string{"interfaces", "service", "system console", "system option", "system syslog", "system config-management", "system login operator-group default"},
			Commands: []string{"set system host-name vyos"},
		}
		if install {
			cfg.Commands = append(cfg.Commands, "set container name yuba-test image docker.io/library/busybox:stable", "set container name yuba-test allow-host-networks", "set container name yuba-test command 'sleep 600'")
		}
		b, _ := json.Marshal(cfg)
		st.VyOS.Render = []string{"printf", "%s", string(b)}
		st.VyOS.Probe = []string{"true"}
		art, sum, err := ad.Plan(ctx, st, PlanOptions{WorkDir: dir, Env: env})
		if err != nil || sum.IsNoOp() {
			t.Fatalf("container compare failed: %v", err)
		}
		var verified bool
		_, err = ad.Apply(ctx, st, art, ApplyOptions{WorkDir: dir, Env: env, Record: func(_ string, phase, outcome string) error {
			if phase == "containers" && outcome == "succeeded" {
				verified = true
			}
			t.Logf("container %s %s", phase, outcome)
			return nil
		}})
		if err != nil || verified != install {
			t.Fatalf("container apply: %v verified=%v", err, verified)
		}
	}
}
