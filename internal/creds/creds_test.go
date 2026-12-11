package creds

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/shedrachokonofua/yuba/internal/config"
)

func TestCustomHelperAndTTLEnforcement(t *testing.T) {
	tmp := t.TempDir()
	helper := filepath.Join(tmp, "cred.sh")
	exp := time.Now().UTC().Add(10 * time.Minute).Format(time.RFC3339)
	script := "#!/bin/sh\n" +
		`printf '{"env":{"SECRET_TOKEN":"tok-%s"},"files":{"oci/config":{"content":"[DEFAULT]","mode":"0600","env":"OCI_CLI_CONFIG_FILE"}},"expires_at":"` + exp + `"}' "$YUBA_PHASE"` + "\n"
	if err := os.WriteFile(helper, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{
		Credentials: map[string]config.CredConfig{
			"custom": {Helper: []string{helper}},
		},
	}

	// Fails when minTTL > remaining TTL
	if _, err := Resolve(context.Background(), cfg, []string{"custom"}, Request{
		Phase: "apply", Stack: "apps", Context: "remote", RepoDir: tmp,
	}, 20*time.Minute, false); err == nil {
		t.Fatal("expected TTL failure")
	}

	// Succeeds when minTTL <= remaining TTL
	p, err := Resolve(context.Background(), cfg, []string{"custom"}, Request{
		Phase: "plan", Stack: "apps", Context: "remote", RepoDir: tmp,
	}, 5*time.Minute, false)
	if err != nil {
		t.Fatalf("Resolve failed: %v", err)
	}
	if p.Env["SECRET_TOKEN"] != "tok-plan" {
		t.Fatalf("unexpected env: %#v", p.Env)
	}

	env, cleanup, err := Materialize(tmp, p)
	if err != nil {
		t.Fatalf("Materialize failed: %v", err)
	}
	defer cleanup()

	cfgFile := env["OCI_CLI_CONFIG_FILE"]
	if cfgFile == "" {
		t.Fatal("expected OCI_CLI_CONFIG_FILE env var")
	}
	if b, err := os.ReadFile(cfgFile); err != nil || string(b) != "[DEFAULT]" {
		t.Fatalf("materialized file mismatch: %q %v", string(b), err)
	}
}

func TestEphemeralSSHKeypair(t *testing.T) {
	cfg := &config.Config{
		Credentials: map[string]config.CredConfig{
			"ssh": {Builtin: "ssh-ephemeral"},
		},
	}
	p, err := Resolve(context.Background(), cfg, []string{"ssh"}, Request{Phase: "apply", Stack: "hosts", Context: "remote"}, 5*time.Minute, false)
	if err != nil {
		t.Fatalf("ssh-ephemeral failed: %v", err)
	}
	if _, ok := p.Files["ssh/id_ed25519"]; !ok {
		t.Fatal("expected ssh/id_ed25519 key")
	}
}
