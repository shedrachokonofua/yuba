package config

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestLoadValidateAndProfiles(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("TEST_YUBA_BUCKET", "acme-state")
	t.Setenv("GITLAB_CI", "true")

	yml := `
version: 1
repo_id: acme
ledger:
  backend: s3
  bucket: ${TEST_YUBA_BUCKET}
credentials:
  aws-ro: { builtin: aws-sso, profile: ro }
  aws-rw: { builtin: aws-sso, profile: rw }
runners:
  lab: { ssh: yuba@runner.example }
defaults:
  runner: lab
profiles:
  ci:
    match_env: [GITLAB_CI]
    runner: local
    approval: auto
stacks:
  apps:
    engine: tofu
    dir: tofu/apps
    depends_on: [core]
    watch: ["tofu/apps/**"]
    credentials: { plan: [aws-ro], apply: [aws-rw] }
  core:
    engine: tofu
    dir: tofu/core
    watch: ["tofu/core/**", "config/**"]
    run: local
    credentials: { plan: [aws-ro], apply: [aws-rw] }
`
	cfgPath := filepath.Join(tmp, "yuba.yml")
	if err := os.WriteFile(cfgPath, []byte(yml), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := Load(cfgPath, "")
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if cfg.Ledger.Bucket != "acme-state" {
		t.Fatalf("expected env expanded bucket, got %q", cfg.Ledger.Bucket)
	}
	if cfg.ActiveProf != "ci" || cfg.Defaults.Runner != "local" || cfg.Defaults.Approval != "auto" {
		t.Fatalf("expected ci profile overlay, got prof=%q runner=%q approval=%q", cfg.ActiveProf, cfg.Defaults.Runner, cfg.Defaults.Approval)
	}

	order, err := cfg.ResolveOrder([]string{"apps", "core"})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"core", "apps"}
	if !reflect.DeepEqual(order, want) {
		t.Fatalf("ResolveOrder = %v, want %v", order, want)
	}

	// DetectStacks on apps-only diff
	got, err := cfg.DetectStacks(tmp, []string{"tofu/apps/main.tf"})
	if err != nil || !reflect.DeepEqual(got, []string{"apps"}) {
		t.Fatalf("DetectStacks(apps) = %v, %v", got, err)
	}
	// Any unmatched file refuses, even beside a matched one, and lists only the unmatched.
	got, err = cfg.DetectStacks(tmp, []string{"notes.txt", "tofu/apps/main.tf", "README.md"})
	if !errors.Is(err, ErrUnmatchedFiles) || got != nil || !strings.Contains(err.Error(), "\n  README.md\n  notes.txt\n") ||
		strings.Contains(err.Error(), "main.tf") || !strings.Contains(err.Error(), "--changed") {
		t.Fatalf("DetectStacks(unmatched) = %v, %v", got, err)
	}
	// Without changes, a bare command still covers every stack in DAG order.
	got, err = cfg.DetectStacks(tmp, nil)
	if err != nil || !reflect.DeepEqual(got, []string{"core", "apps"}) {
		t.Fatalf("DetectStacks(clean) = %v, %v", got, err)
	}
	// DetectStacks from cwd inside stack dir
	got, err = cfg.DetectStacks(filepath.Join(tmp, "tofu", "core"), []string{"README.md"})
	if err != nil || !reflect.DeepEqual(got, []string{"core"}) {
		t.Fatalf("DetectStacks(cwd) = %v, %v", got, err)
	}
}

func TestUnknownFieldsRejected(t *testing.T) {
	tmp := t.TempDir()
	yml := `
version: 1
repo_id: acme
bogus_key: true
ledger: { backend: s3, bucket: b }
stacks: { core: { engine: tofu, dir: tofu } }
`
	p := filepath.Join(tmp, "yuba.yml")
	_ = os.WriteFile(p, []byte(yml), 0o600)
	if _, err := Load(p, ""); err == nil {
		t.Fatal("expected error for unknown YAML key")
	}
}

func TestCycleDetection(t *testing.T) {
	tmp := t.TempDir()
	yml := `
version: 1
repo_id: acme
ledger: { backend: s3, bucket: b }
stacks:
  a: { engine: tofu, dir: a, depends_on: [b] }
  b: { engine: tofu, dir: b, depends_on: [a] }
`
	p := filepath.Join(tmp, "yuba.yml")
	_ = os.WriteFile(p, []byte(yml), 0o600)
	if _, err := Load(p, ""); err == nil {
		t.Fatal("expected cycle detection error")
	}
}

func TestStackMatchesNestedDirs(t *testing.T) {
	cfg := &Config{
		RepoRoot: "/repo",
		Stacks: map[string]StackConfig{
			"core":     {Engine: "tofu", Dir: "tofu", Run: "local"},
			"identity": {Engine: "tofu", Dir: "tofu/identity"},
			"k8s-apps": {Engine: "tofu", Dir: "tofu/k8s-apps"},
		},
	}
	if !cfg.StackMatchesFile("core", "tofu/main.tf") {
		t.Fatal("expected core to match tofu/main.tf")
	}
	if cfg.StackMatchesFile("core", "tofu/k8s-apps/daimyo.tf") {
		t.Fatal("expected core NOT to match nested stack file tofu/k8s-apps/daimyo.tf")
	}
	if !cfg.StackMatchesFile("k8s-apps", "tofu/k8s-apps/daimyo.tf") {
		t.Fatal("expected k8s-apps to match tofu/k8s-apps/daimyo.tf")
	}
	if cfg.StackMatchesFile("identity", "tofu/k8s-apps/daimyo.tf") {
		t.Fatal("expected identity NOT to match tofu/k8s-apps/daimyo.tf")
	}
	// cwd inside nested stack must resolve to most specific stack, not parent core.
	got, err := cfg.DetectStacks("/repo/tofu/k8s-apps", nil)
	if err != nil || !reflect.DeepEqual(got, []string{"k8s-apps"}) {
		t.Fatalf("DetectStacks(nested cwd) = %v, %v; want [k8s-apps]", got, err)
	}
}

func TestNixOSHostsNeedAnAddressAndAHostKeyToApply(t *testing.T) {
	key := "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAA"
	load := func(hosts string) error {
		hosts = strings.ReplaceAll(hosts, "{ web: {", "{ web: { ssh_ca_fingerprint: SHA256:bVQ7IJVIvUh9J04HnVYehaQCLUzE5sxXYOQTgZiACZM,")
		p := filepath.Join(t.TempDir(), "yuba.yml")
		yml := "version: 1\nrepo_id: acme\nledger: { backend: s3, bucket: b }\nstacks:\n  hosts:\n    engine: nixos\n    flake: \".#nixosConfigurations\"\n    hosts: " + hosts + "\n"
		if err := os.WriteFile(p, []byte(yml), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := Load(p, "")
		return err
	}
	if err := load("{ web: { address: root@10.0.0.5, host_key: " + key + " } }"); err != nil {
		t.Fatal(err)
	}
	// A preview can be selected and validated offline before its key is known.
	if err := load("{ web: { address: root@10.0.0.5 } }"); err != nil {
		t.Fatal(err)
	}
	for name, hosts := range map[string]string{
		"no hosts":          "{}",
		"no address":        "{ web: { host_key: " + key + " } }",
		"option as address": "{ web: { address: -oProxyCommand=x, host_key: " + key + " } }",
		"apply, no key":     "{ web: { address: root@10.0.0.5, probe: [dig] } }\n    apply_enabled: true",
		"two host keys":     "{ web: { address: root@10.0.0.5, host_key: \"" + key + "\\n* " + key + "\" } }",
	} {
		if err := load(hosts); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestSelectPathsPreservesUncoveredChanges(t *testing.T) {
	c := Config{Stacks: map[string]StackConfig{
		"host":      {Watch: []string{"nix/host/**", "shared/**"}},
		"db":        {DependsOn: []string{"host"}, Watch: []string{"shared/**"}},
		"unrelated": {Watch: []string{"nix/other/**"}},
	}}
	result, err := c.SelectPaths([]string{"nix/host/default.nix", "shared/schema.sql", "unknown.cfg", "shared/schema.sql"})
	if err != nil || !reflect.DeepEqual(result.Stacks, []string{"host", "db"}) ||
		!reflect.DeepEqual(result.Matches["nix/host/default.nix"], []string{"host"}) ||
		!reflect.DeepEqual(result.Unmatched, []string{"unknown.cfg"}) {
		t.Fatalf("%+v %v", result, err)
	}
	empty, err := c.SelectPaths(nil)
	if err != nil || len(empty.Stacks) != 0 || len(empty.Unmatched) != 0 {
		t.Fatalf("%+v %v", empty, err)
	}
	for _, bad := range []string{"/abs", "../escape", "./path", ""} {
		if _, err := c.SelectPaths([]string{bad}); err == nil {
			t.Fatalf("accepted %q", bad)
		}
	}
}
