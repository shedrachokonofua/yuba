package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestGooseInheritsActivatedHost(t *testing.T) {
	const input = `
version: 1
repo_id: test
ledger: {backend: s3, bucket: test}
stacks:
  database:
    engine: nixos
    flake: .
    hosts:
      db: {address: root@db, host_key: ssh-ed25519 AAAA, ssh_ca_fingerprint: SHA256:bVQ7IJVIvUh9J04HnVYehaQCLUzE5sxXYOQTgZiACZM, port: 1222, probe: [true]}
  migrations:
    engine: goose
    depends_on: [database]
    dir: clickhouse
    goose: {host: db}
`
	for _, tc := range []struct{ from, to string }{
		{"", ""},
		{"depends_on: [database]", "depends_on: []"},
		{"engine: goose", "engine: goose\n    apply_enabled: true"},
		{"depends_on: [database]", "depends_on: [database, database]"},
		{"host: db", "host: other"},
		{"host: db", "host: db, target: override"},
		{"host: db", "host: db, activation_stack: override"},
		{"host: db", "host: db, verified_host_sha256: override"},
		{"host: db", "host: db, dsn: forbidden"},
		{"dir: clickhouse", "dir: ../clickhouse"},
		{"dir: clickhouse", "dir: /clickhouse"},
		{"dir: clickhouse", "dir: ''"},
		{"dir: clickhouse", "dir: clickhouse\n    hosts: {db: {address: other}}"},
	} {
		p := filepath.Join(t.TempDir(), "yuba.yml")
		if err := os.WriteFile(p, []byte(strings.Replace(input, tc.from, tc.to, 1)), 0600); err != nil {
			t.Fatal(err)
		}
		c, err := Load(p, "")
		if tc.from != "" {
			if err == nil {
				t.Errorf("accepted %s", tc.to)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		st := c.Stacks["migrations"]
		h := st.Goose.Target
		if st.ApplyEnabled || st.Goose.ActivationStack != "database" || st.Goose.VerifiedHostSHA256 != "" ||
			h.Address != "root@db" || h.HostKey != "ssh-ed25519 AAAA" || h.Port != 1222 {
			t.Fatalf("incorrect goose host or activation default: %+v", st)
		}
	}
}

func TestGooseRejectsAggregateActivationAtApply(t *testing.T) {
	st := StackConfig{ApplyEnabled: true, Dir: "clickhouse", DependsOn: []string{"database"}, Goose: GooseConfig{Host: "db"}}
	parents := map[string]StackConfig{
		"database": {Engine: "nixos", ApplyEnabled: true, Hosts: map[string]Host{"db": {}, "other": {}}},
	}
	if err := st.bindGooseHost(parents); err == nil || !strings.Contains(err.Error(), "single-host") {
		t.Fatalf("unverifiable activation accepted: %v", err)
	}
}
