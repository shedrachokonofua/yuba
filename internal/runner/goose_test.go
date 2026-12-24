package runner

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/shedrachokonofua/yuba/internal/config"
	"github.com/shedrachokonofua/yuba/internal/engine"
	"github.com/shedrachokonofua/yuba/internal/execution"
	"github.com/shedrachokonofua/yuba/internal/ledger"
	"golang.org/x/crypto/ssh"
)

// casS3 serves the conditional object operations used by the ledger.
func casS3(t *testing.T) string {
	t.Helper()
	var mu sync.Mutex
	seq := 0
	objects, tags := map[string][]byte{}, map[string]string{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		tag, ok := tags[r.URL.Path]
		if r.Method == http.MethodPut {
			if ok && r.Header.Get("If-None-Match") == "*" || r.Header.Get("If-Match") != "" && r.Header.Get("If-Match") != tag {
				w.WriteHeader(http.StatusPreconditionFailed)
				return
			}
			seq++
			tag = fmt.Sprintf(`"%d"`, seq)
			objects[r.URL.Path], _ = io.ReadAll(r.Body)
			tags[r.URL.Path] = tag
			w.Header().Set("ETag", tag)
			return
		}
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("ETag", tag)
		_, _ = w.Write(objects[r.URL.Path])
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

func TestRemoteGooseNeedsVerifiedHost(t *testing.T) {
	const base = `
version: 1
repo_id: acme
ledger: {backend: s3, bucket: test}
stacks:
  database:
    engine: nixos
    apply_enabled: true
    flake: .
    hosts:
      db: {address: root@db, host_key: ssh-ed25519 HOSTKEY, ssh_ca_fingerprint: SHA256:bVQ7IJVIvUh9J04HnVYehaQCLUzE5sxXYOQTgZiACZM, probe: ["true"]}
  migrations:
    engine: goose
    apply_enabled: true
    depends_on: [database]
    dir: clickhouse
    goose: {host: db}
`
	pub, _, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	key, err := ssh.NewPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	input := strings.Replace(base, "ssh-ed25519 HOSTKEY", strings.TrimSpace(string(ssh.MarshalAuthorizedKey(key))), 1)
	bin := t.TempDir()
	touched := filepath.Join(bin, "touched")
	if err := os.WriteFile(filepath.Join(bin, "ssh"), []byte("#!/bin/sh\necho x >> '"+touched+"'\nexit 1\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")

	for _, tc := range []struct {
		name, config string
		head         *ledger.Head
		forged       bool
		want         error
		text         string
	}{
		{name: "missing", config: input, want: engine.ErrUnverifiedHost},
		{name: "unverified", config: input, head: &ledger.Head{Engine: "nixos"}, want: engine.ErrUnverifiedHost},
		{name: "repaired", config: input, head: &ledger.Head{Engine: "nixos", LiveOutputsSHA256: "old", RecoveryDebt: "interrupted"}, want: engine.ErrUnverifiedHost},
		{name: "forged proof", config: input, head: &ledger.Head{Engine: "nixos"}, forged: true, want: execution.ErrChanged},
		{name: "disabled", config: strings.Replace(input, "    apply_enabled: true\n    flake", "    flake", 1), text: "preview-only"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			lc := config.LedgerConfig{Backend: "s3", Bucket: "test", Region: "us-east-1", Endpoint: casS3(t)}
			store, err := ledger.NewS3Store(ctx, lc, "acme")
			if err != nil {
				t.Fatal(err)
			}
			if tc.head != nil {
				if _, err := store.PutHeadCAS(ctx, "database", tc.head, ""); err != nil {
					t.Fatal(err)
				}
			}
			proof, err := execution.Capture(ctx, store, "migrations", []string{"database"})
			if err != nil {
				t.Fatal(err)
			}
			if tc.forged {
				proof.Outputs["database"] = "forged"
			}
			var bundle bytes.Buffer
			tw := tar.NewWriter(&bundle)
			if err := tw.WriteHeader(&tar.Header{Name: "yuba.yml", Mode: 0o600, Size: int64(len(tc.config))}); err != nil {
				t.Fatal(err)
			}
			_, _ = io.WriteString(tw, tc.config)
			_ = tw.Close()
			// Cross the wire as a client would send it.
			raw, _ := json.Marshal(SubmitMsg{Proof: proof, RunID: "r_guard", RepoID: "acme", Stack: "migrations", Mode: engine.ModePatch, Receipts: true, Ledger: &lc, BundleTar: bundle.Bytes()})
			var req SubmitMsg
			if err := json.Unmarshal(raw, &req); err != nil {
				t.Fatal(err)
			}
			e := &RealExecutor{}
			_, _, _, err = e.RunPlan(ctx, &req, io.Discard)
			if err == nil || tc.want != nil && !errors.Is(err, tc.want) || !strings.Contains(err.Error(), tc.text) {
				t.Fatalf("accepted unverified host: %v", err)
			}
			if err := e.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(touched); !os.IsNotExist(err) {
				t.Fatal("refused run contacted the host")
			}
			if _, _, err := store.GetHead(ctx, "migrations"); !errors.Is(err, ledger.ErrNotFound) {
				t.Fatalf("refused run left a record: %v", err)
			}
		})
	}
}
