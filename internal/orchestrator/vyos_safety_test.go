package orchestrator

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/shedrachokonofua/yuba/internal/config"
	"github.com/shedrachokonofua/yuba/internal/engine"
	"github.com/shedrachokonofua/yuba/internal/gitx"
	"github.com/shedrachokonofua/yuba/internal/ledger"
	"golang.org/x/crypto/ssh"
)

type fakeVyOSServer struct {
	addr    string
	port    int
	hostKey string
	caPub   string
	idPath  string
	crtPath string

	mu            sync.Mutex
	active        string
	preflightFail string
	compares      int
	preflights    int
	commits       int
	confirms      int
	saves         int
}

func startFakeVyOSServer(t *testing.T, repo string) *fakeVyOSServer {
	t.Helper()
	_, hostPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	hostSigner, err := ssh.NewSignerFromKey(hostPriv)
	if err != nil {
		t.Fatal(err)
	}
	caPubKey, caPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caSigner, err := ssh.NewSignerFromKey(caPriv)
	if err != nil {
		t.Fatal(err)
	}
	caSSHPub, err := ssh.NewPublicKey(caPubKey)
	if err != nil {
		t.Fatal(err)
	}
	userPub, userPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	userSSHPub, err := ssh.NewPublicKey(userPub)
	if err != nil {
		t.Fatal(err)
	}
	cert := &ssh.Certificate{
		Key:             userSSHPub,
		CertType:        ssh.UserCert,
		ValidPrincipals: []string{"router"},
		ValidBefore:     uint64(time.Now().Add(time.Hour).Unix()),
	}
	if err := cert.SignCert(rand.Reader, caSigner); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	pemBlock, err := ssh.MarshalPrivateKey(userPriv, "")
	if err != nil {
		t.Fatal(err)
	}
	idPath := filepath.Join(dir, "id")
	if err := os.WriteFile(idPath, pem.EncodeToMemory(pemBlock), 0o600); err != nil {
		t.Fatal(err)
	}
	crtPath := filepath.Join(dir, "id-cert.pub")
	if err := os.WriteFile(crtPath, ssh.MarshalAuthorizedKey(cert), 0o600); err != nil {
		t.Fatal(err)
	}
	caPubStr := strings.TrimSpace(string(ssh.MarshalAuthorizedKey(caSSHPub)))
	if err := os.WriteFile(filepath.Join(repo, "ca.pub"), []byte(caPubStr+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	s := &fakeVyOSServer{
		hostKey: strings.TrimSpace(string(ssh.MarshalAuthorizedKey(hostSigner.PublicKey()))),
		caPub:   caPubStr,
		idPath:  idPath,
		crtPath: crtPath,
		active:  strings.Repeat("a", 64),
	}
	checker := &ssh.CertChecker{
		IsUserAuthority: func(auth ssh.PublicKey) bool {
			return bytes.Equal(auth.Marshal(), caSSHPub.Marshal())
		},
	}
	cfg := &ssh.ServerConfig{
		PublicKeyCallback: func(c ssh.ConnMetadata, pub ssh.PublicKey) (*ssh.Permissions, error) {
			return checker.Authenticate(c, pub)
		},
	}
	cfg.AddHostKey(hostSigner)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s.addr = ln.Addr().String()
	_, portStr, _ := net.SplitHostPort(s.addr)
	s.port, _ = strconv.Atoi(portStr)
	t.Cleanup(func() { _ = ln.Close() })

	go func() {
		for {
			raw, err := ln.Accept()
			if err != nil {
				return
			}
			go s.serveConn(raw, cfg)
		}
	}()
	return s
}

func (s *fakeVyOSServer) serveConn(raw net.Conn, cfg *ssh.ServerConfig) {
	conn, chans, reqs, err := ssh.NewServerConn(raw, cfg)
	if err != nil {
		return
	}
	defer conn.Close()
	go ssh.DiscardRequests(reqs)
	for newChan := range chans {
		if newChan.ChannelType() != "session" {
			_ = newChan.Reject(ssh.UnknownChannelType, "unsupported")
			continue
		}
		ch, requests, err := newChan.Accept()
		if err != nil {
			return
		}
		go func() {
			defer ch.Close()
			for req := range requests {
				if req.Type != "exec" {
					if req.WantReply {
						_ = req.Reply(false, nil)
					}
					continue
				}
				var payload struct{ Cmd string }
				_ = ssh.Unmarshal(req.Payload, &payload)
				if req.WantReply {
					_ = req.Reply(true, nil)
				}
				if strings.HasPrefix(payload.Cmd, "printf yuba-ca-ok") {
					_, _ = ch.Write([]byte("yuba-ca-ok"))
					_, _ = ch.SendRequest("exit-status", false, ssh.Marshal(struct{ Status uint32 }{0}))
					return
				}
				s.serveTxn(ch)
				_, _ = ch.SendRequest("exit-status", false, ssh.Marshal(struct{ Status uint32 }{0}))
				return
			}
		}()
	}
}

func (s *fakeVyOSServer) serveTxn(ch ssh.Channel) {
	br := bufio.NewReader(ch)
	if _, err := br.ReadString('\n'); err != nil { // discard base64 native script
		return
	}
	dec := json.NewDecoder(br)
	enc := json.NewEncoder(ch)
	var req struct {
		Commands []string `json:"commands"`
	}
	if err := dec.Decode(&req); err != nil {
		return
	}
	sum := sha256.Sum256([]byte(strings.Join(req.Commands, "\n")))
	cand := hex.EncodeToString(sum[:])

	s.mu.Lock()
	s.compares++
	active := s.active
	preflightFail := s.preflightFail
	s.mu.Unlock()

	var diff []string
	if cand != active {
		diff = []string{"set system host-name test"}
	}
	_ = enc.Encode(map[string]any{
		"step": "compare", "active": active, "candidate": cand, "diff": diff, "containers": false,
	})
	for {
		var step string
		if err := dec.Decode(&step); err != nil {
			return
		}
		s.mu.Lock()
		switch step {
		case "discard":
			s.mu.Unlock()
			_ = enc.Encode(map[string]any{"step": "discard"})
			return
		case "preflight":
			s.preflights++
			fail := preflightFail
			s.mu.Unlock()
			if fail != "" {
				_ = enc.Encode(map[string]any{"step": fail})
				return
			}
			_ = enc.Encode(map[string]any{"step": "preflight"})
		case "commit":
			s.commits++
			s.mu.Unlock()
			_ = enc.Encode(map[string]any{"step": "commit"})
		case "confirm":
			s.confirms++
			s.mu.Unlock()
			_ = enc.Encode(map[string]any{"step": "confirm"})
		case "save":
			s.saves++
			s.active = cand
			s.mu.Unlock()
			_ = enc.Encode(map[string]any{"step": "save"})
		case "trust", "readback":
			s.mu.Unlock()
			_ = enc.Encode(map[string]any{"step": step})
			if step == "readback" {
				return
			}
		default:
			s.mu.Unlock()
			_ = enc.Encode(map[string]any{"step": "failure"})
			return
		}
	}
}

func (s *fakeVyOSServer) counts() (compares, preflights, commits, confirms, saves int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.compares, s.preflights, s.commits, s.confirms, s.saves
}

func setupVyOSOrchTest(t *testing.T) (repo string, srv *fakeVyOSServer, store *ledger.MemoryStore, makeOrch func() *Orchestrator, setProbe func(bool)) {
	t.Helper()
	binDir := t.TempDir()
	fakeTofu := `#!/bin/sh
set -eu
cmd="$1"; shift
case "$cmd" in
  version) echo '{"terraform_version":"1.11.0"}' ;;
  plan)
    for a in "$@"; do case "$a" in -out=*) echo "PLAN" > "${a#-out=}" ;; esac; done
    ;;
  show)
    echo '{"resource_changes":[{"address":"null_resource.ok","type":"null_resource","change":{"actions":["update"]}}]}'
    ;;
  apply)
    echo '{"type":"apply_complete","hook":{"resource":{"addr":"null_resource.ok"}}}'
    ;;
esac
`
	if err := os.WriteFile(filepath.Join(binDir, "tofu"), []byte(fakeTofu), 0o755); err != nil {
		t.Fatal(err)
	}
	probeFlag := filepath.Join(binDir, "probe-ok")
	probeScript := "#!/bin/sh\ntest -f '" + probeFlag + "'\n"
	probePath := filepath.Join(binDir, "vyos-probe")
	if err := os.WriteFile(probePath, []byte(probeScript), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	setProbe = func(ok bool) {
		if ok {
			_ = os.WriteFile(probeFlag, []byte("ok"), 0o644)
		} else {
			_ = os.Remove(probeFlag)
		}
	}

	bare := t.TempDir()
	repo = t.TempDir()
	gitCmd(t, bare, "init", "--bare", "-b", "main")
	gitCmd(t, repo, "init", "-b", "main")
	gitCmd(t, repo, "remote", "add", "origin", bare)
	if err := os.MkdirAll(filepath.Join(repo, "router"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(repo, "tofu/other"), 0o755); err != nil {
		t.Fatal(err)
	}
	srv = startFakeVyOSServer(t, repo)
	t.Setenv("YUBA_VYOS_IDENTITY", srv.idPath)
	t.Setenv("YUBA_VYOS_CERTIFICATE", srv.crtPath)
	t.Setenv("YUBA_VYOS_HOST_KEY", srv.hostKey)
	t.Setenv("SSH_CA_PUBKEY", "")
	t.Setenv("YUBA_ACTOR_KIND", "ci")

	renderPath := filepath.Join(repo, "router/config.json")
	if err := os.WriteFile(renderPath, []byte(`{"commands":["set system host-name bad"]}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "tofu/other/main.tf"), []byte("# v1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	gitCmd(t, repo, "add", ".")
	gitCmd(t, repo, "commit", "-m", "v1")
	gitCmd(t, repo, "push", "-u", "origin", "main")

	store = ledger.NewMemoryStore()
	makeOrch = func() *Orchestrator {
		return &Orchestrator{
			Store: store,
			Repo:  gitx.Open(repo),
			Cfg: &config.Config{
				Version: 1, RepoID: "homelab", RepoRoot: repo,
				Ledger: config.LedgerConfig{Backend: "s3", Bucket: "b"},
				Git:    config.GitConfig{Remote: "origin", Mainline: "main", WIP: config.WIPConfig{RefPrefix: "refs/yuba/wip/"}},
				Stacks: map[string]config.StackConfig{
					"router": {
						Engine: "vyos", ApplyEnabled: true, Run: "local",
						Watch: []string{"router/**"},
						VyOS: &config.VyOS{
							Address: "router@127.0.0.1",
							Port:    srv.port,
							UserCA:  "ca.pub",
							Render:  []string{"cat", renderPath},
							Probe:   []string{probePath},
						},
					},
					"other": {
						Engine: "tofu", ApplyEnabled: true, Run: "local",
						Dir: "tofu/other", Watch: []string{"tofu/other/**"},
					},
				},
			},
		}
	}
	return repo, srv, store, makeOrch, setProbe
}

func TestVyOSFailedProbePausesAutoRetryUntilConfigChangesOrExplicitRun(t *testing.T) {
	ctx := context.Background()
	repo, srv, store, makeOrch, setProbe := setupVyOSOrchTest(t)
	setProbe(false)
	c1 := gitCmd(t, repo, "rev-parse", "HEAD")

	// 1. Failing probe on c1 records recovery debt, LastAttemptedSHA and FailedPlanSHA256.
	err := makeOrch().RunStacks(ctx, nil, Options{Mode: engine.ModePatch, Changed: true, ForceLocal: true, AutoApprove: true, Out: &bytes.Buffer{}})
	if err == nil {
		t.Fatal("expected probe failure")
	}
	h, _, err := store.GetHead(ctx, "router")
	if err != nil {
		t.Fatal(err)
	}
	if h.Intent != nil || h.RecoveryDebt == "" || h.LastAttemptedSHA != c1 || h.FailedPlanSHA256 == "" || h.ConvergedSHA() != "" {
		t.Fatalf("unexpected head after failed probe: %+v", h)
	}
	_, _, commits1, _, _ := srv.counts()
	if commits1 != 1 {
		t.Fatalf("expected 1 commit, got %d", commits1)
	}

	// 2. Re-running --changed at the exact same commit must NOT retry router.
	var out bytes.Buffer
	if err := makeOrch().RunStacks(ctx, nil, Options{Mode: engine.ModePatch, Changed: true, ForceLocal: true, AutoApprove: true, Out: &out}); err != nil {
		t.Fatalf("re-run --changed on paused router should succeed cleanly, got: %v\n%s", err, out.String())
	}
	compares2, _, commits2, _, _ := srv.counts()
	if compares2 != 2 || commits2 != 1 {
		t.Fatalf("router was re-contacted or retried on same commit: compares=%d commits=%d\n%s", compares2, commits2, out.String())
	}

	// 3. Unrelated merge to main must apply `other` and NOT retry `router`.
	if err := os.WriteFile(filepath.Join(repo, "tofu/other/main.tf"), []byte("# v2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	gitCmd(t, repo, "commit", "-am", "unrelated other change")
	gitCmd(t, repo, "push", "origin", "main")
	c2 := gitCmd(t, repo, "rev-parse", "HEAD")

	out.Reset()
	if err := makeOrch().RunStacks(ctx, nil, Options{Mode: engine.ModePatch, Changed: true, ForceLocal: true, AutoApprove: true, Out: &out}); err != nil {
		t.Fatalf("unrelated merge failed because of paused router: %v\n%s", err, out.String())
	}
	compares3, _, commits3, _, _ := srv.counts()
	if compares3 != 2 || commits3 != 1 {
		t.Fatalf("router was retried on unrelated merge: compares=%d commits=%d", compares3, commits3)
	}
	oh, _, _ := store.GetHead(ctx, "other")
	if oh.ConvergedSHA() != c2 {
		t.Fatalf("other did not converge at %s: %+v", c2, oh)
	}

	// 4. Touching router/ without changing the rendered config must still skip before commit.
	if err := os.WriteFile(filepath.Join(repo, "router/README.md"), []byte("docs\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	gitCmd(t, repo, "add", ".")
	gitCmd(t, repo, "commit", "-m", "router docs only")
	gitCmd(t, repo, "push", "origin", "main")

	out.Reset()
	if err := makeOrch().RunStacks(ctx, nil, Options{Mode: engine.ModePatch, Changed: true, ForceLocal: true, AutoApprove: true, Out: &out}); err != nil {
		t.Fatalf("docs-only router commit should skip cleanly: %v\n%s", err, out.String())
	}
	_, _, commits4, _, _ := srv.counts()
	if commits4 != 1 || !strings.Contains(out.String(), "matches previous failed apply") {
		t.Fatalf("docs-only commit retried same failing plan: commits=%d out=%s", commits4, out.String())
	}

	// 5. Explicit `yuba apply router` (without --changed) bypasses the pause and runs.
	setProbe(true)
	if err := makeOrch().RunStacks(ctx, []string{"router"}, Options{Mode: engine.ModePatch, ForceLocal: true, AutoApprove: true, Out: &bytes.Buffer{}}); err != nil {
		t.Fatalf("explicit run failed: %v", err)
	}
	_, _, commits5, confirms5, saves5 := srv.counts()
	if commits5 != 2 || confirms5 != 1 || saves5 != 1 {
		t.Fatalf("explicit run did not apply: commits=%d confirms=%d saves=%d", commits5, confirms5, saves5)
	}
	h, _, _ = store.GetHead(ctx, "router")
	if h.RecoveryDebt != "" || h.FailedPlanSHA256 != "" {
		t.Fatalf("successful run did not clear pause state: %+v", h)
	}

	// 6. A new failing config followed by a changed config resumes automatically.
	setProbe(false)
	if err := os.WriteFile(filepath.Join(repo, "router/config.json"), []byte(`{"commands":["set system host-name bad2"]}`), 0o644); err != nil {
		t.Fatal(err)
	}
	gitCmd(t, repo, "commit", "-am", "bad2")
	gitCmd(t, repo, "push", "origin", "main")
	if err := makeOrch().RunStacks(ctx, nil, Options{Mode: engine.ModePatch, Changed: true, ForceLocal: true, AutoApprove: true, Out: &bytes.Buffer{}}); err == nil {
		t.Fatal("expected second probe failure")
	}
	setProbe(true)
	if err := os.WriteFile(filepath.Join(repo, "router/config.json"), []byte(`{"commands":["set system host-name good"]}`), 0o644); err != nil {
		t.Fatal(err)
	}
	gitCmd(t, repo, "commit", "-am", "fix router")
	gitCmd(t, repo, "push", "origin", "main")
	c5 := gitCmd(t, repo, "rev-parse", "HEAD")
	if err := makeOrch().RunStacks(ctx, nil, Options{Mode: engine.ModePatch, Changed: true, ForceLocal: true, AutoApprove: true, Out: &bytes.Buffer{}}); err != nil {
		t.Fatalf("changed config should resume and converge: %v", err)
	}
	h, _, _ = store.GetHead(ctx, "router")
	if h.ConvergedSHA() != c5 || h.RecoveryDebt != "" || h.FailedPlanSHA256 != "" {
		t.Fatalf("expected clean convergence at %s, got %+v", c5, h)
	}
}

func TestVyOSPreflightMissingImageAndHostKeyDoNotLockStack(t *testing.T) {
	ctx := context.Background()

	t.Run("missing image returns deferred preflight without unknown or debt", func(t *testing.T) {
		repo, srv, store, makeOrch, _ := setupVyOSOrchTest(t)
		srv.mu.Lock()
		srv.preflightFail = "image_missing"
		srv.mu.Unlock()
		c1 := gitCmd(t, repo, "rev-parse", "HEAD")

		var out bytes.Buffer
		err := makeOrch().RunStacks(ctx, nil, Options{Mode: engine.ModePatch, Changed: true, ForceLocal: true, AutoApprove: true, Out: &out})
		if !errors.Is(err, engine.ErrPreflightBlocked) || errors.Is(err, engine.ErrOutcomeUnknown) {
			t.Fatalf("expected ErrPreflightBlocked (not unknown), got: %v\n%s", err, out.String())
		}
		_, preflights, commits, _, _ := srv.counts()
		if preflights != 1 || commits != 0 {
			t.Fatalf("expected 1 preflight and 0 commits, got preflights=%d commits=%d", preflights, commits)
		}
		h, _, err := store.GetHead(ctx, "router")
		if err != nil {
			t.Fatal(err)
		}
		if h.Intent != nil || h.RecoveryDebt != "" || h.LastAttemptedSHA != "" || h.FailedPlanSHA256 != "" {
			t.Fatalf("missing image polluted router ledger head: %+v", h)
		}
		rec, err := store.GetRunRecord(ctx, "router", h.LastRunID)
		if err != nil {
			t.Fatal(err)
		}
		if rec.Outcome != "deferred" || rec.Reason != "preflight_blocked" {
			t.Fatalf("unexpected run record: outcome=%q reason=%q", rec.Outcome, rec.Reason)
		}
		for _, r := range rec.Receipts {
			if r.Outcome == "unknown" {
				t.Fatalf("unexpected unknown receipt on preflight refusal: %+v", rec.Receipts)
			}
		}
		// Unrelated stack in the same --changed run must still apply.
		oh, _, err := store.GetHead(ctx, "other")
		if err != nil || oh.ConvergedSHA() != c1 {
			t.Fatalf("other stack did not apply alongside preflight-blocked router: head=%+v err=%v", oh, err)
		}
	})

	t.Run("missing host_key returns deferred preflight without touching ledger", func(t *testing.T) {
		_, srv, store, makeOrch, _ := setupVyOSOrchTest(t)
		t.Setenv("YUBA_VYOS_HOST_KEY", "")
		err := makeOrch().RunStacks(ctx, []string{"router"}, Options{Mode: engine.ModePatch, ForceLocal: true, AutoApprove: true, Out: &bytes.Buffer{}})
		if !errors.Is(err, engine.ErrPreflightBlocked) || errors.Is(err, engine.ErrOutcomeUnknown) {
			t.Fatalf("expected ErrPreflightBlocked (not unknown), got: %v", err)
		}
		if _, _, commits, _, _ := srv.counts(); commits != 0 {
			t.Fatalf("expected 0 commits, got %d", commits)
		}
		if _, _, err := store.GetHead(ctx, "router"); !errors.Is(err, ledger.ErrNotFound) {
			t.Fatalf("missing host_key should not create ledger head, got: %v", err)
		}
	})
}

func TestVyOSSelectFailsClosedOnShallowCloneAfterFailure(t *testing.T) {
	ctx := context.Background()
	repo := t.TempDir()
	gitCmd(t, repo, "init", "-b", "main")
	gitCmd(t, repo, "commit", "--allow-empty", "-m", "v1")

	store := ledger.NewMemoryStore()
	if _, err := store.PutHeadCAS(ctx, "router", &ledger.Head{
		Stack:            "router",
		Engine:           "vyos",
		LastAttemptedSHA: strings.Repeat("0", 40), // missing locally (shallow clone)
		RecoveryDebt:     "apply failed at 00000000 (run r_old)",
	}, ""); err != nil {
		t.Fatal(err)
	}
	o := &Orchestrator{
		Store: store,
		Repo:  gitx.Open(repo),
		Cfg: &config.Config{
			Version: 1, RepoID: "homelab", RepoRoot: repo,
			Ledger: config.LedgerConfig{Backend: "s3", Bucket: "b"},
			Git:    config.GitConfig{Remote: "origin", Mainline: "main"},
			Stacks: map[string]config.StackConfig{
				"router": {Engine: "vyos", Watch: []string{"router/**"}},
			},
		},
	}
	sel, err := o.SelectChangedStacks(ctx, []string{"router"}, false, &bytes.Buffer{})
	if err != nil {
		t.Fatal(err)
	}
	if len(sel) != 0 {
		t.Fatalf("expected shallow clone to fail closed and skip paused vyos stack, got: %v", sel)
	}
}
