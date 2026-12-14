package runner

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/shedrachokonofua/yuba/internal/config"
	"github.com/shedrachokonofua/yuba/internal/creds"
	"github.com/shedrachokonofua/yuba/internal/engine"
	"github.com/shedrachokonofua/yuba/internal/ledger"
)

type fakeExecutor struct {
	sawPlanCred  string
	sawApplyCred string
}

func (f *fakeExecutor) RunPlan(_ context.Context, req *SubmitMsg, out io.Writer) (*engine.PlanArtifact, *engine.PlanSummary, []engine.GateViolation, error) {
	if req.PlanCreds != nil {
		f.sawPlanCred = req.PlanCreds.Env["PHASE_TOKEN"]
	}
	_, _ = io.WriteString(out, "planning...\n")
	return &engine.PlanArtifact{SHA256: "deadbeef1234"}, &engine.PlanSummary{
		Change:     1,
		PlanSHA256: "deadbeef1234",
		Changes:    []ledger.RedactedChange{{Address: "helm_release.api", Actions: []string{"update"}}},
	}, nil, nil
}

func (f *fakeExecutor) RunApply(_ context.Context, _ *SubmitMsg, _ *engine.PlanArtifact, applyCreds *creds.Payload, out io.Writer) (*engine.ApplyResult, error) {
	if applyCreds != nil {
		f.sawApplyCred = applyCreds.Env["PHASE_TOKEN"]
	}
	_, _ = io.WriteString(out, "applying...\ndone!\n")
	return &engine.ApplyResult{AppliedAddrs: []string{"helm_release.api"}}, nil
}

func dialSupervisor(t *testing.T, sock string) net.Conn {
	t.Helper()
	var conn net.Conn
	var err error
	for i := 0; i < 40; i++ {
		conn, err = net.Dial("unix", sock)
		if err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("dial %s: %v", sock, err)
	}
	if err := WriteFrame(conn, FrameHello, HelloMsg{Proto: ProtocolVersion}); err != nil {
		t.Fatal(err)
	}
	if typ, _, err := ReadFrame(conn); err != nil || typ != FrameHello {
		t.Fatalf("hello failed: typ=%d err=%v", typ, err)
	}
	return conn
}

func TestSupervisorPhaseSplitCredsAndByteExactReconnect(t *testing.T) {
	tmp := t.TempDir()
	sock := filepath.Join(tmp, "control.sock")
	logPath := filepath.Join(tmp, "output.log")
	exec := &fakeExecutor{}
	sup := NewSupervisor("r_test1", sock, logPath, exec)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = sup.Serve(ctx) }()

	// 1. Submit with PLAN-only credentials.
	c1 := dialSupervisor(t, sock)
	defer c1.Close()
	if err := WriteFrame(c1, FrameSubmit, SubmitMsg{
		RunID:       "r_test1",
		Stack:       "apps",
		Mode:        engine.ModePatch,
		Actor:       ledger.Actor{User: "alice", Host: "mbp-1"},
		PlanCreds:   &creds.Payload{Env: map[string]string{"PHASE_TOKEN": "plan-ro"}},
		ApprovalTTL: 5 * time.Second,
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := ReadFrame(c1); err != nil {
		t.Fatal(err)
	}

	// Wait until AWAITING.
	var st StatusMsg
	for i := 0; i < 50; i++ {
		_ = WriteFrame(c1, FrameStatus, StatusMsg{RunID: "r_test1"})
		_, body, _ := ReadFrame(c1)
		_ = json.Unmarshal(body, &st)
		if st.State == StateAwaiting {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if st.State != StateAwaiting {
		t.Fatalf("expected AWAITING, got %s", st.State)
	}

	// Verify PLAN creds were scrubbed from supervisor memory!
	sup.mu.Lock()
	if sup.submitReq.PlanCreds != nil {
		t.Fatal("PlanCreds were NOT dropped on entering AWAITING")
	}
	sup.mu.Unlock()

	// 1b. Attach while AWAITING must return Summary + Status (with LogOffset) rather than hanging!
	cAwait := dialSupervisor(t, sock)
	defer cAwait.Close()
	_ = WriteFrame(cAwait, FrameAttach, AttachMsg{RunID: "r_test1", Offset: 0})
	var awaitSt StatusMsg
	var gotSummary bool
	for {
		ft, fb, err := ReadFrame(cAwait)
		if err != nil {
			t.Fatalf("await attach read: %v", err)
		}
		if ft == FrameSummary {
			gotSummary = true
		}
		if ft == FrameStatus {
			_ = json.Unmarshal(fb, &awaitSt)
			break
		}
	}
	if !gotSummary || awaitSt.State != StateAwaiting || awaitSt.LogOffset != 12 {
		t.Fatalf("expected Summary + AWAITING(LogOffset=12), got summary=%v st=%+v", gotSummary, awaitSt)
	}

	// 2. Wrong plan_sha MUST be rejected (TOCTOU guard).
	_ = WriteFrame(c1, FrameApprove, ApproveMsg{
		RunID:      "r_test1",
		PlanSHA256: "wrong-hash",
		Actor:      ledger.Actor{User: "alice"},
	})
	if typ, _, _ := ReadFrame(c1); typ != FrameError {
		t.Fatalf("expected FrameError for wrong plan hash, got %d", typ)
	}

	// 3. Matching approval mints & sends APPLY credentials.
	_ = WriteFrame(c1, FrameApprove, ApproveMsg{
		RunID:      "r_test1",
		PlanSHA256: "deadbeef1234",
		Actor:      ledger.Actor{User: "alice", KeyID: "alice@acme"},
		ApplyCreds: &creds.Payload{Env: map[string]string{"PHASE_TOKEN": "apply-rw"}},
	})
	if typ, _, err := ReadFrame(c1); err != nil || typ != FrameStatus {
		t.Fatalf("approve failed: typ=%d err=%v", typ, err)
	}

	// 4. Duplicate approval MUST be rejected with owner attribution.
	_ = WriteFrame(c1, FrameApprove, ApproveMsg{
		RunID:      "r_test1",
		PlanSHA256: "deadbeef1234",
		Actor:      ledger.Actor{User: "bob"},
	})
	typ, body, _ := ReadFrame(c1)
	if typ != FrameError || !strings.Contains(string(body), "alice@acme") {
		t.Fatalf("expected duplicate approval error citing alice@acme, got typ=%d body=%s", typ, string(body))
	}

	// 5. Simulate second laptop re-attaching byte-exact from awaitSt.LogOffset ("applying...\ndone!\n").
	c2 := dialSupervisor(t, sock)
	defer c2.Close()
	_ = WriteFrame(c2, FrameAttach, AttachMsg{RunID: "r_test1", Offset: awaitSt.LogOffset})
	var got bytes.Buffer
	for {
		ft, fb, err := ReadFrame(c2)
		if err != nil {
			t.Fatalf("attach read: %v", err)
		}
		if ft == FrameOutput {
			var o OutputMsg
			_ = json.Unmarshal(fb, &o)
			got.Write(o.Data)
		}
		if ft == FrameStatus {
			break
		}
	}
	if exec.sawPlanCred != "plan-ro" || exec.sawApplyCred != "apply-rw" {
		t.Fatalf("phase-split creds mismatch: plan=%q apply=%q", exec.sawPlanCred, exec.sawApplyCred)
	}
	if got.String() != "applying...\ndone!\n" {
		t.Fatalf("byte-exact reconnect mismatch: got %q", got.String())
	}
}

// TestHelperRunnerProcess acts as a pipe-connected SSH/runner subprocess for SSHClient tests.
func TestHelperRunnerProcess(t *testing.T) {
	if os.Getenv("GO_WANT_YUBA_RUNNER_HELPER") != "1" {
		return
	}
	mode := os.Getenv("YUBA_HELPER_MODE")
	switch mode {
	case "bridge":
		proto, _ := strconv.Atoi(os.Getenv("YUBA_HELPER_PROTO"))
		cfg := BridgeConfig{
			ProtoVersion:   proto,
			RunnerVersion:  os.Getenv("YUBA_HELPER_VERSION"),
			ControlSockDir: os.Getenv("YUBA_HELPER_SOCK_DIR"),
		}
		if err := ServeSSHBridgeWithConfig(context.Background(), os.Stdin, os.Stdout, cfg); err != nil {
			fmt.Fprintf(os.Stderr, "yuba: %v\n", err)
			os.Exit(1)
		}
		os.Exit(0)

	case "legacy-bridge":
		// Simulates a pre-fix runner (ProtocolVersion=1, no Version field, generic mismatch message).
		typ, body, err := ReadFrame(os.Stdin)
		if err != nil {
			fmt.Fprintf(os.Stderr, "yuba: %v\n", err)
			os.Exit(1)
		}
		if typ != FrameHello {
			_ = WriteFrame(os.Stdout, FrameError, ErrorMsg{Code: "expected_hello", Message: "first frame must be hello"})
			os.Exit(0)
		}
		var h struct {
			Proto int    `json:"proto"`
			Role  string `json:"role,omitempty"`
		}
		if err := json.Unmarshal(body, &h); err != nil || h.Proto != 1 {
			_ = WriteFrame(os.Stdout, FrameError, ErrorMsg{Code: "proto_mismatch", Message: "unsupported protocol version"})
			os.Exit(0)
		}
		_ = WriteFrame(os.Stdout, FrameHello, map[string]any{"proto": 1, "role": "ssh-bridge"})
		// Respond to a single FrameStatus so client.Status succeeds cleanly.
		ft, _, rerr := ReadFrame(os.Stdin)
		if rerr == nil && ft == FrameStatus {
			_ = WriteFrame(os.Stdout, FrameStatus, StatusMsg{RunID: "r_legacy", State: StateSucceeded})
		}
		os.Exit(0)

	case "mismatched-hello":
		_, _, err := ReadFrame(os.Stdin)
		if err != nil {
			os.Exit(1)
		}
		_ = WriteFrame(os.Stdout, FrameHello, HelloMsg{Proto: 2, Role: "ssh-bridge", Version: "v2.0-runner"})
		os.Exit(0)

	case "ssh-fail-stderr":
		fmt.Fprintln(os.Stderr, os.Getenv("YUBA_HELPER_STDERR"))
		os.Exit(255)

	case "runner-exit-eof-stderr":
		fmt.Fprintln(os.Stderr, os.Getenv("YUBA_HELPER_STDERR"))
		os.Exit(1)

	case "drop-after-hello":
		_, _, err := ReadFrame(os.Stdin)
		if err != nil {
			os.Exit(1)
		}
		_ = WriteFrame(os.Stdout, FrameHello, HelloMsg{Proto: ProtocolVersion, Role: "ssh-bridge", Version: "v1.0-runner"})
		_, _, _ = ReadFrame(os.Stdin)
		fmt.Fprintln(os.Stderr, "yuba: runner connection lost mid-call")
		os.Exit(1)

	case "exit-with-held-stderr":
		if msg := os.Getenv("YUBA_HELPER_STDERR"); msg != "" {
			fmt.Fprintln(os.Stderr, msg)
		}
		// Spawn a detached child that inherits ONLY stderr (like an ssh ProxyCommand helper)
		// and keeps it open long after this parent process exits.
		child := exec.Command(os.Args[0], "-test.run=^TestHelperRunnerProcess$")
		child.Env = append(os.Environ(),
			"GO_WANT_YUBA_RUNNER_HELPER=1",
			"YUBA_HELPER_MODE=hold-stderr",
		)
		child.Stdin = nil
		child.Stdout = nil
		child.Stderr = os.Stderr
		if err := child.Start(); err != nil {
			fmt.Fprintf(os.Stderr, "spawn hold-stderr failed: %v\n", err)
			os.Exit(2)
		}
		if pidFile := os.Getenv("YUBA_HELPER_PID_FILE"); pidFile != "" {
			_ = os.WriteFile(pidFile, []byte(strconv.Itoa(child.Process.Pid)), 0o600)
		}
		code := 255
		if raw := os.Getenv("YUBA_HELPER_EXIT"); raw != "" {
			if n, err := strconv.Atoi(raw); err == nil {
				code = n
			}
		}
		os.Exit(code)

	case "hold-stderr":
		time.Sleep(30 * time.Second)
		os.Exit(0)

	default:
		fmt.Fprintf(os.Stderr, "unknown helper mode %q\n", mode)
		os.Exit(2)
	}
}

func helperCommandFactory(t *testing.T, mode string, extraEnv ...string) func(ctx context.Context, args []string) *exec.Cmd {
	t.Helper()
	return func(ctx context.Context, _ []string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestHelperRunnerProcess$")
		env := append(os.Environ(),
			"GO_WANT_YUBA_RUNNER_HELPER=1",
			"YUBA_HELPER_MODE="+mode,
		)
		env = append(env, extraEnv...)
		cmd.Env = env
		return cmd
	}
}

func TestValidateTarget(t *testing.T) {
	tests := []struct {
		name    string
		ssh     string
		wantErr string
	}{
		{name: "valid_ip", ssh: "yuba@192.168.2.241"},
		{name: "valid_alias", ssh: "yuba-runner"},
		{name: "empty", ssh: "", wantErr: "empty"},
		{name: "unexpanded_env", ssh: "yuba@${YUBA_RUNNER_MANAGEMENT_STACK_HOST}", wantErr: "YUBA_RUNNER_MANAGEMENT_STACK_HOST"},
		{name: "multiple_unexpanded", ssh: "${YUBA_USER}@${YUBA_HOST}", wantErr: "YUBA_USER, YUBA_HOST"},
		{name: "empty_host_after_at", ssh: "yuba@", wantErr: "missing a hostname"},
		{name: "empty_user_before_at", ssh: "@192.168.2.241", wantErr: "missing a username"},
		{name: "whitespace", ssh: "yuba@192.168.2.241 extra", wantErr: "whitespace"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateTarget(config.Runner{SSH: tc.ssh})
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error for %q: %v", tc.ssh, err)
				}
				return
			}
			if err == nil {
				t.Fatalf("expected error containing %q for %q, got nil", tc.wantErr, tc.ssh)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("expected error containing %q, got: %v", tc.wantErr, err)
			}
		})
	}
}

func TestSSHClientAgainstBridgeAndSupervisor(t *testing.T) {
	sockBase, err := os.MkdirTemp("/tmp", "yuba-e2e-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockBase) })
	runID := "r_pipe_e2e"
	sock := filepath.Join(sockBase, runID, "control.sock")
	logPath := filepath.Join(sockBase, runID, "output.log")

	sup := NewSupervisor(runID, sock, logPath, &fakeExecutor{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = sup.Serve(ctx) }()

	// Wait for supervisor socket to be ready.
	for i := 0; i < 40; i++ {
		if _, err := os.Stat(sock); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	client := &SSHClient{
		Target:         config.Runner{SSH: "yuba@192.168.2.241"},
		ClientVersion:  "a69e871",
		CommandFactory: helperCommandFactory(t, "bridge", "YUBA_HELPER_VERSION=4e17744", "YUBA_HELPER_SOCK_DIR="+sockBase),
	}
	st, err := client.Status(ctx, runID)
	if err != nil {
		t.Fatalf("client.Status over pipe bridge failed: %v", err)
	}
	if st.RunID != runID || st.State != StatePlanning {
		t.Fatalf("unexpected status: %+v", st)
	}
}

func TestSSHClientVersionNegotiation(t *testing.T) {
	t.Run("client_newer_than_runner_names_both_versions", func(t *testing.T) {
		client := &SSHClient{
			Target:         config.Runner{SSH: "yuba@192.168.2.241"},
			ProtoVersion:   2,
			ClientVersion:  "v2.0-client",
			CommandFactory: helperCommandFactory(t, "bridge", "YUBA_HELPER_PROTO=1", "YUBA_HELPER_VERSION=v1.0-runner"),
		}
		_, err := client.Status(context.Background(), "r_skew")
		if err == nil {
			t.Fatal("expected proto_mismatch error")
		}
		msg := err.Error()
		for _, want := range []string{"proto_mismatch", "client proto=2", "v2.0-client", "runner proto=1", "v1.0-runner"} {
			if !strings.Contains(msg, want) {
				t.Fatalf("expected error to contain %q, got: %s", want, msg)
			}
		}
	})

	t.Run("runner_newer_than_client_names_both_versions", func(t *testing.T) {
		client := &SSHClient{
			Target:         config.Runner{SSH: "yuba@192.168.2.241"},
			ProtoVersion:   1,
			ClientVersion:  "v1.0-client",
			CommandFactory: helperCommandFactory(t, "bridge", "YUBA_HELPER_PROTO=2", "YUBA_HELPER_VERSION=v2.0-runner"),
		}
		_, err := client.Status(context.Background(), "r_skew")
		if err == nil {
			t.Fatal("expected proto_mismatch error")
		}
		msg := err.Error()
		for _, want := range []string{"proto_mismatch", "client proto=1", "v1.0-client", "runner proto=2", "v2.0-runner"} {
			if !strings.Contains(msg, want) {
				t.Fatalf("expected error to contain %q, got: %s", want, msg)
			}
		}
	})

	t.Run("server_hello_mismatched_proto_rejected_by_client", func(t *testing.T) {
		client := &SSHClient{
			Target:         config.Runner{SSH: "yuba@192.168.2.241"},
			ProtoVersion:   1,
			ClientVersion:  "v1.0-client",
			CommandFactory: helperCommandFactory(t, "mismatched-hello"),
		}
		_, err := client.Status(context.Background(), "r_skew")
		if err == nil {
			t.Fatal("expected proto_mismatch error when server replies with different proto")
		}
		msg := err.Error()
		for _, want := range []string{"proto_mismatch", "client proto=1", "v1.0-client", "runner proto=2", "v2.0-runner"} {
			if !strings.Contains(msg, want) {
				t.Fatalf("expected error to contain %q, got: %s", want, msg)
			}
		}
	})

	t.Run("legacy_runner_generic_mismatch_enriched_with_client_version", func(t *testing.T) {
		client := &SSHClient{
			Target:         config.Runner{SSH: "yuba@192.168.2.241"},
			ProtoVersion:   2,
			ClientVersion:  "v2.0-client",
			CommandFactory: helperCommandFactory(t, "legacy-bridge"),
		}
		_, err := client.Status(context.Background(), "r_skew")
		if err == nil {
			t.Fatal("expected proto_mismatch error from legacy runner")
		}
		msg := err.Error()
		for _, want := range []string{"proto_mismatch", "client proto=2", "v2.0-client"} {
			if !strings.Contains(msg, want) {
				t.Fatalf("expected error to contain %q, got: %s", want, msg)
			}
		}
	})

	t.Run("new_client_compatible_with_legacy_v1_runner", func(t *testing.T) {
		client := &SSHClient{
			Target:         config.Runner{SSH: "yuba@192.168.2.241"},
			ClientVersion:  "v0.3.0",
			CommandFactory: helperCommandFactory(t, "legacy-bridge"),
		}
		st, err := client.Status(context.Background(), "r_legacy")
		if err != nil {
			t.Fatalf("expected backwards-compatible handshake with legacy v1 runner, got: %v", err)
		}
		if st.RunID != "r_legacy" || st.State != StateSucceeded {
			t.Fatalf("unexpected status from legacy runner: %+v", st)
		}
	})

	t.Run("legacy_v1_client_compatible_with_new_runner", func(t *testing.T) {
		var in, out bytes.Buffer
		// Legacy client sends HelloMsg without Version field.
		if err := WriteFrame(&in, FrameHello, map[string]any{"proto": 1, "role": "client"}); err != nil {
			t.Fatal(err)
		}
		if err := ServeSSHBridgeWithConfig(context.Background(), &in, &out, BridgeConfig{RunnerVersion: "v0.3.0"}); err != nil {
			t.Fatalf("ServeSSHBridge failed for legacy v1 client: %v", err)
		}
		typ, body, err := ReadFrame(&out)
		if err != nil || typ != FrameHello {
			t.Fatalf("expected FrameHello, got typ=%d err=%v body=%s", typ, err, string(body))
		}
		var h HelloMsg
		if err := json.Unmarshal(body, &h); err != nil {
			t.Fatal(err)
		}
		if h.Proto != 1 || h.Version != "v0.3.0" {
			t.Fatalf("unexpected server hello: %+v", h)
		}
	})
}

func TestSSHClientReportsStderrAndExitCodeOnEOF(t *testing.T) {
	t.Run("unexpanded_env_var_caught_before_ssh", func(t *testing.T) {
		client := &SSHClient{Target: config.Runner{SSH: "yuba@${YUBA_RUNNER_MANAGEMENT_STACK_HOST}"}}
		_, err := client.Status(context.Background(), "r_test")
		if err == nil {
			t.Fatal("expected error for unexpanded env var")
		}
		if !strings.Contains(err.Error(), "YUBA_RUNNER_MANAGEMENT_STACK_HOST") {
			t.Fatalf("expected error naming unset env var, got: %v", err)
		}
	})

	t.Run("ssh_auth_failure_surfaces_stderr_and_exit_status", func(t *testing.T) {
		client := &SSHClient{
			Target:         config.Runner{SSH: "yuba@192.168.2.241"},
			CommandFactory: helperCommandFactory(t, "ssh-fail-stderr", "YUBA_HELPER_STDERR=yuba@192.168.2.241: Permission denied (publickey)."),
		}
		_, err := client.Status(context.Background(), "r_test")
		if err == nil {
			t.Fatal("expected error on ssh failure")
		}
		msg := err.Error()
		for _, want := range []string{"EOF", "exit status 255", "Permission denied (publickey)."} {
			if !strings.Contains(msg, want) {
				t.Fatalf("expected error to contain %q, got: %s", want, msg)
			}
		}
	})

	t.Run("runner_exit_before_hello_surfaces_stderr", func(t *testing.T) {
		client := &SSHClient{
			Target:         config.Runner{SSH: "yuba@192.168.2.241"},
			CommandFactory: helperCommandFactory(t, "runner-exit-eof-stderr", "YUBA_HELPER_STDERR=yuba: fatal startup error"),
		}
		_, err := client.Status(context.Background(), "r_test")
		if err == nil {
			t.Fatal("expected error on runner early exit")
		}
		msg := err.Error()
		for _, want := range []string{"EOF", "exit status 1", "fatal startup error"} {
			if !strings.Contains(msg, want) {
				t.Fatalf("expected error to contain %q, got: %s", want, msg)
			}
		}
	})

	t.Run("post_handshake_eof_surfaces_stderr", func(t *testing.T) {
		client := &SSHClient{
			Target:         config.Runner{SSH: "yuba@192.168.2.241"},
			CommandFactory: helperCommandFactory(t, "drop-after-hello"),
		}
		_, err := client.Status(context.Background(), "r_test")
		if err == nil {
			t.Fatal("expected error on mid-call drop")
		}
		msg := err.Error()
		for _, want := range []string{"EOF", "exit status 1", "runner connection lost mid-call"} {
			if !strings.Contains(msg, want) {
				t.Fatalf("expected error to contain %q, got: %s", want, msg)
			}
		}
	})
}

func TestServeSSHBridgeReportsErrorsToClient(t *testing.T) {
	t.Run("truncated_handshake_writes_frame_error", func(t *testing.T) {
		in := bytes.NewBuffer([]byte{byte(FrameHello), 0, 0})
		var out bytes.Buffer
		err := ServeSSHBridge(context.Background(), in, &out)
		if err == nil {
			t.Fatal("expected error on truncated handshake frame")
		}
		typ, body, rerr := ReadFrame(&out)
		if rerr != nil || typ != FrameError {
			t.Fatalf("expected FrameError before exit, got typ=%d err=%v body=%s", typ, rerr, string(body))
		}
		var e ErrorMsg
		if err := json.Unmarshal(body, &e); err != nil || e.Code != "handshake_failed" {
			t.Fatalf("expected handshake_failed ErrorMsg, got body=%s err=%v", string(body), err)
		}
	})

	t.Run("non_hello_first_frame_writes_frame_error_and_returns_error", func(t *testing.T) {
		var in, out bytes.Buffer
		_ = WriteFrame(&in, FrameStatus, StatusMsg{RunID: "r_1"})
		err := ServeSSHBridge(context.Background(), &in, &out)
		if err == nil {
			t.Fatal("expected error for non-hello first frame")
		}
		typ, body, rerr := ReadFrame(&out)
		if rerr != nil || typ != FrameError {
			t.Fatalf("expected FrameError, got typ=%d err=%v body=%s", typ, rerr, string(body))
		}
		var e ErrorMsg
		_ = json.Unmarshal(body, &e)
		if e.Code != "expected_hello" {
			t.Fatalf("expected expected_hello, got %+v", e)
		}
	})

	t.Run("unknown_frame_type_returns_unsupported_frame_error", func(t *testing.T) {
		var in, out bytes.Buffer
		_ = WriteFrame(&in, FrameHello, HelloMsg{Proto: ProtocolVersion, Role: "client"})
		_ = WriteFrame(&in, FrameType(99), map[string]string{"x": "y"})
		if err := ServeSSHBridge(context.Background(), &in, &out); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if typ, _, err := ReadFrame(&out); err != nil || typ != FrameHello {
			t.Fatalf("expected FrameHello, got typ=%d err=%v", typ, err)
		}
		typ, body, err := ReadFrame(&out)
		if err != nil || typ != FrameError {
			t.Fatalf("expected FrameError for unknown frame type, got typ=%d err=%v", typ, err)
		}
		var e ErrorMsg
		_ = json.Unmarshal(body, &e)
		if e.Code != "unsupported_frame" {
			t.Fatalf("expected unsupported_frame, got %+v", e)
		}
	})

	t.Run("panic_in_bridge_writes_runner_panic_frame_error", func(t *testing.T) {
		var in, out bytes.Buffer
		_ = WriteFrame(&in, FrameHello, HelloMsg{Proto: ProtocolVersion, Role: "client"})
		_ = WriteFrame(&in, FrameSubmit, SubmitMsg{RunID: "r_boom"})
		err := ServeSSHBridgeWithConfig(context.Background(), &in, &out, BridgeConfig{
			StartUnit: func(context.Context, string) error {
				panic("simulated bridge crash")
			},
		})
		if err == nil || !strings.Contains(err.Error(), "simulated bridge crash") {
			t.Fatalf("expected panic error, got: %v", err)
		}
		// Read Hello then runner_panic FrameError.
		_, _, _ = ReadFrame(&out)
		typ, body, rerr := ReadFrame(&out)
		if rerr != nil || typ != FrameError {
			t.Fatalf("expected FrameError on panic, got typ=%d err=%v body=%s", typ, rerr, string(body))
		}
		var e ErrorMsg
		_ = json.Unmarshal(body, &e)
		if e.Code != "runner_panic" || !strings.Contains(e.Message, "simulated bridge crash") {
			t.Fatalf("unexpected panic error frame: %+v", e)
		}
	})

	t.Run("supervisor_handshake_rejection_propagated_not_eof", func(t *testing.T) {
		sockBase, err := os.MkdirTemp("/tmp", "yuba-rej-*")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.RemoveAll(sockBase) })
		runID := "r_unauth"
		sockPath := filepath.Join(sockBase, runID, "control.sock")
		if err := os.MkdirAll(filepath.Dir(sockPath), 0o750); err != nil {
			t.Fatal(err)
		}
		ln, err := net.Listen("unix", sockPath)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = ln.Close() }()
		go func() {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			defer func() { _ = conn.Close() }()
			_, _, _ = ReadFrame(conn)
			_ = WriteFrame(conn, FrameError, ErrorMsg{Code: "unauthorized", Message: "peer uid 999 denied"})
		}()

		var in, out bytes.Buffer
		_ = WriteFrame(&in, FrameHello, HelloMsg{Proto: ProtocolVersion, Role: "client"})
		_ = WriteFrame(&in, FrameStatus, StatusMsg{RunID: runID})
		if err := ServeSSHBridgeWithConfig(context.Background(), &in, &out, BridgeConfig{ControlSockDir: sockBase}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		_, _, _ = ReadFrame(&out) // FrameHello
		typ, body, rerr := ReadFrame(&out)
		if rerr != nil || typ != FrameError {
			t.Fatalf("expected FrameError, got typ=%d err=%v", typ, rerr)
		}
		var e ErrorMsg
		_ = json.Unmarshal(body, &e)
		if e.Code != "proxy_failed" || !strings.Contains(e.Message, "unauthorized") || !strings.Contains(e.Message, "peer uid 999 denied") {
			t.Fatalf("expected propagated supervisor unauthorized error, got: %+v", e)
		}
	})
}

func killHelperPIDFile(t *testing.T, pidFile string) {
	t.Helper()
	t.Cleanup(func() {
		raw, err := os.ReadFile(pidFile)
		if err != nil {
			return
		}
		pid, err := strconv.Atoi(strings.TrimSpace(string(raw)))
		if err != nil || pid <= 0 {
			return
		}
		if proc, err := os.FindProcess(pid); err == nil {
			_ = proc.Kill()
		}
	})
}

func TestSSHClientCleanupDoesNotHangWhenHelperHoldsStderr(t *testing.T) {
	t.Run("ssh_exits_255_while_proxy_helper_holds_stderr_open", func(t *testing.T) {
		pidFile := filepath.Join(t.TempDir(), "holder.pid")
		killHelperPIDFile(t, pidFile)

		client := &SSHClient{
			Target: config.Runner{SSH: "yuba@192.168.2.241"},
			CommandFactory: helperCommandFactory(t, "exit-with-held-stderr",
				"YUBA_HELPER_PID_FILE="+pidFile,
				"YUBA_HELPER_EXIT=255",
				"YUBA_HELPER_STDERR=proxy helper failed: connection reset by peer",
			),
		}

		start := time.Now()
		_, err := client.Status(context.Background(), "r_held_255")
		elapsed := time.Since(start)
		if err == nil {
			t.Fatal("expected handshake error when ssh exits before hello")
		}
		if elapsed > 4*time.Second {
			t.Fatalf("cleanup hung for %v (expected WaitDelay to bound pipe drain well below 30s holder)", elapsed)
		}
		msg := err.Error()
		for _, want := range []string{"EOF", "exit status 255", "proxy helper failed: connection reset by peer"} {
			if !strings.Contains(msg, want) {
				t.Fatalf("expected error to contain %q, got: %s", want, msg)
			}
		}
	})

	t.Run("ssh_exits_0_while_proxy_helper_holds_stderr_open", func(t *testing.T) {
		pidFile := filepath.Join(t.TempDir(), "holder.pid")
		killHelperPIDFile(t, pidFile)

		client := &SSHClient{
			Target: config.Runner{SSH: "yuba@192.168.2.241"},
			CommandFactory: helperCommandFactory(t, "exit-with-held-stderr",
				"YUBA_HELPER_PID_FILE="+pidFile,
				"YUBA_HELPER_EXIT=0",
				"YUBA_HELPER_STDERR=proxy exited early",
			),
		}

		start := time.Now()
		_, err := client.Status(context.Background(), "r_held_0")
		elapsed := time.Since(start)
		if err == nil {
			t.Fatal("expected handshake error when ssh exits before hello")
		}
		if elapsed > 4*time.Second {
			t.Fatalf("cleanup hung for %v (expected WaitDelay to bound pipe drain well below 30s holder)", elapsed)
		}
		msg := err.Error()
		for _, want := range []string{"EOF", "proxy exited early"} {
			if !strings.Contains(msg, want) {
				t.Fatalf("expected error to contain %q, got: %s", want, msg)
			}
		}
	})

	t.Run("held_stderr_with_secret_returns_promptly_and_redacts", func(t *testing.T) {
		pidFile := filepath.Join(t.TempDir(), "holder.pid")
		killHelperPIDFile(t, pidFile)

		secretJWT := strings.Join([]string{
			base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT"}`)),
			base64.RawURLEncoding.EncodeToString([]byte(`{"sub":"yuba-client"}`)),
			base64.RawURLEncoding.EncodeToString([]byte("synthetic-test-signature-bytes-012345")),
		}, ".")
		client := &SSHClient{
			Target: config.Runner{SSH: "yuba@192.168.2.241"},
			CommandFactory: helperCommandFactory(t, "exit-with-held-stderr",
				"YUBA_HELPER_PID_FILE="+pidFile,
				"YUBA_HELPER_EXIT=255",
				"YUBA_HELPER_STDERR=proxy auth failed: Authorization: Bearer "+secretJWT,
			),
		}

		start := time.Now()
		_, err := client.Status(context.Background(), "r_held_secret")
		elapsed := time.Since(start)
		if err == nil {
			t.Fatal("expected handshake error")
		}
		if elapsed > 4*time.Second {
			t.Fatalf("cleanup hung for %v", elapsed)
		}
		msg := err.Error()
		if strings.Contains(msg, secretJWT) || strings.Contains(msg, "eyJhbGci") {
			t.Fatalf("secret JWT leaked into error: %s", msg)
		}
		for _, want := range []string{"proxy auth failed", "Authorization: Bearer [REDACTED]"} {
			if !strings.Contains(msg, want) {
				t.Fatalf("expected error to contain %q, got: %s", want, msg)
			}
		}
	})
}

func TestRedactStderr(t *testing.T) {
	jwt := strings.Join([]string{
		base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT"}`)),
		base64.RawURLEncoding.EncodeToString([]byte(`{"sub":"1234567890","name":"alice"}`)),
		base64.RawURLEncoding.EncodeToString([]byte("synthetic-jwt-signature-payload-987654")),
	}, ".")
	hexTok := strings.Repeat("9f86d081", 5)
	b64Padded := base64.StdEncoding.EncodeToString([]byte("synthetic-access-token-value-123456"))
	b64Std := "Ab3+Cd4/Ef5Gh6Ij7Kl8Mn9Op0Qr1St2Uv3Wx4Yz5"
	b64URL := "K7gNU3sdo-OL0wNhqoVWhr3g6s1xYv72ol_pe_Unols"
	basicUserPass := base64.StdEncoding.EncodeToString([]byte("user:pass"))
	basicAdminPass := base64.StdEncoding.EncodeToString([]byte("admin:secret"))
	ghTok := "ghp" + "_" + strings.Repeat("1a2b3c4d", 5)
	glTok := "glpat" + "-" + strings.Repeat("abcd1234", 3)
	awsKeyID := "AKIA" + "IOSFODNN7EXAMPLE"
	awsSecret := base64.StdEncoding.EncodeToString([]byte("synthetic-aws-secret-key-val-0"))
	pemBody := base64.StdEncoding.EncodeToString([]byte("synthetic-openssh-private-key-material"))

	tests := []struct {
		name        string
		in          string
		wantContain []string
		wantAbsent  []string
		wantExact   string
	}{
		{
			name:        "bearer_and_proxy_authorization_headers",
			in:          "proxy: Authorization: Bearer my-access-token-12345; Proxy-Authorization: Basic " + basicUserPass,
			wantContain: []string{"Authorization: Bearer [REDACTED]", "Proxy-Authorization: Basic [REDACTED]"},
			wantAbsent:  []string{"my-access-token-12345", basicUserPass},
		},
		{
			name:        "standalone_bearer_and_basic",
			in:          `proxy -H "Authorization: Bearer tok_val_99" failed; fallback Basic ` + basicAdminPass,
			wantContain: []string{`"Authorization: Bearer [REDACTED]"`, "Basic [REDACTED]"},
			wantAbsent:  []string{"tok_val_99", basicAdminPass},
		},
		{
			name:        "key_value_env_query_headers_and_flags",
			in:          `https://proxy.example.com/auth?access_token=tok12345&host=10.0.0.1 AWS_SECRET_ACCESS_KEY=` + awsSecret + ` password="my secret pass" key=plainsecret X-API-Key: hdrsecret --token flagsecret`,
			wantContain: []string{"access_token=[REDACTED]&host=10.0.0.1", "AWS_SECRET_ACCESS_KEY=[REDACTED]", `password="[REDACTED]"`, "key=[REDACTED]", "X-API-Key: [REDACTED]", "--token [REDACTED]"},
			wantAbsent:  []string{"tok12345", awsSecret, "my secret pass", "plainsecret", "hdrsecret", "flagsecret"},
		},
		{
			name:        "json_secret_fields",
			in:          `{"access_token": "tok_json_123", "client_secret": "sec_json_456", "user": "alice"}`,
			wantContain: []string{`"access_token": "[REDACTED]"`, `"client_secret": "[REDACTED]"`, `"user": "alice"`},
			wantAbsent:  []string{"tok_json_123", "sec_json_456"},
		},
		{
			name:        "url_userinfo_credentials",
			in:          "connect https://alice:s3cr3tpass@proxy.internal:8443/tunnel failed",
			wantContain: []string{"https://alice:[REDACTED]@proxy.internal:8443/tunnel"},
			wantAbsent:  []string{"s3cr3tpass"},
		},
		{
			name:        "bare_jwt",
			in:          "proxy rejected token " + jwt + " (expired)",
			wantContain: []string{"proxy rejected token [REDACTED] (expired)"},
			wantAbsent:  []string{"eyJhbGci", jwt},
		},
		{
			name:        "provider_prefixes",
			in:          "failed using " + ghTok + " and " + awsKeyID + " and " + glTok,
			wantContain: []string{"failed using [REDACTED] and [REDACTED] and [REDACTED]"},
			wantAbsent:  []string{ghTok, awsKeyID, glTok},
		},
		{
			name:        "pem_private_key",
			in:          "bad key:\n-----BEGIN OPENSSH PRIVATE KEY-----\n" + pemBody + "\n-----END OPENSSH PRIVATE KEY-----\ndone",
			wantContain: []string{"bad key:\n[REDACTED]\ndone"},
			wantAbsent:  []string{"BEGIN OPENSSH PRIVATE KEY", pemBody},
		},
		{
			name:        "long_hex_and_0x_hex",
			in:          "digest " + hexTok + " and 0xdeadbeefcafebabedeadbeefcafebabe failed",
			wantContain: []string{"digest [REDACTED] and [REDACTED] failed"},
			wantAbsent:  []string{hexTok, "deadbeefcafebabedeadbeefcafebabe"},
		},
		{
			name:        "long_base64_and_base64url",
			in:          "vals " + b64Padded + " " + b64Std + " " + b64URL + " path /sessions/" + b64URL + "/connect",
			wantContain: []string{"vals [REDACTED] [REDACTED] [REDACTED] path /sessions/[REDACTED]/connect"},
			wantAbsent:  []string{b64Padded, b64Std, b64URL},
		},
		{
			name:      "preserves_normal_ssh_and_runner_diagnostics",
			in:        "yuba@192.168.2.241: Permission denied (publickey). Basic authentication failed. Host key verification failed.",
			wantExact: "yuba@192.168.2.241: Permission denied (publickey). Basic authentication failed. Host key verification failed.",
		},
		{
			name:      "preserves_unix_and_nix_paths_and_env_names",
			in:        `dial unix /run/yuba-run/r_probe_readonly/control.sock; Load key "/Users/alice/.ssh/id_ed25519": bad permissions; /nix/store/gkmln4m86jndva889dxrqicsr9nc6g62-yuba-0.2.4/bin/yuba; YUBA_RUNNER_MANAGEMENT_STACK_HOST`,
			wantExact: `dial unix /run/yuba-run/r_probe_readonly/control.sock; Load key "/Users/alice/.ssh/id_ed25519": bad permissions; /nix/store/gkmln4m86jndva889dxrqicsr9nc6g62-yuba-0.2.4/bin/yuba; YUBA_RUNNER_MANAGEMENT_STACK_HOST`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := redactStderr(tc.in)
			if tc.wantExact != "" && got != tc.wantExact {
				t.Fatalf("redactStderr mismatch:\n got: %q\nwant: %q", got, tc.wantExact)
			}
			for _, want := range tc.wantContain {
				if !strings.Contains(got, want) {
					t.Fatalf("expected redacted output to contain %q, got: %q", want, got)
				}
			}
			for _, absent := range tc.wantAbsent {
				if strings.Contains(got, absent) {
					t.Fatalf("secret %q leaked in redacted output: %q", absent, got)
				}
			}
			// Redaction must be idempotent.
			if again := redactStderr(got); again != got {
				t.Fatalf("redactStderr not idempotent:\n once: %q\ntwice: %q", got, again)
			}
		})
	}
}

func TestSSHClientRedactsSecretsInStderr(t *testing.T) {
	jwt := strings.Join([]string{
		base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT"}`)),
		base64.RawURLEncoding.EncodeToString([]byte(`{"sub":"proxy"}`)),
		base64.RawURLEncoding.EncodeToString([]byte("synthetic-proxy-signature-bytes-012345")),
	}, ".")
	hexVal := strings.Repeat("0123456789abcdef", 2) + "01234567"
	b64Val := base64.StdEncoding.EncodeToString([]byte("synthetic-bearer-payload-123456"))
	rawStderr := fmt.Sprintf("proxy failed: Authorization: Bearer synthetic-bearer-999 access_token=kv-val-888 jwt=%s raw=%s b64=%s", jwt, hexVal, b64Val)

	client := &SSHClient{
		Target:         config.Runner{SSH: "yuba@192.168.2.241"},
		CommandFactory: helperCommandFactory(t, "ssh-fail-stderr", "YUBA_HELPER_STDERR="+rawStderr),
	}
	_, err := client.Status(context.Background(), "r_redact")
	if err == nil {
		t.Fatal("expected error on ssh failure")
	}
	msg := err.Error()
	for _, secret := range []string{"synthetic-bearer-999", "kv-val-888", jwt, hexVal, b64Val} {
		if strings.Contains(msg, secret) {
			t.Fatalf("secret %q leaked into client error: %s", secret, msg)
		}
	}
	for _, want := range []string{"EOF", "exit status 255", "proxy failed:", "[REDACTED]"} {
		if !strings.Contains(msg, want) {
			t.Fatalf("expected client error to contain %q, got: %s", want, msg)
		}
	}
}
