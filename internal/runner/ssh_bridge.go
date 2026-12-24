package runner

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// BridgeConfig configures ServeSSHBridgeWithConfig. Zero values use production defaults.
type BridgeConfig struct {
	ProtoVersion   int    // defaults to ProtocolVersion
	RunnerVersion  string // defaults to BuildVersion
	ControlSockDir string // defaults to "/run/yuba-run"
	StartUnit      func(ctx context.Context, runID string) error
	StopUnit       func(ctx context.Context, runID string) error
}

func (c BridgeConfig) protoVersion() int {
	if c.ProtoVersion > 0 {
		return c.ProtoVersion
	}
	return ProtocolVersion
}

func (c BridgeConfig) runnerVersion() string {
	if strings.TrimSpace(c.RunnerVersion) != "" {
		return c.RunnerVersion
	}
	return BuildVersion
}

func (c BridgeConfig) controlSockPath(runID string) string {
	dir := c.ControlSockDir
	if dir == "" {
		dir = "/run/yuba-run"
	}
	return filepath.Join(dir, runID, "control.sock")
}

func (c BridgeConfig) startUnit(ctx context.Context, runID string) error {
	if c.StartUnit != nil {
		return c.StartUnit(ctx, runID)
	}
	unit := fmt.Sprintf("yuba-run@%s.service", runID)
	if out, err := exec.CommandContext(ctx, "systemctl", "start", unit).CombinedOutput(); err != nil {
		msg := strings.TrimSpace(string(out))
		if msg == "" {
			msg = err.Error()
		}
		return errors.New(msg)
	}
	return nil
}

func (c BridgeConfig) stopUnit(ctx context.Context, runID string) error {
	if c.StopUnit != nil {
		return c.StopUnit(ctx, runID)
	}
	unit := fmt.Sprintf("yuba-run@%s.service", runID)
	return exec.CommandContext(ctx, "systemctl", "stop", unit).Run()
}

// ExtractSSHKeyID reads SSH_USER_AUTH (populated by `ExposeAuthInfo yes` in sshd_config)
// to attribute actions to the real SSH certificate KeyId instead of the shared `yuba` account.
func ExtractSSHKeyID() string {
	authPath := os.Getenv("SSH_USER_AUTH")
	if authPath == "" {
		return ""
	}
	f, err := os.Open(authPath)
	if err != nil {
		return ""
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		// Standard sshd auth info lines for certs contain the key type + cert blob / comment.
		if strings.HasPrefix(line, "publickey ") {
			parts := strings.Fields(line)
			if len(parts) >= 3 {
				return parts[len(parts)-1]
			}
		}
	}
	return ""
}

// ServeSSHBridge is the `ForceCommand /usr/bin/yuba runner ssh` entrypoint.
// It speaks the length-prefixed wire protocol over stdin/stdout, starts `yuba-run@<id>.service`
// via polkit-scoped `systemctl`, and proxies frames to `/run/yuba-run/<id>/control.sock`.
func ServeSSHBridge(ctx context.Context, r io.Reader, w io.Writer) error {
	return ServeSSHBridgeWithConfig(ctx, r, w, BridgeConfig{})
}

// ServeSSHBridgeWithConfig runs the SSH bridge with explicit configuration (primarily for tests).
func ServeSSHBridgeWithConfig(ctx context.Context, r io.Reader, w io.Writer, cfg BridgeConfig) (retErr error) {
	defer func() {
		if rec := recover(); rec != nil {
			msg := fmt.Sprintf("runner ssh-bridge panic: %v", rec)
			_ = WriteFrame(w, FrameError, ErrorMsg{Code: "runner_panic", Message: msg})
			retErr = errors.New(msg)
		}
	}()

	keyID := ExtractSSHKeyID()
	wantProto := cfg.protoVersion()
	runnerVer := cfg.runnerVersion()

	typ, body, err := ReadFrame(r)
	if err != nil {
		if errors.Is(err, io.EOF) {
			return fmt.Errorf("handshake read failed: %w (no hello frame received)", err)
		}
		_ = WriteFrame(w, FrameError, ErrorMsg{Code: "handshake_failed", Message: err.Error()})
		return fmt.Errorf("handshake read failed: %w", err)
	}
	if typ != FrameHello {
		msg := fmt.Sprintf("first frame must be hello (got type=%d)", typ)
		_ = WriteFrame(w, FrameError, ErrorMsg{Code: "expected_hello", Message: msg})
		return errors.New(msg)
	}
	var hello HelloMsg
	if err := json.Unmarshal(body, &hello); err != nil {
		msg := fmt.Sprintf("invalid hello payload: %v", err)
		_ = WriteFrame(w, FrameError, ErrorMsg{Code: "bad_hello", Message: msg})
		return errors.New(msg)
	}
	if hello.Proto != wantProto {
		msg := formatProtoMismatch(hello.Proto, hello.Version, wantProto, runnerVer)
		_ = WriteFrame(w, FrameError, ErrorMsg{Code: "proto_mismatch", Message: msg})
		return errors.New(msg)
	}
	if err := WriteFrame(w, FrameHello, HelloMsg{Proto: wantProto, Role: "ssh-bridge", Version: runnerVer, Fenced: true, Receipts: true}); err != nil {
		return err
	}

	for {
		typ, body, err := ReadFrame(r)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			_ = WriteFrame(w, FrameError, ErrorMsg{Code: "read_failed", Message: err.Error()})
			return err
		}

		switch typ {
		case FrameSubmit:
			var sub SubmitMsg
			if err := json.Unmarshal(body, &sub); err != nil {
				_ = WriteFrame(w, FrameError, ErrorMsg{Code: "bad_submit", Message: err.Error()})
				continue
			}
			if keyID != "" {
				sub.Actor.KeyID = keyID
			}
			if err := cfg.startUnit(ctx, sub.RunID); err != nil {
				_ = WriteFrame(w, FrameError, ErrorMsg{Code: "unit_start_failed", Message: err.Error()})
				continue
			}
			if err := cfg.proxySingleFrame(sub.RunID, FrameSubmit, sub, w); err != nil {
				_ = WriteFrame(w, FrameError, ErrorMsg{Code: "proxy_failed", Message: err.Error()})
			}

		case FrameApprove:
			var app ApproveMsg
			if err := json.Unmarshal(body, &app); err != nil {
				_ = WriteFrame(w, FrameError, ErrorMsg{Code: "bad_approve", Message: err.Error()})
				continue
			}
			if keyID != "" {
				app.Actor.KeyID = keyID
			}
			if err := cfg.proxySingleFrame(app.RunID, FrameApprove, app, w); err != nil {
				_ = WriteFrame(w, FrameError, ErrorMsg{Code: "proxy_failed", Message: err.Error()})
			}

		case FrameVerify:
			var v VerifyMsg
			if err := json.Unmarshal(body, &v); err != nil {
				_ = WriteFrame(w, FrameError, ErrorMsg{Code: "bad_verification", Message: err.Error()})
				continue
			}
			v.KeyID = keyID
			if err := cfg.proxySingleFrame(v.RunID, FrameVerify, v, w); err != nil {
				_ = WriteFrame(w, FrameError, ErrorMsg{Code: "proxy_failed", Message: err.Error()})
			}

		case FrameCancel:
			var c CancelMsg
			if err := json.Unmarshal(body, &c); err != nil {
				_ = WriteFrame(w, FrameError, ErrorMsg{Code: "bad_cancel", Message: err.Error()})
				continue
			}
			if c.Mode == "kill" {
				_ = cfg.stopUnit(ctx, c.RunID)
			}
			if err := cfg.proxySingleFrame(c.RunID, FrameCancel, c, w); err != nil {
				_ = WriteFrame(w, FrameError, ErrorMsg{Code: "proxy_failed", Message: err.Error()})
			}

		case FrameStatus:
			var st StatusMsg
			if err := json.Unmarshal(body, &st); err != nil {
				_ = WriteFrame(w, FrameError, ErrorMsg{Code: "bad_status", Message: err.Error()})
				continue
			}
			if err := cfg.proxySingleFrame(st.RunID, FrameStatus, st, w); err != nil {
				_ = WriteFrame(w, FrameError, ErrorMsg{Code: "proxy_failed", Message: err.Error()})
			}

		case FrameAttach:
			var att AttachMsg
			if err := json.Unmarshal(body, &att); err != nil {
				_ = WriteFrame(w, FrameError, ErrorMsg{Code: "bad_attach", Message: err.Error()})
				continue
			}
			if err := cfg.proxyStream(att.RunID, att, w); err != nil {
				_ = WriteFrame(w, FrameError, ErrorMsg{Code: "stream_failed", Message: err.Error()})
			}

		default:
			_ = WriteFrame(w, FrameError, ErrorMsg{
				Code:    "unsupported_frame",
				Message: fmt.Sprintf("unsupported frame type %d (runner proto=%d version=%s)", typ, wantProto, versionLabel(runnerVer)),
			})
		}
	}
}

func (c BridgeConfig) dialSupervisor(runID string) (net.Conn, error) {
	conn, err := net.Dial("unix", c.controlSockPath(runID))
	if err != nil {
		return nil, err
	}
	wantProto := c.protoVersion()
	bridgeVer := c.runnerVersion()
	if err := WriteFrame(conn, FrameHello, HelloMsg{Proto: wantProto, Role: "ssh-bridge", Version: bridgeVer}); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("supervisor handshake write failed: %w", err)
	}
	htyp, hbody, err := ReadFrame(conn)
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("supervisor handshake failed: %w", err)
	}
	if htyp == FrameError {
		_ = conn.Close()
		var e ErrorMsg
		if json.Unmarshal(hbody, &e) == nil && (e.Code != "" || e.Message != "") {
			return nil, fmt.Errorf("supervisor handshake rejected (%s): %s", e.Code, e.Message)
		}
		return nil, fmt.Errorf("supervisor handshake rejected: %s", string(hbody))
	}
	if htyp != FrameHello {
		_ = conn.Close()
		return nil, fmt.Errorf("supervisor handshake failed: unexpected frame type %d", htyp)
	}
	var srvHello HelloMsg
	if err := json.Unmarshal(hbody, &srvHello); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("supervisor handshake failed: invalid hello payload: %w", err)
	}
	if srvHello.Proto != wantProto {
		_ = conn.Close()
		return nil, errors.New(formatProtoMismatch(wantProto, bridgeVer, srvHello.Proto, srvHello.Version))
	}
	return conn, nil
}

func (c BridgeConfig) proxySingleFrame(runID string, typ FrameType, payload any, out io.Writer) error {
	conn, err := c.dialSupervisor(runID)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	if err := WriteFrame(conn, typ, payload); err != nil {
		return err
	}
	rtyp, rbody, err := ReadFrame(conn)
	if err != nil {
		return err
	}
	var raw json.RawMessage = rbody
	return WriteFrame(out, rtyp, raw)
}

func (c BridgeConfig) proxyStream(runID string, att AttachMsg, out io.Writer) error {
	conn, err := c.dialSupervisor(runID)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	if err := WriteFrame(conn, FrameAttach, att); err != nil {
		return err
	}
	for {
		rtyp, rbody, err := ReadFrame(conn)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		var raw json.RawMessage = rbody
		if err := WriteFrame(out, rtyp, raw); err != nil {
			return err
		}
		if rtyp == FrameStatus || rtyp == FrameError {
			return nil
		}
	}
}
