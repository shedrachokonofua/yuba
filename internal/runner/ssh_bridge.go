package runner

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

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
	keyID := ExtractSSHKeyID()

	typ, body, err := ReadFrame(r)
	if err != nil {
		return err
	}
	if typ != FrameHello {
		return WriteFrame(w, FrameError, ErrorMsg{Code: "expected_hello", Message: "first frame must be hello"})
	}
	var hello HelloMsg
	if err := json.Unmarshal(body, &hello); err != nil || hello.Proto != ProtocolVersion {
		return WriteFrame(w, FrameError, ErrorMsg{Code: "proto_mismatch", Message: "unsupported protocol version"})
	}
	if err := WriteFrame(w, FrameHello, HelloMsg{Proto: ProtocolVersion, Role: "ssh-bridge"}); err != nil {
		return err
	}

	for {
		typ, body, err := ReadFrame(r)
		if err != nil {
			if err == io.EOF {
				return nil
			}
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
			unit := fmt.Sprintf("yuba-run@%s.service", sub.RunID)
			if out, err := exec.CommandContext(ctx, "systemctl", "start", unit).CombinedOutput(); err != nil {
				_ = WriteFrame(w, FrameError, ErrorMsg{Code: "unit_start_failed", Message: strings.TrimSpace(string(out))})
				continue
			}
			if err := proxySingleFrame(sub.RunID, FrameSubmit, sub, w); err != nil {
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
			if err := proxySingleFrame(app.RunID, FrameApprove, app, w); err != nil {
				_ = WriteFrame(w, FrameError, ErrorMsg{Code: "proxy_failed", Message: err.Error()})
			}

		case FrameCancel:
			var c CancelMsg
			if err := json.Unmarshal(body, &c); err != nil {
				_ = WriteFrame(w, FrameError, ErrorMsg{Code: "bad_cancel", Message: err.Error()})
				continue
			}
			if c.Mode == "kill" {
				unit := fmt.Sprintf("yuba-run@%s.service", c.RunID)
				_ = exec.CommandContext(ctx, "systemctl", "stop", unit).Run()
			}
			if err := proxySingleFrame(c.RunID, FrameCancel, c, w); err != nil {
				_ = WriteFrame(w, FrameError, ErrorMsg{Code: "proxy_failed", Message: err.Error()})
			}

		case FrameStatus:
			var st StatusMsg
			_ = json.Unmarshal(body, &st)
			if err := proxySingleFrame(st.RunID, FrameStatus, st, w); err != nil {
				_ = WriteFrame(w, FrameError, ErrorMsg{Code: "proxy_failed", Message: err.Error()})
			}

		case FrameAttach:
			var att AttachMsg
			if err := json.Unmarshal(body, &att); err != nil {
				_ = WriteFrame(w, FrameError, ErrorMsg{Code: "bad_attach", Message: err.Error()})
				continue
			}
			if err := proxyStream(att.RunID, att, w); err != nil {
				_ = WriteFrame(w, FrameError, ErrorMsg{Code: "stream_failed", Message: err.Error()})
			}
		}
	}
}

func controlSockPath(runID string) string {
	return filepath.Join("/run/yuba-run", runID, "control.sock")
}

func proxySingleFrame(runID string, typ FrameType, payload any, out io.Writer) error {
	conn, err := net.Dial("unix", controlSockPath(runID))
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := WriteFrame(conn, FrameHello, HelloMsg{Proto: ProtocolVersion}); err != nil {
		return err
	}
	if _, _, err := ReadFrame(conn); err != nil {
		return err
	}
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

func proxyStream(runID string, att AttachMsg, out io.Writer) error {
	conn, err := net.Dial("unix", controlSockPath(runID))
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := WriteFrame(conn, FrameHello, HelloMsg{Proto: ProtocolVersion}); err != nil {
		return err
	}
	if _, _, err := ReadFrame(conn); err != nil {
		return err
	}
	if err := WriteFrame(conn, FrameAttach, att); err != nil {
		return err
	}
	for {
		rtyp, rbody, err := ReadFrame(conn)
		if err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
		var raw json.RawMessage = rbody
		if err := WriteFrame(out, rtyp, raw); err != nil {
			return err
		}
		if rtyp == FrameStatus {
			return nil
		}
	}
}
