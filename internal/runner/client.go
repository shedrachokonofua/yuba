package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/shedrachokonofua/yuba/internal/config"
)

const (
	maxStderrBytes   = 64 * 1024
	defaultCloseWait = 2 * time.Second
	defaultWaitDelay = 500 * time.Millisecond
)

var unexpandedEnvRe = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

// ValidateTarget checks that a runner SSH target is well-formed before invoking ssh.
// In particular, config.Load preserves unset ${VAR} placeholders so the runner host can
// parse bundled yuba.yml without client-side env vars; ValidateTarget catches them on the
// client before ssh fails opaquely on hostname resolution.
func ValidateTarget(target config.Runner) error {
	s := strings.TrimSpace(target.SSH)
	if s == "" {
		return errors.New("runner SSH target is empty")
	}
	if matches := unexpandedEnvRe.FindAllStringSubmatch(target.SSH, -1); len(matches) > 0 {
		seen := make(map[string]bool, len(matches))
		vars := make([]string, 0, len(matches))
		for _, m := range matches {
			if !seen[m[1]] {
				seen[m[1]] = true
				vars = append(vars, m[1])
			}
		}
		return fmt.Errorf("runner SSH target %q has unset environment variable(s): %s (set %s in your environment)",
			target.SSH, strings.Join(vars, ", "), strings.Join(vars, ", "))
	}
	if strings.ContainsAny(target.SSH, " \t\r\n") {
		return fmt.Errorf("runner SSH target %q contains whitespace", target.SSH)
	}
	if strings.HasSuffix(target.SSH, "@") {
		return fmt.Errorf("runner SSH target %q is missing a hostname after '@' (check that its host environment variable is non-empty)", target.SSH)
	}
	if strings.HasPrefix(target.SSH, "@") {
		return fmt.Errorf("runner SSH target %q is missing a username before '@'", target.SSH)
	}
	return nil
}

// SSHClient speaks the yuba runner frame protocol over a standard SSH transport.
type SSHClient struct {
	Target        config.Runner
	ClientVersion string // optional binary version advertised in HelloMsg; defaults to BuildVersion
	ProtoVersion  int    // optional protocol version override (for tests); defaults to ProtocolVersion

	// CommandFactory optionally overrides subprocess creation (defaults to exec.CommandContext(ctx, "ssh", args...)).
	CommandFactory func(ctx context.Context, args []string) *exec.Cmd
}

func (c *SSHClient) protoVersion() int {
	if c.ProtoVersion > 0 {
		return c.ProtoVersion
	}
	return ProtocolVersion
}

func (c *SSHClient) clientVersion() string {
	if strings.TrimSpace(c.ClientVersion) != "" {
		return c.ClientVersion
	}
	return BuildVersion
}

type limitedBuffer struct {
	mu        sync.Mutex
	buf       bytes.Buffer
	limit     int
	truncated bool
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	limit := b.limit
	if limit <= 0 {
		limit = maxStderrBytes
	}
	rem := limit - b.buf.Len()
	if rem > 0 {
		if len(p) > rem {
			b.buf.Write(p[:rem])
			b.truncated = true
		} else {
			b.buf.Write(p)
		}
	} else if len(p) > 0 {
		b.truncated = true
	}
	return len(p), nil
}

func (b *limitedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := strings.TrimSpace(b.buf.String())
	if b.truncated && s != "" {
		return s + " ... [stderr truncated]"
	}
	return s
}

type sshConn struct {
	fenced   bool
	receipts bool
	cmd      *exec.Cmd
	stdin    io.WriteCloser
	stdout   io.ReadCloser
	stderr   *limitedBuffer
	closed   bool
}

func (sc *sshConn) closeGraceful(grace time.Duration) error {
	if sc.closed {
		return nil
	}
	sc.closed = true
	if sc.stdin != nil {
		_ = sc.stdin.Close()
	}
	done := make(chan error, 1)
	go func() {
		done <- sc.cmd.Wait()
	}()
	if grace <= 0 {
		grace = defaultCloseWait
	}
	timer := time.NewTimer(grace)
	defer timer.Stop()
	select {
	case err := <-done:
		return err
	case <-timer.C:
		if sc.cmd.Process != nil {
			_ = sc.cmd.Process.Kill()
		}
		return <-done
	}
}

func formatTransportErr(op, target string, err, waitErr error, stderr string) error {
	details := make([]string, 0, 2)
	if waitErr != nil {
		details = append(details, waitErr.Error())
	}
	if stderr = redactStderr(strings.TrimSpace(stderr)); stderr != "" {
		details = append(details, "stderr: "+stderr)
	}
	if len(details) > 0 {
		return fmt.Errorf("%s (%s): %w (%s)", op, target, err, strings.Join(details, "; "))
	}
	return fmt.Errorf("%s (%s): %w", op, target, err)
}

func (c *SSHClient) open(ctx context.Context) (*sshConn, error) {
	if err := ValidateTarget(c.Target); err != nil {
		return nil, err
	}

	args := []string{"-o", "BatchMode=yes", "-T"}
	if c.Target.Port > 0 {
		args = append(args, "-p", strconv.Itoa(c.Target.Port))
	}
	args = append(args, c.Target.SSH, "yuba", "runner", "ssh")

	var cmd *exec.Cmd
	if c.CommandFactory != nil {
		cmd = c.CommandFactory(ctx, args)
	} else {
		cmd = exec.CommandContext(ctx, "ssh", args...)
	}
	if cmd.WaitDelay == 0 {
		cmd.WaitDelay = defaultWaitDelay
	}

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	stderrBuf := &limitedBuffer{limit: maxStderrBytes}
	cmd.Stderr = stderrBuf

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start ssh (%s): %w", c.Target.SSH, err)
	}

	sc := &sshConn{
		cmd:    cmd,
		stdin:  stdin,
		stdout: stdout,
		stderr: stderrBuf,
	}

	wantProto := c.protoVersion()
	clientVer := c.clientVersion()
	if err := WriteFrame(stdin, FrameHello, HelloMsg{
		Proto:   wantProto,
		Role:    "client",
		Version: clientVer,
	}); err != nil {
		waitErr := sc.closeGraceful(defaultCloseWait)
		return nil, formatTransportErr("runner handshake write failed", c.Target.SSH, err, waitErr, stderrBuf.String())
	}

	typ, body, err := ReadFrame(stdout)
	if err != nil {
		waitErr := sc.closeGraceful(defaultCloseWait)
		return nil, formatTransportErr("runner handshake failed", c.Target.SSH, err, waitErr, stderrBuf.String())
	}
	if typ == FrameError {
		waitErr := sc.closeGraceful(defaultCloseWait)
		var e ErrorMsg
		if json.Unmarshal(body, &e) == nil && (e.Code != "" || e.Message != "") {
			msg := e.Message
			if e.Code == "proto_mismatch" && !strings.Contains(msg, "client proto=") {
				msg = fmt.Sprintf("%s (client proto=%d version=%s; runner proto/version unknown — upgrade client or runner)", msg, wantProto, versionLabel(clientVer))
			}
			return nil, fmt.Errorf("runner handshake failed (%s): %s", e.Code, msg)
		}
		return nil, formatTransportErr("runner handshake failed", c.Target.SSH, fmt.Errorf("error frame body=%s", string(body)), waitErr, stderrBuf.String())
	}
	if typ != FrameHello {
		waitErr := sc.closeGraceful(defaultCloseWait)
		return nil, formatTransportErr("runner handshake failed", c.Target.SSH, fmt.Errorf("unexpected frame type=%d body=%s", typ, string(body)), waitErr, stderrBuf.String())
	}

	var srvHello HelloMsg
	if err := json.Unmarshal(body, &srvHello); err != nil {
		waitErr := sc.closeGraceful(defaultCloseWait)
		return nil, formatTransportErr("runner handshake failed", c.Target.SSH, fmt.Errorf("invalid hello response %q: %w", string(body), err), waitErr, stderrBuf.String())
	}
	if srvHello.Proto != wantProto {
		_ = sc.closeGraceful(defaultCloseWait)
		return nil, fmt.Errorf("runner handshake failed (proto_mismatch): %s",
			formatProtoMismatch(wantProto, clientVer, srvHello.Proto, srvHello.Version))
	}

	sc.fenced = srvHello.Fenced
	sc.receipts = srvHello.Receipts
	return sc, nil
}

func (c *SSHClient) Submit(ctx context.Context, sub SubmitMsg) (*StatusMsg, error) {
	sc, err := c.open(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = sc.closeGraceful(defaultCloseWait) }()
	if sub.Mode != "" && sub.Mode != "plan" && !sc.fenced {
		return nil, errors.New("runner lacks fenced execution support; upgrade runner before applying")
	}
	if sub.Mode != "" && sub.Mode != "plan" && !sc.receipts {
		return nil, errors.New("runner lacks apply receipts; upgrade the runner before applying")
	}
	sub.Receipts = true
	if err := WriteFrame(sc.stdin, FrameSubmit, sub); err != nil {
		waitErr := sc.closeGraceful(defaultCloseWait)
		return nil, formatTransportErr("runner submit write failed", c.Target.SSH, err, waitErr, sc.stderr.String())
	}
	return c.readStatusOrErr(sc, "runner submit failed")
}

func (c *SSHClient) Approve(ctx context.Context, msg ApproveMsg) (*StatusMsg, error) {
	sc, err := c.open(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = sc.closeGraceful(defaultCloseWait) }()
	if !sc.fenced {
		return nil, errors.New("runner lacks fenced execution support; upgrade runner before approval")
	}
	if err := WriteFrame(sc.stdin, FrameApprove, msg); err != nil {
		waitErr := sc.closeGraceful(defaultCloseWait)
		return nil, formatTransportErr("runner approve write failed", c.Target.SSH, err, waitErr, sc.stderr.String())
	}
	return c.readStatusOrErr(sc, "runner approve failed")
}

func (c *SSHClient) Verify(ctx context.Context, msg VerifyMsg) (*StatusMsg, error) {
	sc, err := c.open(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = sc.closeGraceful(defaultCloseWait) }()
	if err := WriteFrame(sc.stdin, FrameVerify, msg); err != nil {
		return nil, err
	}
	return c.readStatusOrErr(sc, "runner verification failed")
}

func (c *SSHClient) Status(ctx context.Context, runID string) (*StatusMsg, error) {
	sc, err := c.open(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = sc.closeGraceful(defaultCloseWait) }()
	if err := WriteFrame(sc.stdin, FrameStatus, StatusMsg{RunID: runID}); err != nil {
		waitErr := sc.closeGraceful(defaultCloseWait)
		return nil, formatTransportErr("runner status write failed", c.Target.SSH, err, waitErr, sc.stderr.String())
	}
	return c.readStatusOrErr(sc, "runner status failed")
}

func (c *SSHClient) Cancel(ctx context.Context, runID, mode string) (*StatusMsg, error) {
	sc, err := c.open(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = sc.closeGraceful(defaultCloseWait) }()
	if err := WriteFrame(sc.stdin, FrameCancel, CancelMsg{RunID: runID, Mode: mode}); err != nil {
		waitErr := sc.closeGraceful(defaultCloseWait)
		return nil, formatTransportErr("runner cancel write failed", c.Target.SSH, err, waitErr, sc.stderr.String())
	}
	return c.readStatusOrErr(sc, "runner cancel failed")
}

func (c *SSHClient) Tail(ctx context.Context, runID string, offset int64, out io.Writer, onSummary func(SummaryMsg)) (*StatusMsg, error) {
	sc, err := c.open(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = sc.closeGraceful(defaultCloseWait) }()
	if err := WriteFrame(sc.stdin, FrameAttach, AttachMsg{RunID: runID, Offset: offset}); err != nil {
		waitErr := sc.closeGraceful(defaultCloseWait)
		return nil, formatTransportErr("runner attach write failed", c.Target.SSH, err, waitErr, sc.stderr.String())
	}
	for {
		typ, body, err := ReadFrame(sc.stdout)
		if err != nil {
			waitErr := sc.closeGraceful(defaultCloseWait)
			return nil, formatTransportErr("runner stream failed", c.Target.SSH, err, waitErr, sc.stderr.String())
		}
		switch typ {
		case FrameOutput:
			var o OutputMsg
			if json.Unmarshal(body, &o) == nil && len(o.Data) > 0 && out != nil {
				_, _ = out.Write(o.Data)
			}
		case FrameSummary:
			var sm SummaryMsg
			if json.Unmarshal(body, &sm) == nil && onSummary != nil {
				onSummary(sm)
			}
		case FrameStatus:
			var st StatusMsg
			if err := json.Unmarshal(body, &st); err != nil {
				return nil, err
			}
			return &st, nil
		case FrameError:
			var e ErrorMsg
			_ = json.Unmarshal(body, &e)
			return nil, fmt.Errorf("runner error (%s): %s", e.Code, e.Message)
		}
	}
}

func (c *SSHClient) readStatusOrErr(sc *sshConn, op string) (*StatusMsg, error) {
	typ, body, err := ReadFrame(sc.stdout)
	if err != nil {
		waitErr := sc.closeGraceful(defaultCloseWait)
		return nil, formatTransportErr(op, c.Target.SSH, err, waitErr, sc.stderr.String())
	}
	if typ == FrameError {
		var e ErrorMsg
		_ = json.Unmarshal(body, &e)
		return nil, fmt.Errorf("runner error (%s): %s", e.Code, e.Message)
	}
	var st StatusMsg
	if err := json.Unmarshal(body, &st); err != nil {
		return nil, err
	}
	return &st, nil
}
