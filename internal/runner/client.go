package runner

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os/exec"
	"strconv"

	"github.com/shedrachokonofua/yuba/internal/config"
)

// SSHClient speaks the yuba runner frame protocol over a standard SSH transport.
type SSHClient struct {
	Target config.Runner
}

func (c *SSHClient) open(ctx context.Context) (*exec.Cmd, io.WriteCloser, io.ReadCloser, error) {
	args := []string{"-o", "BatchMode=yes", "-T"}
	if c.Target.Port > 0 {
		args = append(args, "-p", strconv.Itoa(c.Target.Port))
	}
	args = append(args, c.Target.SSH, "yuba", "runner", "ssh")
	cmd := exec.CommandContext(ctx, "ssh", args...)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, nil, nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, nil, nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, nil, nil, err
	}
	if err := WriteFrame(stdin, FrameHello, HelloMsg{Proto: ProtocolVersion, Role: "client"}); err != nil {
		_ = cmd.Process.Kill()
		return nil, nil, nil, err
	}
	typ, body, err := ReadFrame(stdout)
	if err != nil || typ != FrameHello {
		_ = cmd.Process.Kill()
		return nil, nil, nil, fmt.Errorf("runner handshake failed: type=%d err=%v body=%s", typ, err, string(body))
	}
	return cmd, stdin, stdout, nil
}

func (c *SSHClient) Submit(ctx context.Context, sub SubmitMsg) (*StatusMsg, error) {
	cmd, stdin, stdout, err := c.open(ctx)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = stdin.Close()
		_ = cmd.Wait()
	}()
	if err := WriteFrame(stdin, FrameSubmit, sub); err != nil {
		return nil, err
	}
	return readStatusOrErr(stdout)
}

func (c *SSHClient) Approve(ctx context.Context, msg ApproveMsg) (*StatusMsg, error) {
	cmd, stdin, stdout, err := c.open(ctx)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = stdin.Close()
		_ = cmd.Wait()
	}()
	if err := WriteFrame(stdin, FrameApprove, msg); err != nil {
		return nil, err
	}
	return readStatusOrErr(stdout)
}

func (c *SSHClient) Status(ctx context.Context, runID string) (*StatusMsg, error) {
	cmd, stdin, stdout, err := c.open(ctx)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = stdin.Close()
		_ = cmd.Wait()
	}()
	if err := WriteFrame(stdin, FrameStatus, StatusMsg{RunID: runID}); err != nil {
		return nil, err
	}
	return readStatusOrErr(stdout)
}

func (c *SSHClient) Cancel(ctx context.Context, runID, mode string) (*StatusMsg, error) {
	cmd, stdin, stdout, err := c.open(ctx)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = stdin.Close()
		_ = cmd.Wait()
	}()
	if err := WriteFrame(stdin, FrameCancel, CancelMsg{RunID: runID, Mode: mode}); err != nil {
		return nil, err
	}
	return readStatusOrErr(stdout)
}

func (c *SSHClient) Tail(ctx context.Context, runID string, offset int64, out io.Writer, onSummary func(SummaryMsg)) (*StatusMsg, error) {
	cmd, stdin, stdout, err := c.open(ctx)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = stdin.Close()
		_ = cmd.Wait()
	}()
	if err := WriteFrame(stdin, FrameAttach, AttachMsg{RunID: runID, Offset: offset}); err != nil {
		return nil, err
	}
	for {
		typ, body, err := ReadFrame(stdout)
		if err != nil {
			return nil, err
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

func readStatusOrErr(r io.Reader) (*StatusMsg, error) {
	typ, body, err := ReadFrame(r)
	if err != nil {
		return nil, err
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
