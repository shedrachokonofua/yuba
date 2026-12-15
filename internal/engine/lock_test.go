package engine

import (
	"errors"
	"io"
	"os/exec"
	"testing"
)

func TestLockDiagnostic(t *testing.T) {
	for _, msg := range []string{lockMessage, "provider failed"} {
		cmd := exec.Command("sh", "-c", `echo "$1" >&2; exit 1`, "test", msg)
		err := runPlanCommand(cmd, io.Discard)
		if err == nil || errors.Is(err, ErrStateLock) != (msg == lockMessage) {
			t.Fatal(err)
		}
	}
}
