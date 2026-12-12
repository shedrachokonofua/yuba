package engine

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"sync"
)

// syncWriter serializes concurrent stdout/stderr writes from os/exec into a single io.Writer.
type syncWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (s *syncWriter) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.w.Write(p)
}

// ProcessTracker holds the currently running child process so the supervisor can send
// graceful SIGINT (x1 / x2) without killing the whole systemd cgroup at once.
type ProcessTracker struct {
	mu   sync.Mutex
	proc *os.Process
}

func (p *ProcessTracker) Set(proc *os.Process) {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.proc = proc
	p.mu.Unlock()
}

func (p *ProcessTracker) Signal(sig os.Signal) error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	proc := p.proc
	p.mu.Unlock()
	if proc == nil {
		return nil
	}
	return proc.Signal(sig)
}

// EphemeralPlanEncryptionEnv generates a random 32-byte passphrase and returns an OpenTofu
// TF_ENCRYPTION HCL snippet that AES-256-GCM encrypts plan files only (leaving state untouched).
// OpenTofu merges TF_ENCRYPTION with any repo-defined encryption {} block.
func EphemeralPlanEncryptionEnv() (string, error) {
	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	pass := hex.EncodeToString(raw[:])
	hcl := fmt.Sprintf(`key_provider "pbkdf2" "yuba_ephemeral" {
  passphrase = %q
}
method "aes_gcm" "yuba_plan" {
  keys = key_provider.pbkdf2.yuba_ephemeral
}
plan {
  method = method.aes_gcm.yuba_plan
}`, pass)
	return hcl, nil
}
