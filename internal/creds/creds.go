package creds

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/shedrachokonofua/yuba/internal/config"
	"golang.org/x/crypto/ssh"
)

// FileSpec represents a credential file materialized inside an ephemeral tmpfs run directory.
type FileSpec struct {
	Content string `json:"content"`
	Mode    string `json:"mode,omitempty"` // octal string, default "0600"
	Env     string `json:"env,omitempty"`  // env var set to the materialized path
}

// Payload is the wire/subprocess JSON contract for yuba credential helpers.
type Payload struct {
	Env       map[string]string   `json:"env,omitempty"`
	Files     map[string]FileSpec `json:"files,omitempty"`
	ExpiresAt *time.Time          `json:"expires_at,omitempty"`
}

// Request provides context passed to credential helpers.
type Request struct {
	Phase   string // "plan" | "apply"
	Stack   string
	Context string // "local" | "remote" | "ci"
	RepoDir string
}

// Resolve invokes all configured credential helpers for a phase and merges them.
func Resolve(ctx context.Context, cfg *config.Config, names []string, req Request, minTTL time.Duration, ignoreTTL bool) (*Payload, error) {
	merged := &Payload{
		Env:   map[string]string{},
		Files: map[string]FileSpec{},
	}
	now := time.Now().UTC()

	for _, name := range names {
		cc, ok := cfg.Credentials[name]
		if !ok {
			return nil, fmt.Errorf("unknown credential %q", name)
		}
		var (
			p   *Payload
			err error
		)
		if len(cc.Helper) > 0 {
			p, err = runHelper(ctx, cc.Helper, req)
		} else {
			p, err = runBuiltin(ctx, cc, req)
		}
		if err != nil {
			return nil, fmt.Errorf("credential %q (%s): %w", name, req.Phase, err)
		}
		if p.ExpiresAt != nil {
			rem := p.ExpiresAt.Sub(now)
			if !ignoreTTL && minTTL > 0 && rem < minTTL {
				return nil, fmt.Errorf("credential %q expires in %s, shorter than required max_duration %s (use --ignore-ttl to override)",
					name, rem.Round(time.Second), minTTL)
			}
			if merged.ExpiresAt == nil || p.ExpiresAt.Before(*merged.ExpiresAt) {
				t := *p.ExpiresAt
				merged.ExpiresAt = &t
			}
		}
		for k, v := range p.Env {
			merged.Env[k] = v
		}
		for k, v := range p.Files {
			if filepath.IsAbs(k) || strings.Contains(k, "..") {
				return nil, fmt.Errorf("credential %q: file key %q must be a safe relative path", name, k)
			}
			merged.Files[k] = v
		}
	}
	return merged, nil
}

func runHelper(ctx context.Context, argv []string, req Request) (*Payload, error) {
	cmdPath := argv[0]
	if !filepath.IsAbs(cmdPath) && strings.ContainsRune(cmdPath, filepath.Separator) {
		cmdPath = filepath.Join(req.RepoDir, cmdPath)
	}
	cmd := exec.CommandContext(ctx, cmdPath, argv[1:]...)
	cmd.Dir = req.RepoDir
	cmd.Env = append(os.Environ(),
		"YUBA_PHASE="+req.Phase,
		"YUBA_STACK="+req.Stack,
		"YUBA_CONTEXT="+req.Context,
	)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("%v: %s", err, strings.TrimSpace(stderr.String()))
	}
	var p Payload
	if err := json.Unmarshal(stdout.Bytes(), &p); err != nil {
		return nil, fmt.Errorf("invalid helper JSON: %w", err)
	}
	return &p, nil
}

func runBuiltin(ctx context.Context, cc config.CredConfig, req Request) (*Payload, error) {
	switch cc.Builtin {
	case "vault-token":
		tok := os.Getenv("VAULT_TOKEN")
		if tok == "" {
			home, _ := os.UserHomeDir()
			if b, err := os.ReadFile(filepath.Join(home, ".vault-token")); err == nil {
				tok = strings.TrimSpace(string(b))
			}
		}
		if tok == "" {
			return nil, errors.New("VAULT_TOKEN not set and ~/.vault-token not found")
		}
		env := map[string]string{"VAULT_TOKEN": tok}
		if addr := os.Getenv("VAULT_ADDR"); addr != "" {
			env["VAULT_ADDR"] = addr
		}
		return &Payload{Env: env}, nil

	case "gcloud":
		cmd := exec.CommandContext(ctx, "gcloud", "auth", "application-default", "print-access-token")
		out, err := cmd.Output()
		if err != nil {
			return nil, fmt.Errorf("gcloud print-access-token: %w", err)
		}
		exp := time.Now().UTC().Add(50 * time.Minute)
		return &Payload{
			Env:       map[string]string{"GOOGLE_OAUTH_ACCESS_TOKEN": strings.TrimSpace(string(out))},
			ExpiresAt: &exp,
		}, nil

	case "aws-sso", "aws-oidc":
		args := []string{"configure", "export-credentials", "--format", "process"}
		if cc.Profile != "" {
			args = append(args, "--profile", cc.Profile)
		}
		cmd := exec.CommandContext(ctx, "aws", args...)
		out, err := cmd.Output()
		if err != nil {
			return nil, fmt.Errorf("aws export-credentials: %w", err)
		}
		var proc struct {
			AccessKeyId     string `json:"AccessKeyId"`
			SecretAccessKey string `json:"SecretAccessKey"`
			SessionToken    string `json:"SessionToken"`
			Expiration      string `json:"Expiration"`
		}
		if err := json.Unmarshal(out, &proc); err != nil {
			return nil, fmt.Errorf("parse aws credentials: %w", err)
		}
		p := &Payload{
			Env: map[string]string{
				"AWS_ACCESS_KEY_ID":     proc.AccessKeyId,
				"AWS_SECRET_ACCESS_KEY": proc.SecretAccessKey,
			},
		}
		if proc.SessionToken != "" {
			p.Env["AWS_SESSION_TOKEN"] = proc.SessionToken
		}
		if proc.Expiration != "" {
			if t, err := time.Parse(time.RFC3339, proc.Expiration); err == nil {
				p.ExpiresAt = &t
			}
		}
		return p, nil

	case "ssh-ephemeral":
		return mintEphemeralSSH(ctx, cc.Sign, req)

	default:
		return nil, fmt.Errorf("unknown builtin credential helper %q", cc.Builtin)
	}
}

// mintEphemeralSSH generates an in-memory ed25519 keypair and optionally signs it via cc.Sign.
func mintEphemeralSSH(ctx context.Context, signCmd []string, req Request) (*Payload, error) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	pemBlock, err := ssh.MarshalPrivateKey(priv, "yuba-ephemeral")
	if err != nil {
		return nil, err
	}
	privBytes := pem.EncodeToMemory(pemBlock)
	sshPub, err := ssh.NewPublicKey(pub)
	if err != nil {
		return nil, err
	}
	pubBytes := ssh.MarshalAuthorizedKey(sshPub)

	files := map[string]FileSpec{
		"ssh/id_ed25519": {
			Content: string(privBytes),
			Mode:    "0600",
			Env:     "YUBA_SSH_KEY_FILE",
		},
		"ssh/id_ed25519.pub": {
			Content: string(pubBytes),
			Mode:    "0644",
		},
	}

	if len(signCmd) > 0 {
		tmpDir, err := os.MkdirTemp("", "yuba-ssh-sign-*")
		if err != nil {
			return nil, err
		}
		defer os.RemoveAll(tmpDir)
		pubPath := filepath.Join(tmpDir, "id_ed25519.pub")
		certPath := filepath.Join(tmpDir, "id_ed25519-cert.pub")
		if err := os.WriteFile(pubPath, pubBytes, 0o600); err != nil {
			return nil, err
		}
		argv := append([]string{}, signCmd...)
		argv = append(argv, pubPath, certPath)
		cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
		cmd.Dir = req.RepoDir
		if out, err := cmd.CombinedOutput(); err != nil {
			return nil, fmt.Errorf("ssh sign command failed: %v: %s", err, strings.TrimSpace(string(out)))
		}
		certBytes, err := os.ReadFile(certPath)
		if err != nil {
			return nil, fmt.Errorf("read signed ssh cert: %w", err)
		}
		files["ssh/id_ed25519-cert.pub"] = FileSpec{
			Content: string(certBytes),
			Mode:    "0644",
			Env:     "YUBA_SSH_CERT_FILE",
		}
	}

	exp := time.Now().UTC().Add(20 * time.Minute)
	return &Payload{Files: files, ExpiresAt: &exp}, nil
}

// Materialize writes credential files into baseDir (mode 0700) and returns the combined env slice.
// Always call cleanup() when the child process exits.
func Materialize(baseDir string, p *Payload) (env map[string]string, cleanup func(), err error) {
	env = map[string]string{}
	if p == nil {
		return env, func() {}, nil
	}
	credDir := filepath.Join(baseDir, "creds")
	if err := os.MkdirAll(credDir, 0o700); err != nil {
		return nil, func() {}, err
	}
	cleanup = func() {
		_ = os.RemoveAll(credDir)
	}
	for k, v := range p.Env {
		env[k] = v
	}
	for rel, fs := range p.Files {
		if filepath.IsAbs(rel) || strings.Contains(rel, "..") {
			cleanup()
			return nil, func() {}, fmt.Errorf("invalid credential file path %q", rel)
		}
		dst := filepath.Join(credDir, rel)
		if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
			cleanup()
			return nil, func() {}, err
		}
		var mode os.FileMode = 0o600
		if fs.Mode != "" {
			var parsed uint32
			if _, serr := fmt.Sscanf(fs.Mode, "%o", &parsed); serr == nil {
				mode = os.FileMode(parsed)
			}
		}
		if err := os.WriteFile(dst, []byte(fs.Content), mode); err != nil {
			cleanup()
			return nil, func() {}, err
		}
		if fs.Env != "" {
			env[fs.Env] = dst
		}
	}
	return env, cleanup, nil
}
