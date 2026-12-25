package engine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/shedrachokonofua/yuba/internal/config"
	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/agent"
)

type vyosSSH struct {
	addr    string
	user    string
	ca      ssh.PublicKey
	server  ssh.PublicKey
	signer  ssh.Signer
	agent   net.Conn
	client  *ssh.Client
	session *ssh.Session
	input   io.WriteCloser
	output  *json.Decoder
}

func (v *vyosSSH) Close() {
	if v.input != nil {
		v.input.Close()
	}
	if v.client != nil {
		v.client.Close()
	}
	if v.agent != nil {
		v.agent.Close()
	}
}

func vyosPublicKey(raw []byte) (ssh.PublicKey, error) {
	pub, _, opts, rest, err := ssh.ParseAuthorizedKey(raw)
	if err != nil || len(opts) != 0 || len(bytes.TrimSpace(rest)) > 0 {
		return nil, errors.New("vyos requires one pinned SSH public key")
	}
	if _, ok := pub.(*ssh.Certificate); ok {
		return nil, errors.New("vyos expected a pinned key, got an SSH certificate")
	}
	return pub, nil
}

func (v *vyosSSH) credentials(ctx context.Context, cfg *config.VyOS, dir string, env map[string]string) error {
	get := func(key string) string {
		if val, ok := env[key]; ok {
			return val
		}
		return os.Getenv(key)
	}
	hostKey := cfg.HostKey
	if hostKey == "" {
		hostKey = get("YUBA_VYOS_HOST_KEY")
	}
	key, err := vyosPublicKey([]byte(hostKey))
	if err != nil {
		return fmt.Errorf("vyos requires a valid host_key or YUBA_VYOS_HOST_KEY: %w", ErrPreflightBlocked)
	}
	v.server = key
	root, err := os.OpenRoot(dir)
	if err != nil {
		return fmt.Errorf("vyos cannot open repository root: %w", ErrPreflightBlocked)
	}
	defer root.Close()
	pub, err := root.ReadFile(cfg.UserCA)
	if err != nil {
		return fmt.Errorf("vyos cannot read pinned user_ca: %w", ErrPreflightBlocked)
	}
	v.ca, err = vyosPublicKey(pub)
	if err != nil {
		return fmt.Errorf("vyos invalid user_ca: %w", ErrPreflightBlocked)
	}
	if alt := get("SSH_CA_PUBKEY"); alt != "" {
		supplied, err := vyosPublicKey([]byte(alt))
		if err != nil || !bytes.Equal(supplied.Marshal(), v.ca.Marshal()) {
			return fmt.Errorf("vyos SSH_CA_PUBKEY disagrees with user_ca: %w", ErrPreflightBlocked)
		}
	}
	certBytes, err := os.ReadFile(get("YUBA_VYOS_CERTIFICATE"))
	if err != nil {
		return fmt.Errorf("vyos requires YUBA_VYOS_CERTIFICATE: %w", ErrPreflightBlocked)
	}
	parsed, _, _, _, err := ssh.ParseAuthorizedKey(certBytes)
	cert, ok := parsed.(*ssh.Certificate)
	if err != nil || !ok || cert.CertType != ssh.UserCert || !bytes.Equal(cert.SignatureKey.Marshal(), v.ca.Marshal()) {
		return fmt.Errorf("vyos requires a user certificate signed by user_ca: %w", ErrPreflightBlocked)
	}
	var signer ssh.Signer
	if path := get("YUBA_VYOS_IDENTITY"); path != "" {
		keyBytes, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("vyos could not read SSH identity: %w", ErrPreflightBlocked)
		}
		signer, err = ssh.ParsePrivateKey(keyBytes)
		clear(keyBytes)
		if err != nil {
			return fmt.Errorf("vyos invalid SSH identity: %w", ErrPreflightBlocked)
		}
	} else {
		d := net.Dialer{Timeout: 5 * time.Second}
		v.agent, err = d.DialContext(ctx, "unix", get("SSH_AUTH_SOCK"))
		if err != nil {
			return fmt.Errorf("vyos requires an SSH agent or YUBA_VYOS_IDENTITY: %w", ErrPreflightBlocked)
		}
		signers, err := agent.NewClient(v.agent).Signers()
		if err != nil {
			return fmt.Errorf("vyos could not list SSH agent identities: %w", ErrPreflightBlocked)
		}
		for _, candidate := range signers {
			if bytes.Equal(candidate.PublicKey().Marshal(), cert.Marshal()) {
				v.signer = candidate
				return nil
			}
			if bytes.Equal(candidate.PublicKey().Marshal(), cert.Key.Marshal()) {
				signer = candidate
			}
		}
	}
	if signer == nil {
		return fmt.Errorf("vyos certificate identity not loaded: %w", ErrPreflightBlocked)
	}
	v.signer, err = ssh.NewCertSigner(cert, signer)
	if err != nil {
		return fmt.Errorf("vyos certificate does not match identity: %w", ErrPreflightBlocked)
	}
	return nil
}

// The SSH client has exactly one authentication method and one certificate
// signer. No password, raw key, user ssh_config, or multiplexed fallback.
func (v *vyosSSH) dial(ctx context.Context) (*ssh.Client, error) {
	d := net.Dialer{Timeout: 10 * time.Second}
	conn, err := d.DialContext(ctx, "tcp", v.addr)
	if err != nil {
		return nil, errors.New("vyos SSH connection failed")
	}
	context.AfterFunc(ctx, func() { conn.Close() })
	conn.SetDeadline(time.Now().Add(20 * time.Second))
	algorithms := []string{v.server.Type()}
	if v.server.Type() == ssh.KeyAlgoRSA {
		algorithms = []string{ssh.KeyAlgoRSASHA512, ssh.KeyAlgoRSASHA256}
	}
	c, ch, req, err := ssh.NewClientConn(conn, v.addr, &ssh.ClientConfig{
		User: v.user, HostKeyCallback: ssh.FixedHostKey(v.server),
		HostKeyAlgorithms: algorithms,
		Auth:              []ssh.AuthMethod{ssh.PublicKeys(v.signer)},
	})
	if err != nil {
		conn.Close()
		return nil, errors.New("vyos pinned SSH certificate login failed")
	}
	conn.SetDeadline(time.Time{})
	return ssh.NewClient(c, ch, req), nil
}

func (v *vyosSSH) FreshSSH(ctx context.Context) error {
	client, err := v.dial(ctx)
	if err != nil {
		return err
	}
	defer client.Close()
	session, err := client.NewSession()
	if err != nil {
		return errors.New("vyos fresh SSH session failed")
	}
	defer session.Close()
	out, err := session.Output("printf yuba-ca-ok")
	if err != nil || string(out) != "yuba-ca-ok" {
		return errors.New("vyos fresh SSH command failed")
	}
	return nil
}

func connectVyOS(ctx context.Context, cfg *config.VyOS, dir string, env map[string]string) (vyosTxn, error) {
	user, host, _ := strings.Cut(cfg.Address, "@")
	port := cfg.Port
	if port == 0 {
		port = 22
	}
	v := &vyosSSH{addr: net.JoinHostPort(host, strconv.Itoa(port)), user: user}
	if err := v.credentials(ctx, cfg, dir, env); err != nil {
		v.Close()
		return nil, err
	}
	client, err := v.dial(ctx)
	if err != nil {
		v.Close()
		return nil, err
	}
	v.client = client
	v.session, err = client.NewSession()
	if err == nil {
		v.input, err = v.session.StdinPipe()
	}
	var out io.Reader
	if err == nil {
		out, err = v.session.StdoutPipe()
	}
	// Use the vendor's native configuration API in the vyattacfg group.
	// Neither desired state nor credentials appear on a command line.
	const cmd = `sg vyattacfg -c 'exec /usr/bin/python3 -I -u -c "import sys,base64;exec(base64.b64decode(sys.stdin.readline()))"'`
	if err == nil {
		err = v.session.Start(cmd)
	}
	if err == nil {
		_, err = fmt.Fprintln(v.input, base64.StdEncoding.EncodeToString([]byte(vyosNative)))
	}
	if err != nil {
		v.Close()
		return nil, errors.New("vyos could not start native session")
	}
	v.output = json.NewDecoder(io.LimitReader(out, 4<<20))
	return v, nil
}

func (v *vyosSSH) exchange(operation string, input any) (vyosCompare, error) {
	var reply struct {
		vyosCompare
		Step string `json:"step"`
	}
	if json.NewEncoder(v.input).Encode(input) != nil || v.output.Decode(&reply) != nil {
		return vyosCompare{}, fmt.Errorf("vyos %s: no valid router response", operation)
	}
	if reply.Step != operation {
		// Never echo router-controlled text. Its errors can contain secrets.
		switch reply.Step {
		case "unsaved", "pending", "locked", "missing_required", "trust_missing", "native_load", "native_compare":
			if operation == "compare" {
				return vyosCompare{}, fmt.Errorf("vyos %s: %s: %w", operation, reply.Step, ErrPreflightBlocked)
			}
			return vyosCompare{}, fmt.Errorf("vyos %s: %s", operation, reply.Step)
		case "image_missing", "rollback_unsafe":
			if operation == "preflight" || operation == "commit" {
				return vyosCompare{}, fmt.Errorf("vyos %s: %s: %w", operation, reply.Step, ErrPreflightBlocked)
			}
			return vyosCompare{}, fmt.Errorf("vyos %s: %s", operation, reply.Step)
		case "stale":
			// Only pre-commit checks may return "stale"; post-commit uses "commit_unverified".
			if operation == "compare" || operation == "preflight" || operation == "commit" {
				return vyosCompare{}, fmt.Errorf("vyos %s: %s: %w", operation, reply.Step, ErrPreflightBlocked)
			}
			return vyosCompare{}, fmt.Errorf("vyos %s: %s", operation, reply.Step)
		case "not_running", "commit_unverified":
			return vyosCompare{}, fmt.Errorf("vyos %s: %s", operation, reply.Step)
		}
		return vyosCompare{}, fmt.Errorf("vyos %s failed", operation)
	}
	return reply.vyosCompare, nil
}

func (v *vyosSSH) Compare(cfg vyosConfig) (vyosCompare, error) {
	cmp, err := v.exchange("compare", struct {
		vyosConfig
		CA string `json:"ca"`
	}{cfg, base64.StdEncoding.EncodeToString(v.ca.Marshal())})
	if err == nil {
		binding := sha256.Sum256(append(v.server.Marshal(), v.ca.Marshal()...))
		cmp.Trust = hex.EncodeToString(binding[:])
	}
	return cmp, err
}

func (v *vyosSSH) Step(step string) error {
	_, err := v.exchange(step, step)
	return err
}
