package config

import (
	"crypto/ed25519"
	"testing"

	"golang.org/x/crypto/ssh"
)

func TestNixOSApplyConfig(t *testing.T) {
	pub, _, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	key, err := ssh.NewPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	valid := Host{Address: "root@node", HostKey: string(ssh.MarshalAuthorizedKey(key)), SSHCAFingerprint: ssh.FingerprintSHA256(key), Probe: []string{"dig", "@node"}}
	valid.HostKey = valid.HostKey[:len(valid.HostKey)-1]
	if err := valid.ValidateNixOS(true); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*Host){
		"no ca":            func(h *Host) { h.SSHCAFingerprint = "" },
		"bad ca":           func(h *Host) { h.SSHCAFingerprint += "\n" },
		"missing probe":    func(h *Host) { h.Probe = nil },
		"empty probe":      func(h *Host) { h.Probe = []string{" "} },
		"invalid host key": func(h *Host) { h.HostKey = "ssh-ed25519 AAAA" },
		"unprivileged":     func(h *Host) { h.Address = "user@node" },
		"uri setting":      func(h *Host) { h.Address = "root@node?ssh-key=/tmp/x" },
	} {
		t.Run(name, func(t *testing.T) {
			h := valid
			change(&h)
			if err := h.ValidateNixOS(true); err == nil {
				t.Error("unsafe config accepted")
			}
		})
	}
}
