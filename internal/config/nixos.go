package config

import (
	"encoding/base64"
	"errors"
	"regexp"
	"strings"

	"golang.org/x/crypto/ssh"
)

// The address is also a Nix store URI authority during copy. Do not let an
// address supply Nix settings, an alternate SSH command or a filesystem path.
var nixosAddress = regexp.MustCompile(`^root@[a-zA-Z0-9][a-zA-Z0-9.-]*$`)

// ValidateNixOS checks the stricter requirements for a mutating host before
// any of the hosts in a multi-host plan can be changed.
func (h Host) ValidateNixOS(apply bool) error {
	// A preview may be declared before its key is known. Connecting never is:
	// every SSH operation calls ValidateSSH itself.
	validate := h.ValidateSSH
	if !apply && h.HostKey == "" {
		validate = h.validateAddress
	}
	if err := validate(); err != nil {
		return err
	}

	digest, ok := strings.CutPrefix(h.SSHCAFingerprint, "SHA256:")
	raw, err := base64.RawStdEncoding.Strict().DecodeString(digest)
	if !ok || err != nil || len(raw) != 32 || len(digest) != 43 {
		return errors.New("ssh_ca_fingerprint must be an OpenSSH SHA256 fingerprint")
	}
	if !apply {
		return nil
	}
	if !nixosAddress.MatchString(h.Address) {
		return errors.New("NixOS apply requires root@<host> without URI settings")
	}
	if _, _, _, _, err := ssh.ParseAuthorizedKey([]byte(h.HostKey)); err != nil {
		return errors.New("invalid NixOS host_key")
	}
	if len(h.Probe) == 0 || strings.TrimSpace(h.Probe[0]) == "" {
		return errors.New("NixOS apply requires an external probe argv")
	}
	for _, arg := range h.Probe {
		if strings.ContainsRune(arg, 0) {
			return errors.New("invalid NixOS probe argument")
		}
	}
	return nil
}
