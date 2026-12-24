package engine

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"

	"github.com/shedrachokonofua/yuba/internal/config"
)

// ErrOutcomeUnknown marks a change that was sent but never confirmed. Its
// intent stays open: only an operator who inspected the target may clear it.
var ErrOutcomeUnknown = errors.New("outcome unknown, inspect the target and then run `yuba ledger repair`")

// ErrUnverifiedHost refuses a dependent mutation whose NixOS generation has no
// current, complete verification in the ledger.
var ErrUnverifiedHost = errors.New("NixOS generation is not verified")

// ErrRolledBack marks a failed change whose target was observed back on its
// previous state, without new failures.
var ErrRolledBack = errors.New("rolled back and verified")

// verifiedHost is one entry of the host set digest. System stays last: the
// Goose launch script appends the path it observes to the rest of the entry.
type verifiedHost struct {
	Address string `json:"address"`
	Port    uint16 `json:"port"`
	HostKey string `json:"host_key"`
	System  string `json:"system"`
}

// NixOSOutputsSHA256 binds every host name to its verified generation and to
// the pinned machine that ran it. A dependent engine can compare observed
// paths to this receipt before mutation.
func NixOSOutputsSHA256(hosts map[string]config.Host, generations map[string]string) string {
	if len(generations) == 0 {
		return ""
	}
	verified := make(map[string]verifiedHost, len(generations))
	for name, path := range generations {
		h, ok := hosts[name]
		if name == "" || !ok || h.ValidateSSH() != nil || !storePath.MatchString(path) {
			return ""
		}
		verified[name] = newVerifiedHost(h, path)
	}
	raw, _ := json.Marshal(verified) // JSON sorts string map keys.
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func newVerifiedHost(h config.Host, path string) verifiedHost {
	port := h.Port
	if port == 0 {
		port = 22
	}
	return verifiedHost{Address: h.Address, Port: port, HostKey: h.HostKey, System: path}
}

// hostDigestPrefix is the digest input of a single host up to its system path.
func hostDigestPrefix(name string, h config.Host) string {
	raw, _ := json.Marshal(map[string]verifiedHost{name: newVerifiedHost(h, "")})
	return strings.TrimSuffix(string(raw), `"}}`)
}
