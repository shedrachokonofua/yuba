package engine

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
)

// ErrUnverifiedHost refuses a dependent mutation whose NixOS generation has no
// current, complete verification in the ledger.
var ErrUnverifiedHost = errors.New("NixOS generation is not verified")

// NixOSOutputsSHA256 binds every host name to its verified generation. A
// dependent engine can compare observed paths to this receipt before mutation.
func NixOSOutputsSHA256(generations map[string]string) string {
	if len(generations) == 0 {
		return ""
	}
	for name, path := range generations {
		if name == "" || !storePath.MatchString(path) {
			return ""
		}
	}
	raw, _ := json.Marshal(generations) // JSON sorts string map keys.
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}
