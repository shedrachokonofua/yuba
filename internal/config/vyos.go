package config

import (
	"errors"
	"net"
	"path/filepath"
	"regexp"
	"strings"
)

// VyOS describes one atomic router configuration and the external check that
// must succeed before confirming it. The user CA and server key are distinct.
type VyOS struct {
	Address string   `yaml:"address"`
	Port    int      `yaml:"port,omitempty"`
	HostKey string   `yaml:"host_key,omitempty"` // or YUBA_VYOS_HOST_KEY
	UserCA  string   `yaml:"user_ca"`            // public key file relative to the repository root
	Render  []string `yaml:"render"`
	Probe   []string `yaml:"probe"`
}

var vyosName = regexp.MustCompile(`^[a-zA-Z0-9_][a-zA-Z0-9_.-]*$`)

func (v *VyOS) Validate() error {
	if v == nil {
		return errors.New("vyos settings are required")
	}
	user, host, ok := strings.Cut(v.Address, "@")
	if !ok || !vyosName.MatchString(user) || !(vyosName.MatchString(host) || net.ParseIP(host) != nil) {
		return errors.New("address must be user@host")
	}
	if v.Port < 0 || v.Port > 65535 {
		return errors.New("invalid port")
	}
	if v.HostKey != "" && !hostKeyRe.MatchString(v.HostKey) {
		return errors.New("host_key must be an SSH public key")
	}
	if !filepath.IsLocal(v.UserCA) || filepath.Clean(v.UserCA) == "." {
		return errors.New("user_ca must be a relative path under the repository root")
	}
	for _, cmd := range [][]string{v.Render, v.Probe} {
		if len(cmd) == 0 || strings.TrimSpace(cmd[0]) == "" {
			return errors.New("render and probe argv are required")
		}
		for _, arg := range cmd {
			if strings.ContainsRune(arg, 0) {
				return errors.New("invalid command argument")
			}
		}
	}
	return nil
}
