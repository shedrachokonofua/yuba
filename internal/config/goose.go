package config

import (
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
)

// Goose runs on the activated NixOS host. There is no second SSH identity,
// configurable shell command or database credential in yuba.yml.
type GooseConfig struct {
	Host   string `yaml:"host"`
	Target Host   `yaml:"-" json:"-"`
}

var gooseHostName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}$`)

func (st *StackConfig) bindGooseHost(stacks map[string]StackConfig) error {
	if !filepath.IsLocal(st.Dir) || filepath.Clean(st.Dir) != st.Dir {
		return errors.New("dir must be a clean repo-relative path")
	}
	if !gooseHostName.MatchString(st.Goose.Host) || len(st.Hosts) != 0 {
		return errors.New("set goose.host to the NixOS host name, without a separate hosts map")
	}
	var target Host
	for _, dep := range st.DependsOn {
		s := stacks[dep]
		h, ok := s.Hosts[st.Goose.Host]
		if s.Engine != "nixos" || !ok {
			continue
		}
		if target.Address != "" {
			return fmt.Errorf("multiple NixOS dependencies own host %q", st.Goose.Host)
		}
		if st.ApplyEnabled && !s.ApplyEnabled {
			return fmt.Errorf("NixOS dependency %q is preview-only", dep)
		}
		if err := h.ValidateNixOS(st.ApplyEnabled); err != nil {
			return err
		}
		target = h
	}
	if target.Address == "" {
		return fmt.Errorf("depends_on must include the NixOS stack owning host %q", st.Goose.Host)
	}
	st.Goose.Target = target
	return nil
}
