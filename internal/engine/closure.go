package engine

import (
	"maps"
	"path"
	"regexp"
	"slices"
	"strings"
)

// ClosureDiff compares two system closures by store path names alone, so it
// needs neither closure's contents.
type ClosureDiff struct {
	Packages NameDiff `json:"packages"`
	Units    NameDiff `json:"units"` // systemd unit files whose content differs
	Files    NameDiff `json:"files"` // other generated files, scripts and directories
}

type NameDiff struct {
	Added   []string `json:"added,omitempty"`
	Removed []string `json:"removed,omitempty"`
	Changed []string `json:"changed,omitempty"`
	Rebuilt []string `json:"rebuilt,omitempty"` // same version, different build
}

var (
	// Like Nix, take the version to start at the first dash before a digit.
	versioned = regexp.MustCompile(`^(.+?)-([0-9].*)$`)
	outputs   = regexp.MustCompile(`-(bin|lib|dev|man|doc|info|out|data|debug)$`)
)

// DiffClosures compares the closures of two systems.
func DiffClosures(before, after []string) *ClosureDiff {
	was, now := byName(before), byName(after)
	d := &ClosureDiff{}
	names := map[string]bool{}
	for n := range was {
		names[n] = true
	}
	for n := range now {
		names[n] = true
	}
	for _, name := range slices.Sorted(maps.Keys(names)) {
		a, b := was[name], now[name]
		va, vb := a.versionList(), b.versionList()
		group, label := &d.Packages, name
		if va == "" && vb == "" {
			group = &d.Files
			if unit, ok := strings.CutPrefix(name, "unit-"); ok {
				group, label = &d.Units, unit
			}
		}
		switch {
		case maps.Equal(a.paths, b.paths):
		case len(a.paths) == 0:
			group.Added = append(group.Added, strings.TrimSpace(label+" "+vb))
		case len(b.paths) == 0:
			group.Removed = append(group.Removed, strings.TrimSpace(label+" "+va))
		case va != vb:
			group.Changed = append(group.Changed, label+" "+orNone(va)+" -> "+orNone(vb))
		case group == &d.Packages:
			group.Rebuilt = append(group.Rebuilt, label+" "+va)
		default:
			group.Changed = append(group.Changed, label)
		}
	}
	return d
}

type variants struct{ paths, versions map[string]bool }

func (v variants) versionList() string {
	return strings.Join(slices.Sorted(maps.Keys(v.versions)), ", ")
}

func byName(closure []string) map[string]variants {
	m := map[string]variants{}
	for _, p := range closure {
		_, name, _ := strings.Cut(path.Base(p), "-")
		version := ""
		if !strings.HasPrefix(name, "unit-") {
			if parts := versioned.FindStringSubmatch(name); parts != nil {
				name, version = parts[1], outputs.ReplaceAllString(parts[2], "")
			}
		}
		v, ok := m[name]
		if !ok {
			v = variants{paths: map[string]bool{}, versions: map[string]bool{}}
			m[name] = v
		}
		v.paths[p] = true
		if version != "" {
			v.versions[version] = true
		}
	}
	return m
}

func orNone(s string) string {
	if s == "" {
		return "(no version)"
	}
	return s
}
