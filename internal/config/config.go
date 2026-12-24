package config

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/bmatcuk/doublestar/v4"
	"gopkg.in/yaml.v3"
)

const (
	DefaultConfigFile = "yuba.yml"
	CurrentVersion    = 1
)

type Config struct {
	Version     int                    `yaml:"version"`
	RepoID      string                 `yaml:"repo_id"`
	Ledger      LedgerConfig           `yaml:"ledger"`
	Git         GitConfig              `yaml:"git"`
	Credentials map[string]CredConfig  `yaml:"credentials"`
	Runners     map[string]Runner      `yaml:"runners"`
	Defaults    DefaultsConfig         `yaml:"defaults"`
	Profiles    map[string]Profile     `yaml:"profiles"`
	Stacks      map[string]StackConfig `yaml:"stacks"`

	// Derived metadata (not serialized).
	ConfigPath string `yaml:"-"`
	RepoRoot   string `yaml:"-"`
	ActiveProf string `yaml:"-"`
}

type LedgerConfig struct {
	Backend     string `yaml:"backend"`
	Bucket      string `yaml:"bucket"`
	Region      string `yaml:"region"`
	Endpoint    string `yaml:"endpoint"`
	Prefix      string `yaml:"prefix"`
	SSEKMSKeyID string `yaml:"sse_kms_key_id"`
	LeaseTTL    string `yaml:"lease_ttl"`
	Credential  string `yaml:"credential"`
}

func (l LedgerConfig) ParsedLeaseTTL() time.Duration {
	if l.LeaseTTL == "" {
		return 2 * time.Minute
	}
	d, err := time.ParseDuration(l.LeaseTTL)
	if err != nil || d <= 0 {
		return 2 * time.Minute
	}
	return d
}

type GitConfig struct {
	Remote   string    `yaml:"remote"`
	Mainline string    `yaml:"mainline"`
	WIP      WIPConfig `yaml:"wip"`
}

type WIPConfig struct {
	RefPrefix string   `yaml:"ref_prefix"`
	TTL       string   `yaml:"ttl"`
	Scan      []string `yaml:"scan"`
}

func (w WIPConfig) ParsedTTL() time.Duration {
	if w.TTL == "" {
		return 24 * time.Hour
	}
	d, err := time.ParseDuration(w.TTL)
	if err != nil || d <= 0 {
		return 24 * time.Hour
	}
	return d
}

type CredConfig struct {
	Helper  []string `yaml:"helper"`
	Builtin string   `yaml:"builtin"`
	Profile string   `yaml:"profile"`
	RoleARN string   `yaml:"role_arn"`
	Sign    []string `yaml:"sign"`
}

type Runner struct {
	SSH       string          `yaml:"ssh"`
	Port      int             `yaml:"port"`
	Toolchain ToolchainConfig `yaml:"toolchain"`
}

type ToolchainConfig struct {
	Nix  string `yaml:"nix"`
	Mise bool   `yaml:"mise"`
	Path string `yaml:"path"`
}

type DefaultsConfig struct {
	Runner      string `yaml:"runner"`
	ApprovalTTL string `yaml:"approval_ttl"`
	Approval    string `yaml:"approval"`
	MaxDuration string `yaml:"max_duration"`
}

func (d DefaultsConfig) ParsedApprovalTTL() time.Duration {
	if d.ApprovalTTL == "" {
		return 15 * time.Minute
	}
	dur, err := time.ParseDuration(d.ApprovalTTL)
	if err != nil || dur <= 0 {
		return 15 * time.Minute
	}
	return dur
}

func (d DefaultsConfig) ParsedMaxDuration() time.Duration {
	if d.MaxDuration == "" {
		return 30 * time.Minute
	}
	dur, err := time.ParseDuration(d.MaxDuration)
	if err != nil || dur <= 0 {
		return 30 * time.Minute
	}
	return dur
}

type Profile struct {
	MatchEnv    []string              `yaml:"match_env"`
	Runner      string                `yaml:"runner"`
	Approval    string                `yaml:"approval"`
	Credentials map[string]CredConfig `yaml:"credentials"`
}

type Hook struct {
	On  string   `yaml:"on"`  // "client" | "runner"
	Run []string `yaml:"run"` // strict argv array
}

type HooksConfig struct {
	PrePlan   []Hook `yaml:"pre_plan"`
	PostApply []Hook `yaml:"post_apply"`
}

type InputRepo struct {
	Path         string `yaml:"path"`
	RequireClean *bool  `yaml:"require_clean"`
}

func (i InputRepo) MustBeClean() bool {
	if i.RequireClean == nil {
		return true
	}
	return *i.RequireClean
}

type StackCreds struct {
	Plan  []string `yaml:"plan"`
	Apply []string `yaml:"apply"`
}

type GateConfig struct {
	AllowReplace []string `yaml:"allow_replace"`
	Protect      []string `yaml:"protect"`
}

// Host is one NixOS machine: which system it should run, where it is, and the
// ssh host key that proves the machine at that address is this one.
type Host struct {
	SSHCAFingerprint string   `yaml:"ssh_ca_fingerprint"` // OpenSSH SHA256 fingerprint of the reviewed user CA.
	Probe            []string `yaml:"probe"`              // External probe argv, invoked from the runner.
	Attr             string   `yaml:"attr"`               // flake attribute; defaults to the host's name
	Address          string   `yaml:"address"`            // ssh destination, e.g. root@10.0.0.5
	HostKey          string   `yaml:"host_key"`
	Port             uint16   `yaml:"port"` // Defaults to the OpenSSH port (22).
}

var hostKeyRe = regexp.MustCompile(`^[a-z0-9@.-]+ [A-Za-z0-9+/]+=*$`)

// ValidateSSH checks the SSH destination before constructing a known_hosts file.
func (h Host) ValidateSSH() error {
	if err := h.validateAddress(); err != nil {
		return err
	}
	if !hostKeyRe.MatchString(h.HostKey) {
		return errors.New("host_key must be the host's public ssh key: \"<type> <base64>\"")
	}
	return nil
}

func (h Host) validateAddress() error {
	if h.Address == "" || strings.HasPrefix(h.Address, "-") || strings.ContainsAny(h.Address, " \t\n\r\x00") {
		return fmt.Errorf("address must be an ssh destination (got %q)", h.Address)
	}
	return nil
}

type StackConfig struct {
	ApplyEnabled  bool              `yaml:"apply_enabled"` // Explicit opt-in for non-Tofu engines.
	Engine        string            `yaml:"engine"`        // tofu | nixos | goose | vyos
	Dir           string            `yaml:"dir"`
	StateBucket   string            `yaml:"state_bucket"`
	StateKey      string            `yaml:"state_key"`
	BackendConfig map[string]string `yaml:"backend_config"`
	Flake         string            `yaml:"flake"`
	BuildStore    string            `yaml:"build_store"`
	Hosts         map[string]Host   `yaml:"hosts"`
	Goose         GooseConfig       `yaml:"goose"`
	DependsOn     []string          `yaml:"depends_on"`
	Watch         []string          `yaml:"watch"`
	Inputs        []InputRepo       `yaml:"inputs"`
	Credentials   StackCreds        `yaml:"credentials"`
	Run           string            `yaml:"run"` // local | remote | default
	Runner        string            `yaml:"runner"`
	MaxDuration   string            `yaml:"max_duration"`
	Gate          GateConfig        `yaml:"gate"`
	Hooks         HooksConfig       `yaml:"hooks"`
	VyOS          *VyOS             `yaml:"vyos"`
}

// PreviewOnly keeps each new target gated until its apply path is enabled.
func (s StackConfig) PreviewOnly() bool { return s.Engine != "tofu" && !s.ApplyEnabled }

func (s StackConfig) ParsedMaxDuration(def time.Duration) time.Duration {
	if s.MaxDuration == "" {
		return def
	}
	d, err := time.ParseDuration(s.MaxDuration)
	if err != nil || d <= 0 {
		return def
	}
	return d
}

// Discover walks upward from startDir looking for yuba.yml unless YUBA_CONFIG is set.
func Discover(startDir string) (string, error) {
	if envPath := os.Getenv("YUBA_CONFIG"); envPath != "" {
		abs, err := filepath.Abs(envPath)
		if err != nil {
			return "", err
		}
		if _, err := os.Stat(abs); err != nil {
			return "", fmt.Errorf("YUBA_CONFIG %q: %w", abs, err)
		}
		return abs, nil
	}

	dir, err := filepath.Abs(startDir)
	if err != nil {
		return "", err
	}
	for {
		candidate := filepath.Join(dir, DefaultConfigFile)
		if info, err := os.Stat(candidate); err == nil && !info.IsDir() {
			return candidate, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("no %s found in %s or any parent directory", DefaultConfigFile, startDir)
		}
		dir = parent
	}
}

var envRe = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

func expandEnvOnly(raw []byte) []byte {
	return envRe.ReplaceAllFunc(raw, func(match []byte) []byte {
		name := string(match[2 : len(match)-1])
		if val, ok := os.LookupEnv(name); ok {
			return []byte(val)
		}
		return match
	})
}

// Load parses, validates, and applies profile overlays to yuba.yml.
func Load(path string, profileOverride string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %s: %w", path, err)
	}
	expanded := expandEnvOnly(raw)

	var cfg Config
	dec := yaml.NewDecoder(bytes.NewReader(expanded))
	dec.KnownFields(true)
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}

	absPath, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	cfg.ConfigPath = absPath
	cfg.RepoRoot = filepath.Dir(absPath)

	applyDefaults(&cfg)
	if err := applyProfile(&cfg, profileOverride); err != nil {
		return nil, err
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func applyDefaults(cfg *Config) {
	if cfg.Ledger.Prefix == "" {
		cfg.Ledger.Prefix = "yuba/"
	}
	if !strings.HasSuffix(cfg.Ledger.Prefix, "/") {
		cfg.Ledger.Prefix += "/"
	}
	if cfg.Ledger.LeaseTTL == "" {
		cfg.Ledger.LeaseTTL = "2m"
	}
	if cfg.Git.Remote == "" {
		cfg.Git.Remote = "origin"
	}
	if cfg.Git.Mainline == "" {
		cfg.Git.Mainline = "main"
	}
	if cfg.Git.WIP.RefPrefix == "" {
		cfg.Git.WIP.RefPrefix = "refs/yuba/wip/"
	}
	if !strings.HasSuffix(cfg.Git.WIP.RefPrefix, "/") {
		cfg.Git.WIP.RefPrefix += "/"
	}
	if cfg.Git.WIP.TTL == "" {
		cfg.Git.WIP.TTL = "24h"
	}
	if cfg.Defaults.Approval == "" {
		cfg.Defaults.Approval = "require_tty"
	}
	if cfg.Defaults.ApprovalTTL == "" {
		cfg.Defaults.ApprovalTTL = "15m"
	}
	if cfg.Defaults.MaxDuration == "" {
		cfg.Defaults.MaxDuration = "30m"
	}
}

func applyProfile(cfg *Config, override string) error {
	name := override
	if name == "" {
		// Deterministic sorted order for auto-match.
		names := make([]string, 0, len(cfg.Profiles))
		for k := range cfg.Profiles {
			names = append(names, k)
		}
		sort.Strings(names)
		for _, k := range names {
			p := cfg.Profiles[k]
			for _, envKey := range p.MatchEnv {
				if os.Getenv(envKey) != "" {
					name = k
					break
				}
			}
			if name != "" {
				break
			}
		}
	}
	if name == "" {
		return nil
	}
	p, ok := cfg.Profiles[name]
	if !ok {
		return fmt.Errorf("unknown profile %q", name)
	}
	cfg.ActiveProf = name
	if p.Runner != "" {
		cfg.Defaults.Runner = p.Runner
	}
	if p.Approval != "" {
		cfg.Defaults.Approval = p.Approval
	}
	if len(p.Credentials) > 0 {
		if cfg.Credentials == nil {
			cfg.Credentials = map[string]CredConfig{}
		}
		for k, v := range p.Credentials {
			cfg.Credentials[k] = v
		}
	}
	return nil
}

func (c *Config) Validate() error {
	if c.Version != CurrentVersion {
		return fmt.Errorf("unsupported config version %d (expected %d)", c.Version, CurrentVersion)
	}
	if c.RepoID == "" {
		return errors.New("repo_id is required")
	}
	if c.Ledger.Backend != "s3" {
		return fmt.Errorf("unsupported ledger.backend %q (expected \"s3\")", c.Ledger.Backend)
	}
	if c.Ledger.Bucket == "" {
		return errors.New("ledger.bucket is required")
	}
	if len(c.Stacks) == 0 {
		return errors.New("at least one stack must be defined")
	}
	for name, cred := range c.Credentials {
		hasHelper := len(cred.Helper) > 0
		hasBuiltin := cred.Builtin != ""
		if hasHelper == hasBuiltin {
			return fmt.Errorf("credential %q must set exactly one of helper or builtin", name)
		}
	}
	for name, st := range c.Stacks {
		if st.VyOS != nil && st.Engine != "vyos" {
			return fmt.Errorf("stack %q: vyos settings require engine vyos", name)
		}
		switch st.Engine {
		case "vyos":
			if err := st.VyOS.Validate(); err != nil {
				return fmt.Errorf("stack %q (vyos): %w", name, err)
			}
		case "tofu":
			if st.Dir == "" {
				return fmt.Errorf("stack %q (tofu): dir is required", name)
			}
		case "nixos":
			if st.Flake == "" {
				return fmt.Errorf("stack %q (nixos): flake is required", name)
			}
			if len(st.Hosts) == 0 {
				return fmt.Errorf("stack %q (nixos): at least one host is required", name)
			}
			for hn, h := range st.Hosts {
				if err := h.ValidateNixOS(st.ApplyEnabled); err != nil {
					return fmt.Errorf("stack %q host %q: %w", name, hn, err)
				}
			}
		case "goose":
			if err := st.bindGooseHost(c.Stacks); err != nil {
				return fmt.Errorf("stack %q (goose): %w", name, err)
			}
			c.Stacks[name] = st
		default:
			return fmt.Errorf("stack %q: unsupported engine %q", name, st.Engine)
		}
		for _, dep := range st.DependsOn {
			if _, ok := c.Stacks[dep]; !ok {
				return fmt.Errorf("stack %q depends_on unknown stack %q", name, dep)
			}
		}
		for _, cn := range append(append([]string{}, st.Credentials.Plan...), st.Credentials.Apply...) {
			if _, ok := c.Credentials[cn]; !ok {
				return fmt.Errorf("stack %q references unknown credential %q", name, cn)
			}
		}
		for _, h := range append(append([]Hook{}, st.Hooks.PrePlan...), st.Hooks.PostApply...) {
			if h.On != "client" && h.On != "runner" {
				return fmt.Errorf("stack %q hook must set on: client or runner (got %q)", name, h.On)
			}
			if len(h.Run) == 0 {
				return fmt.Errorf("stack %q hook run must be a non-empty argv array", name)
			}
		}
	}
	// Verify acyclic stack DAG.
	_, err := c.ResolveOrder(c.StackNames())
	return err
}

func (c *Config) StackNames() []string {
	names := make([]string, 0, len(c.Stacks))
	for k := range c.Stacks {
		names = append(names, k)
	}
	sort.Strings(names)
	return names
}

// EffectiveRunner returns ("local", nil) or (runnerName, &Runner) for a stack.
func (c *Config) EffectiveRunner(stackName string, forceLocal, forceRemote bool) (string, *Runner, error) {
	st, ok := c.Stacks[stackName]
	if !ok {
		return "", nil, fmt.Errorf("unknown stack %q", stackName)
	}
	if forceLocal || st.Run == "local" {
		if forceRemote && st.Run == "local" {
			return "", nil, fmt.Errorf("stack %q is configured with run: local (bootstrap protection); refusing --remote", stackName)
		}
		return "local", nil, nil
	}
	rname := st.Runner
	if rname == "" {
		rname = c.Defaults.Runner
	}
	if rname == "" || rname == "local" {
		if forceRemote {
			return "", nil, fmt.Errorf("no remote runner configured for stack %q", stackName)
		}
		return "local", nil, nil
	}
	r, ok := c.Runners[rname]
	if !ok {
		return "", nil, fmt.Errorf("stack %q references unknown runner %q", stackName, rname)
	}
	return rname, &r, nil
}

// ResolveOrder returns the selected stacks sorted in dependency order (dependencies first).
// Returns an error if a cycle exists.
func (c *Config) ResolveOrder(selected []string) ([]string, error) {
	want := make(map[string]bool, len(selected))
	for _, s := range selected {
		if _, ok := c.Stacks[s]; !ok {
			return nil, fmt.Errorf("unknown stack %q", s)
		}
		want[s] = true
	}

	const (
		unvisited = 0
		visiting  = 1
		visited   = 2
	)
	state := map[string]int{}
	var order []string

	var visit func(name string) error
	visit = func(name string) error {
		switch state[name] {
		case visiting:
			return fmt.Errorf("dependency cycle detected involving stack %q", name)
		case visited:
			return nil
		}
		state[name] = visiting
		deps := append([]string{}, c.Stacks[name].DependsOn...)
		sort.Strings(deps)
		for _, dep := range deps {
			if err := visit(dep); err != nil {
				return err
			}
		}
		state[name] = visited
		if want[name] {
			order = append(order, name)
		}
		return nil
	}

	sorted := append([]string{}, selected...)
	sort.Strings(sorted)
	for _, s := range sorted {
		if err := visit(s); err != nil {
			return nil, err
		}
	}
	return order, nil
}

// StackMatchesFile reports whether repo-relative file matches stackName's watch globs
// (or its Dir/** when watch is unset, excluding files owned by a nested child stack Dir).
func (c *Config) StackMatchesFile(stackName, file string) bool {
	st, ok := c.Stacks[stackName]
	if !ok {
		return false
	}
	fileSlash := filepath.ToSlash(filepath.Clean(file))
	if len(st.Watch) > 0 {
		for _, pattern := range st.Watch {
			if ok, err := doublestar.Match(pattern, fileSlash); err == nil && ok {
				return true
			}
		}
		return false
	}
	if st.Dir == "" {
		return false
	}
	stDir := filepath.ToSlash(filepath.Clean(st.Dir))
	if fileSlash != stDir && !strings.HasPrefix(fileSlash, stDir+"/") {
		return false
	}
	// Exclude files that belong to a more specific nested stack directory.
	for otherName, other := range c.Stacks {
		if otherName == stackName || other.Dir == "" {
			continue
		}
		otherDir := filepath.ToSlash(filepath.Clean(other.Dir))
		if strings.HasPrefix(otherDir, stDir+"/") && (fileSlash == otherDir || strings.HasPrefix(fileSlash, otherDir+"/")) {
			return false
		}
	}
	return true
}

// StackMatchesAny reports whether any repo-relative path in files matches stackName.
func (c *Config) StackMatchesAny(stackName string, files []string) bool {
	for _, f := range files {
		if c.StackMatchesFile(stackName, f) {
			return true
		}
	}
	return false
}

// StackAt returns the most specific stack whose directory contains cwd, or "".
func (c *Config) StackAt(cwd string) string {
	rel, err := filepath.Rel(c.RepoRoot, cwd)
	if err != nil || rel == "." || strings.HasPrefix(rel, "..") {
		return ""
	}
	relSlash := filepath.ToSlash(rel)
	bestName := ""
	bestLen := -1
	for _, name := range c.StackNames() {
		st := c.Stacks[name]
		if st.Dir == "" {
			continue
		}
		stDir := filepath.ToSlash(filepath.Clean(st.Dir))
		if (relSlash == stDir || strings.HasPrefix(relSlash, stDir+"/")) && len(stDir) > bestLen {
			bestName = name
			bestLen = len(stDir)
		}
	}
	return bestName
}

// ErrUnmatchedFiles refuses to guess which stacks a change affects.
var ErrUnmatchedFiles = errors.New("cannot infer stacks, no stack watches these changed files")

// DetectStacks infers stacks from cwd (if inside a stack dir) or changed repo-relative file paths.
// A changed file that no stack watches could affect any of them, so the caller must choose.
func (c *Config) DetectStacks(cwd string, changedFiles []string) ([]string, error) {
	if name := c.StackAt(cwd); name != "" {
		return []string{name}, nil
	}

	if len(changedFiles) == 0 {
		return c.ResolveOrder(c.StackNames())
	}

	result, err := c.SelectPaths(changedFiles)
	if err != nil {
		return nil, err
	}
	if len(result.Unmatched) != 0 {
		sort.Strings(result.Unmatched)
		return nil, fmt.Errorf("%w:\n  %s\nName the stacks to run, or pass --changed", ErrUnmatchedFiles, strings.Join(result.Unmatched, "\n  "))
	}
	return result.Stacks, nil
}

// Selection exposes exact watch matches before ledger and host access. An
// unmatched file is not evidence that some other matched stack covers it.
type Selection struct {
	Stacks    []string            `json:"stacks"`
	Matches   map[string][]string `json:"matches"`
	Unmatched []string            `json:"unmatched"`
}

func (c *Config) SelectPaths(files []string) (Selection, error) {
	result := Selection{Stacks: []string{}, Matches: map[string][]string{}, Unmatched: []string{}}
	selected := []string{}
	for _, file := range files {
		if !filepath.IsLocal(file) || filepath.ToSlash(filepath.Clean(file)) != file || file == "." {
			return Selection{}, fmt.Errorf("expected a repository-relative file, got %q", file)
		}
		if _, ok := result.Matches[file]; ok {
			continue
		}
		result.Matches[file] = []string{}
		for _, name := range c.StackNames() {
			if c.StackMatchesFile(name, file) {
				result.Matches[file] = append(result.Matches[file], name)
				selected = append(selected, name)
			}
		}
		if len(result.Matches[file]) == 0 {
			result.Unmatched = append(result.Unmatched, file)
		}
	}
	if len(selected) > 0 {
		order, err := c.ResolveOrder(selected)
		if err != nil {
			return Selection{}, err
		}
		result.Stacks = order
	}
	return result, nil
}
