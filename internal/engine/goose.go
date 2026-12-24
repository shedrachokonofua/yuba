package engine

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/shedrachokonofua/yuba/internal/config"
	"github.com/shedrachokonofua/yuba/internal/ledger"
)

// GooseAdapter uses the NixOS-installed helper over fresh pinned SSH. Plan is
// read-only, including on a host that has never had a goose version table.
type GooseAdapter struct{}

const gooseHelper = "/run/current-system/sw/bin/yuba-clickhouse-goose"

func (*GooseAdapter) Name() string { return "goose" }

func (*GooseAdapter) Version(context.Context, map[string]string) (string, error) {
	// The CLI lives on the target. Plan binds its observed version separately.
	return "goose-host-v1", nil
}

type goosePlan struct {
	Host            string
	ActivationStack string
	Target          config.Host
	Running         string
	Dir             string
	Bundle          gooseBundle
	Installed       string
	Version         string
	Current         int64
}

var gooseObservation = regexp.MustCompile(`^v1 ([0-9]+\.[0-9]+\.[0-9]+) ([0-9a-f]{64}) (0|[1-9][0-9]{0,17})$`)
var hostDigest = regexp.MustCompile(`^[0-9a-f]{64}$`)

// Each phase takes the same host lock as NixOS activation and checks the
// selected boot entry. A test generation may expose the right SQL before its
// activation is confirmed. Neither it nor a subsequent switch is acceptable.
// Before a mutation, observe also compares the running system with the digest
// from NixOSOutputsSHA256, so a stale one never reaches the database helper.
const gooseLaunch = `
if [[ $1 == observe ]]; then
    printf '%s\n' "$running"
    if [[ $# -gt 1 ]]; then
        verified=$(printf '%s%s"}}' "$2" "$running" | sha256sum)
        [[ ${verified%% *} == "$3" ]] || { echo unverified; exit 0; }
    fi
    if [[ -x ` + gooseHelper + ` ]]; then
        exec ` + gooseHelper + ` observe
    fi
    echo missing
    exit 0
fi
[[ $running == "$2" ]]
exec ` + gooseHelper + ` "$1" <<< "$3 $4 $5 $6"
`

func (p goosePlan) call(ctx context.Context, env map[string]string, phase, verified string) ([]byte, error) {
	command := "bash -s -- " + phase
	if verified != "" {
		command += fmt.Sprintf(" '%s' %s", hostDigestPrefix(p.Host, p.Target), verified)
	}
	if phase != "observe" {
		// Only validated store paths, versions and a SHA cross the remote
		// shell boundary. The CLI and SQL live in the promoted generation.
		expected := p.Bundle.Last
		if phase == "up" {
			expected = p.Current
		}
		if !storePath.MatchString(p.Running) || !gooseObservation.MatchString(fmt.Sprintf("v1 %s %s %d", p.Version, p.Bundle.Digest, expected)) {
			return nil, errors.New("invalid Goose activation identity")
		}
		command += fmt.Sprintf(" '%s' %s %s %d %d", p.Running, p.Version, p.Bundle.Digest, expected, p.Bundle.Last)
	}
	return pinnedSSH(ctx, p.Target, append(os.Environ(), mergeEnv(env)...), command, nixosReady+gooseLaunch)
}

func (p goosePlan) request(ctx context.Context, env map[string]string, phase string) error {
	out, err := p.call(ctx, env, phase, "")
	if err != nil {
		return fmt.Errorf("goose %s on %s: %w", phase, p.Host, err)
	}
	if string(out) != fmt.Sprintf("ok %d\n", p.Bundle.Last) {
		return fmt.Errorf("goose %s on %s: invalid confirmation", phase, p.Host)
	}
	return nil
}

func (g *GooseAdapter) Plan(ctx context.Context, st config.StackConfig, opts PlanOptions) (*PlanArtifact, *PlanSummary, error) {
	if len(opts.Targets) > 0 || opts.Fast {
		return nil, nil, errors.New("goose requires a full ordered plan without individual targets")
	}
	b, err := readGooseBundle(opts.WorkDir, st.Dir)
	if err != nil {
		return nil, nil, err
	}
	p := goosePlan{Host: st.Goose.Host, ActivationStack: st.Goose.ActivationStack, Target: st.Goose.Target, Dir: st.Dir, Bundle: b}
	var verified string
	if opts.Mode != ModePlan {
		if verified = st.Goose.VerifiedHostSHA256; !hostDigest.MatchString(verified) {
			return nil, nil, fmt.Errorf("goose on %s: %w by %q", p.Host, ErrUnverifiedHost, p.ActivationStack)
		}
		// Its fields have a fixed, shell-safe format once they are valid.
		if err := p.Target.ValidateNixOS(true); err != nil {
			return nil, nil, err
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	out, err := p.call(ctx, opts.Env, "observe", verified)
	if err != nil {
		return nil, nil, fmt.Errorf("goose observation on %s: %w", p.Host, err)
	}
	running, observed, ok := strings.Cut(string(out), "\n")
	if !ok || !storePath.MatchString(running) {
		return nil, nil, errors.New("goose needs an activated, bootable NixOS generation")
	}
	if observed == "unverified\n" {
		return nil, nil, fmt.Errorf("goose on %s: running %w by %q", p.Host, ErrUnverifiedHost, p.ActivationStack)
	}
	p.Running = running
	if m := gooseObservation.FindStringSubmatch(strings.TrimSpace(observed)); m != nil {
		p.Version, p.Installed = m[1], m[2]
		p.Current, err = strconv.ParseInt(m[3], 10, 64)
		if err != nil || p.Current > b.Last || (p.Current > 0 && p.Current < b.First) {
			return nil, nil, errors.New("goose history is outside the reviewed migration range (no downgrade)")
		}
	} else if observed != "missing\n" {
		return nil, nil, errors.New("invalid goose observation")
	}

	sum := &PlanSummary{PreviewOnly: !st.ApplyEnabled}
	addr := "goose." + p.Host
	if p.Installed != b.Digest {
		// NixOS must activate the candidate before the migration can be
		// authorized. A bootstrap plan never guesses the database version.
		if opts.Mode != ModePlan {
			return nil, nil, errors.New("activate and verify the matching NixOS migration bundle before applying goose")
		}
		sum.Unknown++
		sum.PreviewOnly = true
		sum.Changes = append(sum.Changes, ledger.RedactedChange{
			Address: addr, Type: "goose_bundle", Actions: []string{"unknown"},
			Attributes: []string{"requires NixOS activation and a fresh migration plan"},
		})
	} else if p.Current == b.Last && opts.Mode == ModePlan {
		// A previous attempt may have completed DDL but lost a probe or a
		// receipt. Never turn the version number alone into verified success.
		for _, phase := range []string{"status", "sample"} {
			if err := p.request(ctx, opts.Env, phase); err != nil {
				return nil, nil, err
			}
		}
	} else {
		for n := max(b.First, p.Current+1); n <= b.Last; n++ {
			sum.Add++
			sum.Changes = append(sum.Changes, ledger.RedactedChange{
				Address: fmt.Sprintf("%s.%d", addr, n), Type: "goose_migration", Actions: []string{"create"},
				Attributes: []string{"forward only, host rollback does not undo database changes"},
			})
		}
	}

	data, err := json.Marshal(p)
	if err != nil {
		return nil, nil, err
	}
	sum.PlanSHA256 = fmt.Sprintf("%x", sha256.Sum256(data))
	return &PlanArtifact{Data: data, SHA256: sum.PlanSHA256, EngineVersion: p.Version, FullRefresh: p.Installed == b.Digest}, sum, nil
}

func (*GooseAdapter) Apply(ctx context.Context, st config.StackConfig, art *PlanArtifact, opts ApplyOptions) (*ApplyResult, error) {
	if !st.ApplyEnabled || opts.Record == nil {
		return nil, errors.New("goose requires explicit apply_enabled and durable receipts")
	}
	if err := st.Goose.Target.ValidateNixOS(true); err != nil {
		return nil, err
	}
	var p goosePlan
	if art == nil || !art.FullRefresh || art.Targeted || fmt.Sprintf("%x", sha256.Sum256(art.Data)) != art.SHA256 ||
		json.Unmarshal(art.Data, &p) != nil || p.Host != st.Goose.Host || p.Dir != st.Dir ||
		p.ActivationStack == "" || p.ActivationStack != st.Goose.ActivationStack ||
		!reflect.DeepEqual(p.Target, st.Goose.Target) || !storePath.MatchString(p.Running) ||
		p.Installed != p.Bundle.Digest || p.Current > p.Bundle.Last {
		return nil, errors.New("invalid or stale goose plan")
	}
	// A matching package does not prove the activated host passed its probes.
	// The pinned dependency must cover this exact name and boot generation.
	want := NixOSOutputsSHA256(map[string]config.Host{p.Host: p.Target}, map[string]string{p.Host: p.Running})
	if want == "" || st.Goose.VerifiedHostSHA256 != want {
		return nil, fmt.Errorf("goose on %s: %w by %q", p.Host, ErrUnverifiedHost, p.ActivationStack)
	}
	bundle, err := readGooseBundle(opts.WorkDir, st.Dir)
	if err != nil || bundle != p.Bundle {
		return nil, errors.New("goose migration or verification input changed after planning")
	}

	res := &ApplyResult{}
	if p.Current < p.Bundle.Last {
		if err := opts.Record(p.Host, "goose_apply", "unknown"); err != nil {
			return res, err
		}
		if err := p.request(ctx, opts.Env, "up"); err != nil {
			// An interrupted up-to may have committed some or all DDL. Never
			// manufacture a failed/rolled-back receipt or retry it here.
			res.FailedAddrs = []string{"goose." + p.Host}
			res.Err = fmt.Errorf("goose migration: %w: %w", ErrOutcomeUnknown, err)
			return res, res.Err
		}
		for n := max(p.Bundle.First, p.Current+1); n <= p.Bundle.Last; n++ {
			res.AppliedAddrs = append(res.AppliedAddrs, fmt.Sprintf("goose.%s.%d", p.Host, n))
		}
		if err := opts.Record(p.Host, "goose_apply", "succeeded"); err != nil {
			return res, err
		}
	}
	for _, phase := range []string{"status", "sample"} {
		err := p.request(ctx, opts.Env, phase)
		outcome := "succeeded"
		if err != nil {
			outcome = "failed"
		}
		if err := errors.Join(err, opts.Record(p.Host, "goose_"+phase, outcome)); err != nil {
			res.Err = err
			return res, err
		}
	}
	res.OutputsSHA256 = p.Bundle.Digest
	return res, nil
}
