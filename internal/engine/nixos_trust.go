package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"strings"

	"github.com/shedrachokonofua/yuba/internal/config"
	"golang.org/x/crypto/ssh"
)

// Only query public inputs. The output path ties this evaluation to the exact
// system built just before it, even when a mutable flake is being inspected.
const evalTrust = `cfg: {
  system = cfg.system.build.toplevel.outPath;
  enabled = cfg.services.openssh.enable;
  setting = cfg.services.openssh.settings.TrustedUserCAKeys or null;
  extra = cfg.services.openssh.extraConfig or "";
  key = cfg.environment.etc."ssh/ca_user_key.pub".text or null;
}`

const caFile = "/etc/ssh/ca_user_key.pub"

type nixosTrust struct {
	System  string
	Enabled bool
	Setting string
	Extra   string
	Key     string
}

func verifyNixOSTrust(ctx context.Context, st config.StackConfig, p HostPlan, dir string, env []string) error {
	cmd := exec.CommandContext(ctx, "nix", "--extra-experimental-features", "nix-command flakes", "eval", "--json", "--no-update-lock-file", "--option", "pure-eval", "true", "--apply", evalTrust, fmt.Sprintf("%s.%q.config", st.Flake, p.Attr))
	cmd.Dir, cmd.Env = dir, env
	out, err := cmd.Output()
	if err != nil {
		return fmt.Errorf("evaluate SSH user CA for %s: %w", p.Name, err)
	}
	var trust nixosTrust
	if json.Unmarshal(out, &trust) != nil || trust.System != p.Candidate || !trust.Enabled {
		return errors.New("candidate does not match an SSH-enabled configuration")
	}
	if trust.Setting != "" && trust.Setting != caFile {
		return errors.New("unexpected sshd TrustedUserCAKeys setting")
	}
	for _, line := range strings.Split(trust.Extra, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 || !strings.EqualFold(fields[0], "TrustedUserCAKeys") {
			continue
		}
		if len(fields) != 2 || fields[1] != caFile || trust.Setting != "" {
			return errors.New("ambiguous sshd TrustedUserCAKeys directive")
		}
		trust.Setting = fields[1]
	}
	if trust.Setting != caFile {
		return errors.New("candidate sshd lacks the reviewed TrustedUserCAKeys file")
	}
	key := bytes.TrimSpace([]byte(trust.Key))
	pub, _, options, rest, err := ssh.ParseAuthorizedKey(key)
	if err != nil || bytes.ContainsAny(key, "\r\n") || len(options) != 0 || len(rest) != 0 || ssh.FingerprintSHA256(pub) != p.SSHCAFingerprint {
		return errors.New("missing or mismatched candidate SSH user CA")
	}
	return nil
}
