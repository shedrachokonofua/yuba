package engine

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/shedrachokonofua/yuba/internal/config"
	"golang.org/x/crypto/ssh"
)

// TestNixOSDisposableGuest runs only inside the local QEMU rehearsal harness.
// The ephemeral guest's signed login key is held in its dedicated ssh-agent.
func TestNixOSDisposableGuest(t *testing.T) {
	dir := os.Getenv("YUBA_NIXOS_VM")
	if dir == "" {
		t.Skip("requires the disposable NixOS QEMU guest")
	}
	if !filepath.IsAbs(dir) || os.Getenv("SSH_AUTH_SOCK") != filepath.Join(dir, "agent.sock") {
		t.Fatal("expected the isolated guest SSH agent")
	}
	read := func(name string) string {
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		return strings.TrimSpace(string(b))
	}
	ca, _, _, _, err := ssh.ParseAuthorizedKey([]byte(read("userCA.pub")))
	if err != nil {
		t.Fatal(err)
	}
	mode := os.Getenv("YUBA_VM_CASE")
	from, to, probe := "A", "B", "B"
	switch mode {
	case "unchanged":
		to, probe = from, from
	case "probe-failure", "new-unit", "stage-crash":
		probe = "wrong"
	case "broken-ssh":
		to, probe = "C", "C"
	case "success", "race", "ledger-loss", "kill-pre", "kill-post", "wrong-pin", "wrong-ca", "promotion-crash",
		"existing-unit", "cancel-probe", "superseded", "lost-confirm":
	case "reverse":
		from, to, probe = "B", "A", "A"
	default:
		t.Fatal("choose a named drill")
	}
	host := config.Host{
		Attr: to, Address: "root@127.0.0.1", Port: 25422, HostKey: strings.TrimPrefix(read("guest.hosts"), "yuba-lab "),
		SSHCAFingerprint: ssh.FingerprintSHA256(ca), Probe: []string{filepath.Join(dir, "probe"), probe},
	}
	if os.Getenv("YUBA_NIXOS_LXC") == "1" {
		host.Port = 25523
	}
	st := config.StackConfig{ApplyEnabled: true, Engine: "nixos", Flake: "path:" + dir + "/flake#nixosConfigurations", BuildStore: "file://" + dir + "/cache", Hosts: map[string]config.Host{"guest": host}}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	name, err := pinnedSSH(ctx, host, os.Environ(), "hostname", "")
	if err != nil || string(name) != "yuba-lab\n" {
		t.Fatalf("disposable host check failed %v", err)
	}
	if host.Port == 25523 {
		output, err := pinnedSSH(ctx, host, os.Environ(), "systemd-detect-virt --container && systemctl is-active sshd.service sshd.socket", "")
		if err != nil || string(output) != "lxc\ninactive\nactive\n" {
			t.Fatalf("expected socket-activated LXC: %q %v", output, err)
		}
		fmt.Println("lxc sshd.service=inactive sshd.socket=active")
	}
	if mode == "wrong-pin" {
		bad := host
		bad.HostKey = strings.TrimSpace(string(ssh.MarshalAuthorizedKey(ca)))
		if _, err := pinnedSSH(ctx, bad, os.Environ(), "true", ""); err == nil {
			t.Fatal("mismatched SSH pin accepted")
		}
		a := nixosAttempt{host: bad, env: os.Environ(), plan: HostPlan{Candidate: read("B.path")}}
		if err := a.copy(ctx, st.BuildStore); err == nil {
			t.Fatal("Nix copy accepted the wrong host key")
		}
		fmt.Println("fresh SSH and nix copy both refused a different host key")
		return
	}
	if mode == "wrong-ca" {
		key, _, _, _, err := ssh.ParseAuthorizedKey([]byte(host.HostKey))
		if err != nil {
			t.Fatal(err)
		}
		host.SSHCAFingerprint = ssh.FingerprintSHA256(key)
		st.Hosts["guest"] = host
	}
	t.Setenv("SSH_CA_PUBKEY", "")
	adapter := &NixOSAdapter{rollbackWindow: 18 * time.Second}
	art, summary, err := adapter.Plan(ctx, st, PlanOptions{WorkDir: dir, Mode: ModePlan})
	if mode == "wrong-ca" {
		if err == nil || !strings.Contains(err.Error(), "mismatched candidate SSH user CA") {
			t.Fatalf("expected untrusted candidate rejection: %v", err)
		}
		fmt.Println("plan refused a different user CA")
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	plan := summary.Hosts[0]
	if plan.Running != read(from+".path") || plan.Profile != plan.Running || plan.Boot != plan.Profile || plan.Candidate != read(to+".path") {
		t.Fatalf("unexpected preview %+v", plan)
	}
	fmt.Printf("plan=%s status=%s running=%s candidate=%s\n", art.SHA256[:12], plan.Status, plan.Running[11:19], plan.Candidate[11:19])
	fmt.Printf("drill=%s current=%s candidate=%s\n", mode, from, to)
	admin := func(script string) string {
		out, err := pinnedSSH(ctx, host, os.Environ(), "bash -se", script)
		if err != nil {
			t.Fatalf("fixture command failed %v", err)
		}
		return strings.TrimSpace(string(out))
	}
	var stale string
	if mode == "race" {
		stale = admin("cut -d' ' -f1 /var/lib/yuba/nixos/state")
		if raw, err := hex.DecodeString(stale); err != nil || len(raw) != 16 {
			t.Fatalf("invalid stale attempt ID")
		}

	}
	var originalState string
	const stateDigest = "if [[ -e /var/lib/yuba/nixos/state ]]; then sha256sum /var/lib/yuba/nixos/state; fi"
	if mode == "unchanged" {
		originalState = admin(stateDigest)
		got := admin(nixosReady + `exec bash -c 'test -e /proc/$$/fd/9 && ! flock -n /run/lock/yuba-nixos.lock true && echo "$1"' bash "$running"`)
		if got != plan.Running {
			t.Fatal("readiness lost its lock through exec")
		}
		fmt.Println("dependent step verified the boot target and retained FD 9")
	}
	var checkpoints []string
	var sink *httptest.Server
	if mode == "ledger-loss" {
		sink = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }))
		defer sink.Close()
	}
	opts := ApplyOptions{WorkDir: dir, Out: os.Stdout, Record: func(target, phase, outcome string) error {
		fmt.Printf("checkpoint %s %s %s\n", target, phase, outcome)
		checkpoints = append(checkpoints, phase+"="+outcome)
		if outcome == "succeeded" {
			if mode == "probe-failure" && phase == "stage" {
				_, err := pinnedSSH(ctx, host, os.Environ(), "bash -s", nixosReady+"echo unsafe")
				var exit *exec.ExitError
				if !errors.As(err, &exit) || exit.ExitCode() != 1 {
					t.Fatalf("pending attempt escaped readiness guard: %v", err)
				}
				fmt.Println("dependent step refused while armed before activation")
			}
			if mode == "promotion-crash" && phase == "probe" {
				fmt.Println(admin(`set -eu
cd /var/lib/yuba/nixos
read -r id phase old new _ <state
[[ $phase == tested ]]
bash watch confirm "$id" &
promoter=$!
while kill -0 "$promoter" 2>/dev/null; do
    if [[ $(readlink -e /nix/var/nix/profiles/system) == "$new" ]]; then
        kill -9 "$promoter"
        break
    fi
done
wait "$promoter" || [[ $? == 137 ]]
read -r after phase _ <state
[[ $id == "$after" && $phase == promoting ]]
echo "promoter killed with new profile and pending recovery"
for i in {1..36}; do
    read -r after phase _ <state
    [[ $phase == rolled_back ]] && break
    sleep 1
done
[[ $id == "$after" && $phase == rolled_back ]]
echo "interrupted promotion recovered by watchdog"
`))
			}
			if mode == "race" && phase == "probe" {
				fmt.Println(admin(`set -eu
cd /var/lib/yuba/nixos
read -r id phase old new fingerprint boot deadline <state
[[ $phase == tested && $id != "` + stale + `" ]]
if bash watch confirm "` + stale + `"; then exit 1; fi
echo "stale confirm rejected while current=$id"
while read -r seconds _ </proc/uptime && (( ${seconds%.*} < deadline )); do sleep .02; done
systemctl start yuba-nixos-rollback.service &
watcher=$!
if bash watch confirm "$id"; then exit 1; fi
wait "$watcher"
# If confirm held the lock at this tick, the next tick handles recovery.
for i in {1..12}; do
    read -r after phase _ <state
    [[ $phase == rolled_back ]] && break
    sleep 1
done
[[ $phase == rolled_back && $after == "$id" ]]
echo "timeout race rejected expired confirm deadline=$deadline state=$phase"
`))
			}

			if mode == "kill-pre" && phase == "stage" || mode == "kill-post" && phase == "activate" {
				self, err := os.FindProcess(os.Getpid())
				if err != nil {
					t.Fatal(err)
				}
				if err := self.Kill(); err != nil {
					t.Fatal(err)
				}
			}
		}
		if sink != nil {
			if phase == "probe" {
				sink.Close()
			}
			resp, err := sink.Client().Post(sink.URL, "text/plain", strings.NewReader(target+" "+phase+" "+outcome))
			if err != nil {
				return fmt.Errorf("test ledger unreachable: %w", err)
			}
			resp.Body.Close()
		}
		return nil
	}}
	if mode == "cancel-probe" {
		adapter.rollbackWindow = 40 * time.Second
	}
	checkFault := vmRecoveryFault(t, ctx, cancel, mode, host, plan, &opts)
	result, err := adapter.Apply(ctx, st, art, opts)
	checkFault()
	fmt.Printf("drill=%s applied=%v failed=%v err=%v\n", mode, result.AppliedAddrs, result.FailedAddrs, err)
	if checkVMReceipts(t, mode, err, checkpoints) {
		if result.OutputsSHA256 != "" {
			t.Fatal("failed run emitted generation proof")
		}
		return
	}
	if mode == "unchanged" && (len(result.AppliedAddrs) != 0 || admin(stateDigest) != originalState) {
		t.Fatal("no-op modified state")
	}
	if err == nil && result.OutputsSHA256 != NixOSOutputsSHA256(st.Hosts, map[string]string{"guest": plan.Candidate}) {
		t.Fatal("missing verified generation evidence")
	}
	if err != nil {
		t.Fatal(err)
	}
}
