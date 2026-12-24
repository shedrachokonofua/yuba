package engine

import (
	"context"
	_ "embed"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/shedrachokonofua/yuba/internal/config"
)

//go:embed testdata/nixos/fail-unit.sh
var fixtureFailedUnit string

// Inject faults only after the loopback guest, host pin and exact fixture plan
// have been verified. Separate client cancellation from host-side recovery.
func vmRecoveryFault(t *testing.T, ctx context.Context, cancel context.CancelFunc, mode string, h config.Host, p HostPlan, opts *ApplyOptions) func() {
	t.Helper()
	command := func(script string) (string, error) {
		local, stop := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer stop()
		out, err := pinnedSSH(local, h, os.Environ(), "bash -se", script)
		return strings.TrimSpace(string(out)), err
	}
	must := func(script string) string {
		out, err := command(script)
		if err != nil {
			t.Fatalf("fixture operation failed: %v", err)
		}
		return out
	}
	switch mode {
	case "existing-unit", "new-unit":
		t.Cleanup(func() {
			must(`cd /etc/systemd/system.control
systemctl reset-failed yuba-fixture-failed.service || true
rm sysinit-reactivation.target.wants/yuba-fixture-failed.service yuba-fixture-failed.service
systemctl daemon-reload`)
		})
		if mode == "existing-unit" {
			must(fixtureFailedUnit)
		}
	case "stage-crash":
		// Interrupt the installer exactly before the timer start. An original
		// worker that never journaled its attempt must fail this assertion.
		prior := nixosWatchdog
		nixosWatchdog = strings.Replace(prior, `systemctl start "$unit.timer"`, `kill -KILL "$$"`, 1)
		a := nixosAttempt{plan: p, host: h, env: os.Environ(), id: strings.Repeat("a", 32)}
		_, err := a.call(ctx, "stage")
		nixosWatchdog = prior
		if err == nil {
			t.Fatal("stage crash injection failed")
		}
		must(`read -r id phase _ </var/lib/yuba/nixos/state
[[ $id == aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa && $phase == staging ]]
[[ $(systemctl show -p ActiveState --value yuba-nixos-rollback.timer) == inactive ]]`)
		fmt.Println("installer killed after journal write and before timer start")
	case "cancel-probe":
		opts.Env = map[string]string{"YUBA_FIXTURE_PROBE_MARKER": filepath.Join(t.TempDir(), "ready")}
	}
	observed := make(chan error, 1)
	record := opts.Record
	opts.Record = func(target, phase, outcome string) error {
		if outcome == "succeeded" {
			switch {
			case phase == "activate" && mode == "new-unit":
				must(fixtureFailedUnit)
			case phase == "stage" && mode == "superseded":
				// Simulate an unrelated switch during the copy/arm interval.
				must(`read -r id phase old new _ </var/lib/yuba/nixos/state
[[ $phase == armed ]]
nix-env --profile /nix/var/nix/profiles/system --set "$new"
"$new/bin/switch-to-configuration" switch`)
			case phase == "activate" && mode == "lost-confirm":
				go func() {
					_, err := command(`for i in {1..2000}; do
  read -r id phase _ </var/lib/yuba/nixos/state
  if [[ $phase == promoting ]]; then exit 0; fi
  sleep .005
done
exit 1`)
					observed <- err
					cancel() // kills the SSH client while the host promotes
				}()
			case phase == "activate" && mode == "cancel-probe":
				go func() {
					for {
						if _, err := os.Stat(opts.Env["YUBA_FIXTURE_PROBE_MARKER"]); err == nil {
							break
						}
						select {
						case <-ctx.Done():
							observed <- ctx.Err()
							return
						case <-time.After(20 * time.Millisecond):
						}
					}
					// Force the first abort past flock's ten-second timeout.
					_, err := command(`rm -f /run/yuba-fixture-held
systemd-run --quiet --collect /run/current-system/sw/bin/bash -c 'export PATH=/run/current-system/sw/bin; exec 9>/run/lock/yuba-nixos.lock; flock 9; touch /run/yuba-fixture-held; sleep 12'
for i in {1..100}; do test -f /run/yuba-fixture-held && exit 0; sleep .02; done
exit 1`)
					observed <- err
					cancel()
				}()
			}
		}
		return record(target, phase, outcome)
	}
	return func() {
		if mode == "lost-confirm" || mode == "cancel-probe" {
			select {
			case err := <-observed:
				if err != nil {
					t.Fatal(err)
				}
			default:
				t.Fatal("never reached the requested interruption")
			}
		}
		switch mode {
		case "existing-unit":
			must(`cd /var/lib/yuba/nixos
grep -Fxq yuba-fixture-failed.service failed.before
grep -Fxq yuba-fixture-failed.service failed.after
[[ ! -s failed.new ]]`)
			fmt.Println("recovery exit 4 contained only the baseline failed unit")
		case "new-unit":
			must("grep -Fxq yuba-fixture-failed.service /var/lib/yuba/nixos/failed.new")
			fmt.Println("new failure after rollback recorded separately")
		case "cancel-probe":
			must(`read -r id phase old new fp boot deadline </var/lib/yuba/nixos/state
[[ $phase == rolled_back && $deadline == 0 ]]`)
			fmt.Println("cancelled probe triggered an accepted early abort despite first lock timeout")
		case "superseded":
			must(`read -r id phase old new _ </var/lib/yuba/nixos/state
[[ $phase == superseded && $(readlink -e /run/current-system) == "$new" ]]
[[ $(systemctl show -p ActiveState --value yuba-nixos-rollback.timer) == inactive ]]`)
			fmt.Println("outside switch preserved and staging lock released")
		}
	}
}

func checkVMReceipts(t *testing.T, mode string, err error, checkpoints []string) bool {
	t.Helper()
	switch mode {
	case "lost-confirm":
		if err != nil || !slices.Contains(checkpoints, "promote=unknown") || !slices.Contains(checkpoints, "promote=succeeded") {
			t.Fatalf("lost confirmation not reconciled: %v %v", err, checkpoints)
		}
		fmt.Println("lost SSH reply reconciled against durable promotion")
		return false
	case "superseded":
		if err == nil || !slices.Contains(checkpoints, "recover=unknown") {
			t.Fatal("outside switch was not detected")
		}
	case "new-unit":
		if err == nil || !slices.Contains(checkpoints, "recover=rolled_back") || !slices.Contains(checkpoints, "recovery_probe=failed") {
			t.Fatal("missing degraded recovery evidence")
		}
	case "probe-failure", "ledger-loss", "broken-ssh", "race", "promotion-crash", "existing-unit", "cancel-probe", "stage-crash":
		if err == nil || len(checkpoints) < 3 || checkpoints[len(checkpoints)-1] != "recover=rolled_back" {
			t.Fatalf("bad change accepted or unverified recovery %v", checkpoints)
		}
		if mode == "probe-failure" && !slices.Contains(checkpoints, "probe=failed") {
			t.Fatal("did not reach external probe")
		}
	default:
		return false
	}
	return true
}
