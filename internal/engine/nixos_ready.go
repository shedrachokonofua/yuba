package engine

// nixosReady is a Bash prelude for dependent host operations. It holds the
// NixOS deployment lock on FD 9 through the caller's exec and sets running to
// the verified boot target. An unconfirmed test must never be a DDL baseline.
var nixosReady = nixosBoot + `
set -euo pipefail
exec 9>>/run/lock/yuba-nixos.lock
flock -w 10 9
if [[ -e /var/lib/yuba/nixos/state ]]; then
    read -r _ nixos_phase _ </var/lib/yuba/nixos/state
    case "$nixos_phase" in
        promoted|rolled_back|superseded) ;;
        rollback_degraded)
            nixos_failed=$(systemctl list-units --failed --plain --no-legend --no-pager)
            [[ -z $nixos_failed ]]
            ;;
        *) exit 1 ;;
    esac
fi
[[ $(systemctl show -p ActiveState --value yuba-nixos-rollback.timer) == inactive ]]
running=$(readlink -e /run/current-system)
[[ $running == "$(readlink -e /nix/var/nix/profiles/system)" && $running == "$(boot_target)" ]]
`
