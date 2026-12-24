#!/usr/bin/env bash
# Deliberately kills the runner and reboots the throwaway guest. See README.md.
set -euo pipefail
umask 077
fixture=$(cd "$(dirname "$0")" && pwd)
lab=$(cd "${1:?expected the prepared QEMU fixture directory}" && pwd)
[[ -S $lab/console.sock && -S $lab/agent.sock && -f $lab/guest.hosts ]]
[[ -f $lab/flake/flake.lock && -d $lab/cache ]]
export SSH_AUTH_SOCK="$lab/agent.sock"
mkdir -p "$lab/local-nix"
export NIX_REMOTE="local?root=$(cd "$lab/local-nix" && pwd -P)" XDG_CACHE_HOME="$lab/local-xdg"
port=25422
if [[ ${YUBA_NIXOS_LXC:-} == 1 ]]; then port=25523; fi
export NIX_CONFIG=$'builders =\nexperimental-features = nix-command flakes\nsubstituters =\nallow-import-from-derivation = false\n'
cd "$fixture/../../../.."
go test -c ./internal/engine -o "$lab/engine.test"
cd "$lab"
install -m 0700 "$fixture/probe" probe
export YUBA_NIXOS_VM="$lab"

guest() {
    ssh -F /dev/null -o IdentityFile=none -o StrictHostKeyChecking=yes \
        -o UserKnownHostsFile="$lab/guest.hosts" -o GlobalKnownHostsFile=/dev/null \
        -o HostKeyAlias=yuba-lab -o BatchMode=yes -o ConnectTimeout=4 \
        -p "$port" root@127.0.0.1 "$@"
}
[[ $(guest hostname) == yuba-lab ]]
run() {
    YUBA_VM_CASE=$1 ./engine.test -test.run '^TestNixOSDisposableGuest$' -test.v -test.timeout=3m
}
check() {
    # Independent observations. Do not take a marker alone as proof of rollback.
    local expect
    expect=$(cat "$1.path")
    [[ $expect =~ ^/nix/store/[a-z0-9]{32}-nixos-system-yuba-lab-[a-zA-Z0-9.+-]+$ ]] || return 1
    guest "bash -se -- '$expect' '$2'" <<'BASH' || return 1
want=$1
state=empty
if [[ -e /var/lib/yuba/nixos/state ]]; then
    read -r id state _ </var/lib/yuba/nixos/state
fi
[[ $state == "$2" || $2 == unchanged ]]
running=$(readlink -e /run/current-system)
profile=$(readlink -e /nix/var/nix/profiles/system)
if [[ $(systemd-detect-virt --container) == lxc ]]; then
    entry=/sbin/init
    [[ $(readlink -e "$entry") == "$want/init" ]] || grep -Fxq "exec $want/init" "$entry"
    systemctl is-active --quiet sshd.socket
else
    entry=$(awk '/^default / {print $2}' /boot/loader/loader.conf)
    grep -Fq "init=$want/init " "/boot/loader/entries/$entry"
fi
[[ $running == "$want" && $profile == "$want" ]]
[[ ! -L /nix/var/nix/gcroots/yuba-nixos-old && ! -L /nix/var/nix/gcroots/yuba-nixos-new ]]
if systemctl is-active --quiet yuba-nixos-rollback.timer; then exit 1; fi
printf 'state=%s active=boot=%s loader=%s timer=inactive roots=clean boot_id=%s\n' \
    "$state" "${running:11:8}" "$entry" "$(cat /proc/sys/kernel/random/boot_id)"
BASH
    ./probe "$1"
}
wait_state() {
    local before=${3:-} after
    for _ in {1..45}; do
        if after=$(guest 'cat /proc/sys/kernel/random/boot_id' 2>/dev/null) &&
           [[ $before != "$after" ]] && check "$1" "$2" 2>/dev/null; then return 0; fi
        sleep 1
    done
    echo "Guest never reached $1 $2" >&2
    return 1
}
reboot_guest() {
    local before
    before=$(guest 'cat /proc/sys/kernel/random/boot_id')
    guest 'systemctl reboot' || true
    wait_state "$1" "$2" "$before"
    [[ $(guest 'readlink -e /run/booted-system') == "$(cat "$1.path")" ]]
}
kill_runner() {
    local code=0
    run "$1" || code=$?
    [[ $code == 137 ]]
    echo "runner_exit=$code"
    guest 'systemctl is-active yuba-nixos-rollback.timer'
    [[ $(guest 'readlink -e /nix/var/nix/gcroots/yuba-nixos-old') == "$(cat A.path)" ]]
    [[ $(guest 'readlink -e /nix/var/nix/gcroots/yuba-nixos-new') == "$(cat B.path)" ]]
    local version=B
    if [[ $1 == kill-pre ]]; then version=A; fi
    [[ $(guest 'readlink -e /run/current-system') == "$(cat "$version.path")" ]]
    ./probe "$version"
    if [[ ${2:-} == reboot ]]; then reboot_guest A rolled_back; else wait_state A rolled_back; fi
}

check A unchanged
for drill in wrong-pin wrong-ca unchanged; do run "$drill"; check A unchanged; done
for drill in probe-failure ledger-loss broken-ssh promotion-crash race existing-unit cancel-probe stage-crash; do
    run "$drill"
    check A rolled_back
done
run new-unit
check A rollback_degraded
run superseded
check B superseded
run reverse
check A promoted
run lost-confirm
check B promoted
run reverse
check A promoted
kill_runner kill-pre
kill_runner kill-post
kill_runner kill-post reboot
run success
check B promoted
reboot_guest B promoted
guest 'systemctl is-system-running'
