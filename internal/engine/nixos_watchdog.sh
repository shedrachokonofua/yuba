#!/usr/bin/env bash
# Installed verbatim by stage. The state, roots and timer all live outside the
# candidate's managed /etc/systemd/system tree. Never execute the state as code.
set -euo pipefail
umask 077
dir=/var/lib/yuba/nixos
units=/etc/systemd/system.control
roots=/nix/var/nix/gcroots
profile=/nix/var/nix/profiles/system
unit=yuba-nixos-rollback
action=$1
id=$2
[[ $EUID == 0 ]]
exec 9>/run/lock/yuba-nixos.lock
if [[ $action == watchdog ]]; then
    flock -n 9 || exit 0
else
    flock -w 10 9
fi

now() { local up; read -r up _ </proc/uptime; echo "${up%.*}"; }
boot_id() { cat /proc/sys/kernel/random/boot_id; }
systems() {
    [[ $(readlink -e /run/current-system) == "$1" && $(readlink -e "$profile") == "$2" && $(boot_target) == "$2" ]]
}
ca() {
    local key=$1/etc/ssh/ca_user_key.pub
    [[ -s $key && $(readlink -e "$key") == /nix/store/* && $(awk 'NF {n++} END {print n}' "$key") == 1 ]]
    [[ $(ssh-keygen -E sha256 -lf "$key" | awk '{print $2}') == "$2" ]]
}
healthy() {
    systems "$1" "$2"
    systemctl is-active --quiet multi-user.target
    systemctl is-active --quiet sshd.service
    ca "" "$3"
    [[ $(/run/current-system/sw/bin/sshd -T -f /etc/ssh/sshd_config |
        awk 'tolower($1) == "trustedusercakeys" { print $2 }') == /etc/ssh/ca_user_key.pub ]]
}
save() {
    phase=$1
    printf '%s %s %s %s %s %s %s\n' "$id" "$phase" "$old" "$new" "$fingerprint" "$boot" "$deadline" >"$dir/state.tmp"
    sync -f "$dir/state.tmp"
    mv -f "$dir/state.tmp" "$dir/state"
    sync -f "$dir"
}
unoccupied() {
    if [[ -e $dir/state ]]; then
        read -r _ previous _ <"$dir/state"
        [[ $previous == promoted || $previous == rolled_back ]]
    fi
}
armed() {
    systemctl is-active --quiet "$unit.timer"
    [[ $(systemctl show -p FragmentPath --value "$unit.timer") == "$units/$unit.timer" ]]
    [[ $(systemctl show -p FragmentPath --value "$unit.service") == "$units/$unit.service" ]]
    [[ -L $units/timers.target.wants/$unit.timer ]]
}
valid() {
    [[ $(boot_id) == "$boot" && $(now) -lt $deadline ]]
}
sync_boot() {
    sync -f /nix/var/nix/profiles
    sync -f /
    if [[ -d /boot ]]; then sync -f /boot; fi
}
disarm() {
    # A terminal state is durable before disarm. A reboot or retry here cannot
    # reverse a completed promotion, and stale workers must match the ID.
    systemctl stop "$unit.timer"
    rm -f "$units/timers.target.wants/$unit.timer" "$units/$unit.timer" "$units/$unit.service"
    systemctl daemon-reload
    rm -f "$roots/yuba-nixos-old" "$roots/yuba-nixos-new"
}
recover() {
    case "$phase" in
        staging|armed)
            # No activation began. Never revert an unrelated outside change.
            systems "$old" "$old"
            ;;
        testing|tested|promoting|recovering)
            save recovering
            if [[ $(readlink -f "$profile") != "$old" ]]; then
                timeout -k 10 60 nix-env --profile "$profile" --set "$old"
            fi
            # switch also repairs a bootloader partially written by promotion.
            timeout -k 10 180 "$old/bin/switch-to-configuration" switch
            systems "$old" "$old"
            ;;
        *) exit 1 ;;
    esac
    sync_boot
    save rolled_back
    disarm
}

if [[ $action == unchanged ]]; then
    unoccupied
    healthy "$2" "$2" "$3"
    exit 0
fi

if [[ $action == stage ]]; then
    unoccupied
    old=$3
    new=$4
    fingerprint=$5
    systems "$old" "$old"
    [[ $old != "$new" && -x $old/bin/switch-to-configuration ]]
    for exe in bash flock timeout systemctl nix-env nix-store ssh-keygen sync; do
        [[ -x $old/sw/bin/$exe ]]
    done
    install -d -m 0700 "$dir"
    install -m 0700 "$0" "$dir/watch"
    ln -sfn "$old" "$roots/yuba-nixos-old"
    # A staging lease also cleans up a runner lost in the middle of nix copy.
    boot=$(boot_id)
    deadline=$(( $(now) + 1800 ))
    install -d -m 0755 "$units" "$units/timers.target.wants"
    cat >"$units/$unit.service" <<EOF
[Unit]
Description=Recover the pending Yuba NixOS attempt
X-StopOnRemoval=false
RequiresMountsFor=$dir /nix
[Service]
Type=oneshot
TimeoutStartSec=300
Environment=PATH=$old/sw/bin:/run/wrappers/bin
ExecStart=$old/sw/bin/bash $dir/watch watchdog $id
EOF
    cat >"$units/$unit.timer" <<EOF
[Unit]
Description=Check the Yuba NixOS attempt deadline
X-StopOnRemoval=false
[Timer]
OnActiveSec=2s
OnUnitInactiveSec=2s
AccuracySec=1s
EOF
    chmod 0644 "$units/$unit.service" "$units/$unit.timer"
    ln -sfn "../$unit.timer" "$units/timers.target.wants/$unit.timer"
    sync -f "$units"
    systemctl daemon-reload
    systemctl start "$unit.timer"
    armed
    save staging
    exit 0
fi

read -r active phase old new fingerprint boot deadline <"$dir/state"
[[ $active == "$id" ]]
export PATH="$old/sw/bin:/run/wrappers/bin"
case "$action" in
    arm)
        [[ $phase == staging ]]
        valid
        systems "$old" "$old"
        nix-store --check-validity "$new"
        ln -sfn "$new" "$roots/yuba-nixos-new"
        sync -f "$roots"
        nix-store --check-validity "$old" "$new"
        [[ -x $new/bin/switch-to-configuration ]]
        ca "$new" "$fingerprint"
        timeout -k 10 90 "$new/bin/switch-to-configuration" dry-activate >"$dir/dry.log" 2>&1
        systems "$old" "$old"
        armed
        valid
        deadline=$(( $(now) + $3 ))
        save armed
        ;;
    activate)
        [[ $phase == armed ]]
        systems "$old" "$old"
        armed
        valid
        save testing
        timeout -k 10 180 "$new/bin/switch-to-configuration" test
        systems "$new" "$old"
        armed
        valid
        save tested
        ;;
    verify)
        [[ $phase == tested ]]
        healthy "$new" "$old" "$fingerprint"
        armed
        valid
        ;;
    confirm)
        [[ $phase == tested ]]
        healthy "$new" "$old" "$fingerprint"
        armed
        valid
        save promoting
        timeout -k 10 60 nix-env --profile "$profile" --set "$new"
        timeout -k 10 120 "$new/bin/switch-to-configuration" boot
        systems "$new" "$new"
        sync_boot
        armed
        valid
        save promoted
        disarm
        ;;
    watchdog)
        case "$phase" in
            rolled_back|promoted) disarm ;;
            *) if ! valid; then recover; fi ;;
        esac
        ;;
    abort)
        [[ $phase != promoted && $phase != rolled_back ]]
        deadline=0
        save "$phase"
        systemctl start --no-block "$unit.service"
        ;;
    status)
        case "$phase" in
            promoted) healthy "$new" "$new" "$fingerprint" ;;
            rolled_back) systems "$old" "$old" ;;
            *) exit 1 ;;
        esac
        printf '%s\n' "$phase"
        ;;
    *) exit 1 ;;
esac
