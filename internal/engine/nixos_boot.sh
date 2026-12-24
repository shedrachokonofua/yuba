# Resolve the actual next init selected by a stock NixOS loader. Reject
# unsupported/saved/one-shot choices instead of guessing from the profile.
boot_target() {
    local init entry root=${1:-}
    if [[ -e $root/boot/loader/loader.conf ]]; then
        # No compgen: a bash built without completion lacks it, and the missing
        # command would read as "no override".
        for entry in "$root"/sys/firmware/efi/efivars/LoaderEntry{OneShot,Default}-*; do
            [[ ! -e $entry ]] || return 1
        done
        entry=$(awk '$1 == "default" { print $2 }' "$root/boot/loader/loader.conf")
        [[ $entry =~ ^[a-zA-Z0-9_.@-]+\.conf$ ]] || return 1
        init=$(awk '$1 == "options" {
            for (i=2; i<=NF; i++) if ($i ~ /^init=/) print substr($i, 6)
        }' "$root/boot/loader/entries/$entry")
    elif [[ -e $root/boot/grub/grub.cfg ]]; then
        if [[ -e $root/boot/grub/grubenv ]] && grep -aEq '^next_entry=.+' "$root/boot/grub/grubenv"; then return 1; fi
        init=$(awk '
            $1 == "set" && $2 ~ /^default=/ && $2 !~ /next_entry/ {
                if ($2 !~ /^default="?0"?$/) exit 1
                zero=1
            }
            $1 == "menuentry" { if (++menus > 1) exit 1 }
            $1 ~ /^linux(efi)?$/ && zero && menus == 1 {
                for (i=2; i<=NF; i++) if ($i ~ /^init=/) print substr($i, 6)
                exit
            }' "$root/boot/grub/grub.cfg")
    elif [[ -x $root/sbin/init ]]; then
        # Proxmox LXC uses a symlink, the NixOS init-script wrapper or an
        # initial archive containing a byte-for-byte copy of its system init.
        if [[ -L $root/sbin/init ]]; then
            init=$(readlink "$root/sbin/init")
        elif cmp -s "$root/sbin/init" "$root/nix/var/nix/profiles/system/init"; then
            init=$(readlink -e "$root/nix/var/nix/profiles/system/init")
        else
            init=$(awk '$1 == "exec" && NF == 2 { print $2 }' "$root/sbin/init")
        fi
    else
        return 1
    fi
    [[ $init =~ ^/nix/store/[0-9a-z]{32}-[a-zA-Z0-9._+=?-]+/init$ && -x $root$init ]] || return 1
    echo "${init%/init}"
}
