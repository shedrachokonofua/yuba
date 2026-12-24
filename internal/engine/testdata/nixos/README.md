# NixOS rollback rehearsal

This opt-in test uses a disposable UEFI guest named `yuba-lab`. The driver kills its own short-lived runner process, denies fresh login, interrupts promotion and reboots the guest. Keep the independent console available throughout. Never point its port forwards at an existing machine.

## Prepare the fixture

Use a private directory outside the source tree or under ignored `.yuba/lab`. Keep every key there. The test has no requirement for production credentials, a shared builder or an external ledger.

1. Generate a throwaway Ed25519 user CA and a separate ephemeral runner key. Sign the runner's public key for the `root` principal. Start a dedicated SSH agent on `$lab/agent.sock` and load only the temporary key and certificate into it. Keep the CA public key in `$lab/userCA.pub`.
2. Boot the NixOS 26.05 ARM64 minimal installer with an empty 12 GiB virtual disk, 4 GiB RAM, EFI firmware and a serial console. Use a restricted QEMU user network. Forward only `127.0.0.1:25422` to guest port 22 and `127.0.0.1:25480` to guest port 8080. Bind the console to `$lab/console.sock`. Allow signed Nix substitutes during provisioning through an isolated cache. Use no remote builders.
3. Create a GPT EFI system partition labeled `EFI` and an ext4 root labeled `yubatest` in the disposable guest. Install `guest.nix` as generation A with `userCA.pub` alongside it. Use the same Nixpkgs source for every build. The tested release was `26.05.16219.d2459b10f99a` with Linux 6.18.70. Power off the template and run the drills on a linked clone with a private copy of the EFI variables.
4. Read the clone's `/etc/ssh/ssh_host_ed25519_key.pub` through the serial console. Record only `yuba-lab <algorithm> <public-key>` in `$lab/guest.hosts`. Verify the certificate login and initial service response A.
5. Build the A, B and C systems in the isolated provisioning environment. Vary only the `variant` string in `guest.nix`. For example, use `nix-build '<nixpkgs/nixos>' -A system -I nixos-config=/path/to/B.nix --no-out-link`. Keep each resulting path in the corresponding `$lab/A.path`, `B.path` and `C.path`. Export the three closures to a local file binary cache at `$lab/cache` using `nix copy`. The test only needs this prepared cache. The target starts on A. Leave B and C out of the target's local store to exercise transfer.
6. Prepare a local locked flake and ensure it resolves all three systems to the same paths. Extract the matching release's `nixexprs.tar.xz` under `$lab/pkgs` with the leading directory stripped. The tested archive had SHA256 `8f66ca96ae247ef614115b80ec37d264aef9d54553abcac26a631b9c72f399bb`.

```bash
# Run from the repository root with lab set to an absolute directory.
mkdir -p "$lab/flake"
cp "$lab/userCA.pub" "$lab/flake/"
for v in A B C; do
  sed "s/variant = \"A\"/variant = \"$v\"/" internal/engine/testdata/nixos/guest.nix >"$lab/flake/$v.nix"
done
cat >"$lab/flake/flake.nix" <<EOF
{
  inputs.nixos = { url = "path:$lab/pkgs"; flake = false; };
  outputs = { self, nixos }: let
    guest = configuration: import (nixos + "/nixos") { inherit configuration; system = "aarch64-linux"; };
  in {
    nixosConfigurations = { A = guest ./A.nix; B = guest ./B.nix; C = guest ./C.nix; };
  };
}
EOF
NIX_REMOTE="local?root=$lab/local-nix" nix --extra-experimental-features 'nix-command flakes' flake lock --offline "path:$lab/flake"
internal/engine/testdata/nixos/rehearse.sh "$lab"
```

## What counts as a pass

The test uses the real NixOS adapter, including pure builds, fresh SSH, transfer, test activation and the durable systemd watchdog. It shortens the rollback window from five minutes to 18 seconds. The ledger drill closes a loopback HTTP checkpoint endpoint after activation. The test exercises the engine's behavior under unavailable checkpoint storage. The coordinator separately tests S3 receipts and restart behavior.

The driver checks the observed generation, system profile, actual systemd-boot entry, timer, GC roots and independently observed TCP response after each failure. Both reboot drills must return a different boot ID. The successful change must also select B via `/run/booted-system`. This test covers an ARM64 UEFI clone. With `lxc = true` in `guest.nix` and `YUBA_NIXOS_LXC=1`, single drills run against a socket-activated LXC guest forwarded on ports 25523 and 25581. GRUB boot selection only has a parser test. A production release still requires an authorized Cicada-driven rollout and live checks.
