{ lib, modulesPath, ... }:
let
  variant = "A";
  lxc = false;
  ca = builtins.readFile ./userCA.pub;
in lib.recursiveUpdate {
  imports = lib.optional lxc (modulesPath + "/virtualisation/proxmox-lxc.nix");
  networking.hostName = "yuba-lab";
  networking.useDHCP = !lxc;
  networking.firewall.allowedTCPPorts = [ 8080 ];
  services.getty.autologinUser = "root";
  services.openssh = {
    enable = true;
    settings = {
      PasswordAuthentication = false;
      KbdInteractiveAuthentication = false;
      PermitRootLogin = if variant == "C" then "no" else "prohibit-password";
    };
    extraConfig = ''
      TrustedUserCAKeys /etc/ssh/ca_user_key.pub
    '';
  };
  environment.etc."ssh/ca_user_key.pub".text = ca;
  environment.etc."yuba-generation".text = variant;
  systemd.sockets.yuba-probe = {
    wantedBy = [ "sockets.target" ];
    socketConfig = { ListenStream = "8080"; Accept = true; };
  };
  systemd.services."yuba-probe@" = {
    serviceConfig = { StandardInput = "socket"; StandardOutput = "socket"; };
    script = ''printf '%s\n' ${variant}'';
  };
  nix.settings.experimental-features = [ "nix-command" "flakes" ];
  nix.settings.builders = lib.mkForce "";
  programs.command-not-found.enable = false;
  system.stateVersion = "26.05";
} (if lxc then {
  proxmoxLXC.manageNetwork = true;
  proxmoxLXC.manageHostName = true;
  networking.interfaces.eth0.ipv4.addresses = [{ address = "172.30.84.2"; prefixLength = 24; }];
} else {
  boot.loader.systemd-boot.enable = true;
  boot.loader.efi.canTouchEfiVariables = false;
  boot.initrd.availableKernelModules = [ "virtio_pci" "virtio_blk" "virtio_scsi" "virtio_net" "virtio_mmio" ];
  boot.loader.timeout = 1;
  boot.kernelParams = [ "console=ttyAMA0,115200" ];
  fileSystems."/" = { device = "/dev/disk/by-label/yubatest"; fsType = "ext4"; };
  fileSystems."/boot" = { device = "/dev/disk/by-label/EFI"; fsType = "vfat"; options = [ "umask=0077" ]; };
  services.fstrim.enable = true;
})
