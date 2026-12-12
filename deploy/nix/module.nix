{ config, lib, pkgs, ... }:

let
  cfg = config.services.yuba-runner;
in
{
  options.services.yuba-runner = {
    enable = lib.mkEnableOption "yuba isolated SSH + systemd remote runner";

    package = lib.mkOption {
      type = lib.types.package;
      description = "The yuba binary package.";
    };

    user = lib.mkOption {
      type = lib.types.str;
      default = "yuba";
      description = "Dedicated unprivileged SSH user mapped to yuba runner ssh.";
    };

    authorizedKeys = lib.mkOption {
      type = lib.types.listOf lib.types.str;
      default = [ ];
      description = "SSH public keys authorized for the yuba user.";
    };

    authorizedPrincipals = lib.mkOption {
      type = lib.types.listOf lib.types.str;
      default = [ ];
      description = "Optional SSH CA principals written to /etc/ssh/auth_principals/<user> when using TrustedUserCAKeys.";
    };

    extraPackages = lib.mkOption {
      type = lib.types.listOf lib.types.package;
      default = [ ];
      description = "Extra packages added to the PATH of yuba-run@.service (git, opentofu, coreutils, openssh are always included).";
    };

    memoryMax = lib.mkOption {
      type = lib.types.str;
      default = "4G";
      description = "Per-run systemd MemoryMax limit.";
    };

    logRetentionDays = lib.mkOption {
      type = lib.types.int;
      default = 2;
      description = "How many days to keep ephemeral tmpfs run logs before GC.";
    };

    mirrorStackDirs = lib.mkOption {
      type = lib.types.listOf lib.types.str;
      default = [ ];
      description = "Optional list of OpenTofu stack directories on the host to mirror into /var/cache/yuba/providers.";
    };

    opentofuPackage = lib.mkOption {
      type = lib.types.package;
      default = pkgs.opentofu;
      description = "OpenTofu package used by yuba-cache-fill.";
    };
  };

  config = lib.mkIf cfg.enable {
    users.users.${cfg.user} = {
      isSystemUser = true;
      group = cfg.user;
      shell = pkgs.bashInteractive;
      openssh.authorizedKeys.keys = cfg.authorizedKeys;
    };
    users.groups.${cfg.user} = { };

    environment.etc = lib.mkIf (cfg.authorizedPrincipals != [ ]) {
      "ssh/auth_principals/${cfg.user}".text =
        lib.concatStringsSep "\n" cfg.authorizedPrincipals + "\n";
    };

    services.openssh = {
      enable = true;
      settings.ExposeAuthInfo = true;
      # Always place Match blocks after global sshd_config directives (e.g. TrustedUserCAKeys).
      extraConfig = lib.mkAfter ''
        Match User ${cfg.user}
          ForceCommand ${cfg.package}/bin/yuba runner ssh
          AllowTcpForwarding no
          AllowAgentForwarding no
          X11Forwarding no
          PermitTTY no
      '';
    };

    # Polkit rule: allow ONLY starting/stopping yuba-run@*.service (never root).
    security.polkit.enable = true;
    security.polkit.extraConfig = ''
      polkit.addRule(function(action, subject) {
        if (action.id == "org.freedesktop.systemd1.manage-units" &&
            subject.user == "${cfg.user}" &&
            /^yuba-run@[A-Za-z0-9_-]+\.service$/.test(action.lookup("unit"))) {
          return polkit.Result.YES;
        }
      });
    '';

    systemd.tmpfiles.rules = [
      "d /run/yuba 0750 root ${cfg.user} -"
      "d /run/yuba/runs 0770 root ${cfg.user} -"
      "d /var/cache/yuba/providers 0755 root root -"
    ];

    systemd.services."yuba-run@" = {
      description = "yuba isolated infrastructure run %i";
      after = [ "network-online.target" ];
      wants = [ "network-online.target" ];
      path = [
        pkgs.coreutils
        pkgs.git
        pkgs.openssh
        cfg.opentofuPackage
      ] ++ cfg.extraPackages;
      environment = {
        YUBA_BRIDGE_USER = cfg.user;
      };
      serviceConfig = {
        Type = "notify";
        ExecStart = "${cfg.package}/bin/yuba runner supervise %i";
        DynamicUser = true;
        User = "yuba-%i";
        Group = cfg.user;
        RuntimeDirectory = "yuba-run/%i";
        RuntimeDirectoryMode = "0750";
        ReadWritePaths = [ "/run/yuba/runs" ];
        PrivateTmp = true;
        TemporaryFileSystem = "/tmp:noswap,mode=1777";
        ProtectSystem = "strict";
        ProtectHome = true;
        ProtectProc = "invisible";
        NoNewPrivileges = true;
        CapabilityBoundingSet = "";
        LimitCORE = 0;
        StandardInput = "null";
        StandardOutput = "journal";
        StandardError = "journal";
        KillMode = "mixed";
        SendSIGHUP = false;
        TimeoutStopSec = "45min";
        RuntimeMaxSec = "4h";
        MemoryMax = cfg.memoryMax;
      };
    };

    systemd.timers.yuba-gc = {
      wantedBy = [ "timers.target" ];
      timerConfig = {
        OnCalendar = "hourly";
        Persistent = true;
      };
    };

    systemd.services.yuba-gc = {
      description = "Clean up old ephemeral yuba tmpfs run logs";
      serviceConfig = {
        Type = "oneshot";
        ExecStart = "${pkgs.findutils}/bin/find /run/yuba/runs -mindepth 1 -maxdepth 1 -mtime +${toString cfg.logRetentionDays} -exec rm -rf {} +";
      };
    };

    systemd.services.yuba-cache-fill = lib.mkIf (cfg.mirrorStackDirs != [ ]) {
      description = "Populate read-only OpenTofu filesystem_mirror for yuba runners";
      after = [ "network-online.target" ];
      wants = [ "network-online.target" ];
      serviceConfig = {
        Type = "oneshot";
        User = "root";
        ExecStart = pkgs.writeShellScript "yuba-cache-fill" ''
          set -euo pipefail
          mkdir -p /var/cache/yuba/providers
          ${lib.concatMapStringsSep "\n" (dir: ''
            if [ -d "${dir}" ]; then
              ${cfg.opentofuPackage}/bin/tofu -chdir="${dir}" providers mirror -platform=linux_amd64 /var/cache/yuba/providers
            fi
          '') cfg.mirrorStackDirs}
          chmod -R a+rX /var/cache/yuba/providers
        '';
      };
    };

    systemd.timers.yuba-cache-fill = lib.mkIf (cfg.mirrorStackDirs != [ ]) {
      wantedBy = [ "timers.target" ];
      timerConfig = {
        OnCalendar = "daily";
        Persistent = true;
      };
    };
  };
}
