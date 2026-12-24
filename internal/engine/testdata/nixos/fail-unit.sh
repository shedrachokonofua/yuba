set -eu
test "$(hostname)" = yuba-lab
mkdir -p /etc/systemd/system.control
cd /etc/systemd/system.control
mkdir -p sysinit-reactivation.target.wants
cat >yuba-fixture-failed.service <<'UNIT'
[Unit]
Description=Intentionally recurring failure in the disposable Yuba guest
X-StopOnRemoval=false
DefaultDependencies=no
Before=sysinit-reactivation.target
PartOf=sysinit-reactivation.target

[Service]
Type=oneshot
ExecStart=/run/current-system/sw/bin/false
UNIT
ln -sfn ../yuba-fixture-failed.service sysinit-reactivation.target.wants/yuba-fixture-failed.service
systemctl daemon-reload
systemctl start yuba-fixture-failed.service || true
systemctl list-units --failed --plain --no-legend --no-pager
systemctl list-dependencies sysinit-reactivation.target | grep yuba-fixture-failed
