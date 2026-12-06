#!/usr/bin/env bash
#
# Install the auto-deploy timer on the Pi (run once, with sudo):
#
#     sudo deploy/install.sh
#
# Creates two systemd units:
#   fleet-deploy.service  runs deploy/deploy.sh once, as the repo's owner
#   fleet-deploy.timer    starts the service every minute (and 2 min after boot)

set -euo pipefail

if [[ $EUID -ne 0 ]]; then
    echo "run with sudo: sudo $0" >&2
    exit 1
fi

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RUN_USER="${SUDO_USER:?run via sudo from your normal user}"

if ! id -nG "$RUN_USER" | grep -qw docker; then
    echo "$RUN_USER is not in the docker group" >&2
    exit 1
fi

cat > /etc/systemd/system/fleet-deploy.service <<UNIT
[Unit]
Description=Deploy latest green main of the observability platform
After=network-online.target docker.service
Wants=network-online.target

[Service]
Type=oneshot
User=$RUN_USER
WorkingDirectory=$REPO_DIR
ExecStart=$REPO_DIR/deploy/deploy.sh
UNIT

cat > /etc/systemd/system/fleet-deploy.timer <<UNIT
[Unit]
Description=Check for a new deployment every minute

[Timer]
OnBootSec=2min
OnUnitActiveSec=1min

[Install]
WantedBy=timers.target
UNIT

systemctl daemon-reload
systemctl enable --now fleet-deploy.timer

echo "installed. status:  systemctl list-timers fleet-deploy.timer"
echo "logs:               journalctl -u fleet-deploy -f"
echo "deploy now:         sudo systemctl start fleet-deploy.service"
