# Automatic deployment (Raspberry Pi)

The ground station deploys itself: every minute, a systemd timer on the Pi
runs `deploy/deploy.sh`, which deploys the newest commit on `main` once
GitHub CI has passed on it.

```
merge PR on GitHub ──► CI passes on main ──► (≤ 1 min) Pi fetches main
                                             ──► docker compose up -d --build
                                             ──► health checks ──► done
                                                     └─ failed ──► roll back
```

Pull-based on purpose: the repository is public, so nothing on GitHub may
run code on the Pi. The Pi only downloads.

## One-time setup on the Pi

```bash
cd ~/robotics-observability-platform
git pull                       # get deploy/ the first time
sudo deploy/install.sh         # installs and starts fleet-deploy.timer
```

Requirements: Docker with the Compose plugin, the user in the `docker`
group, `git`, `curl`, `python3`, and a checkout without local edits.

## Everyday use

| What | Command (on the Pi) |
|---|---|
| Watch deployments | `journalctl -u fleet-deploy -f` |
| Next scheduled check | `systemctl list-timers fleet-deploy.timer` |
| Deploy now | `sudo systemctl start fleet-deploy.service` |
| Rebuild and restart current code | `deploy/deploy.sh --force` |
| Pause auto-deploy | `sudo systemctl stop fleet-deploy.timer` |
| Resume auto-deploy | `sudo systemctl start fleet-deploy.timer` |

## Behaviour

- **No new commit:** does nothing, silently.
- **CI pending or missing:** waits and checks again next minute.
- **CI failed:** never deploys that commit.
- **Health checks fail** after deploying (gateway `:8765/health`, dashboard
  `:8000/health`, 180 s): rolls the code back to the previous commit,
  restarts it, and does not retry the failed commit. The next new commit
  on `main` is tried normally.
- Volumes are never removed; Redpanda data and the event log survive
  deployments.
- During a restart, agents lose their connection for a few seconds and
  reconnect automatically.
