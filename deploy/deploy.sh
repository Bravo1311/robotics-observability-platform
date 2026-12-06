#!/usr/bin/env bash
#
# Pull-based deployment for the ground station (Raspberry Pi).
#
# Run every minute by fleet-deploy.timer. Each run:
#   1. fetches origin/main;
#   2. stops if there is nothing new (the normal case);
#   3. asks GitHub whether CI passed on the new commit (public API, no token);
#   4. fast-forwards the checkout, rebuilds and restarts the services;
#   5. waits for the health checks and rolls back to the previous commit if
#      they fail.
#
# The Pi only ever downloads from GitHub. Nothing on GitHub can run code here.
#
# Usage:  deploy/deploy.sh            deploy if main has a new, green commit
#         deploy/deploy.sh --force    rebuild and restart even if up to date

set -euo pipefail

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BRANCH="${DEPLOY_BRANCH:-main}"
CHECK_NAME="${DEPLOY_CHECK_NAME:-Contract validation}"
HEALTH_URLS=("http://localhost:8765/health" "http://localhost:8000/health")
HEALTH_TIMEOUT_S="${DEPLOY_HEALTH_TIMEOUT_S:-180}"
STATE_DIR="${DEPLOY_STATE_DIR:-$HOME/.local/state/fleet-deploy}"
DRY_RUN="${DEPLOY_DRY_RUN:-0}"   # 1 = skip docker steps (for testing)

FORCE=0
[[ "${1:-}" == "--force" ]] && FORCE=1

log() { echo "[deploy] $*"; }

cd "$REPO_DIR"
mkdir -p "$STATE_DIR"

# Only one deployment at a time, even if a run takes longer than a minute.
exec 9>"$STATE_DIR/lock"
flock -n 9 || { log "another deployment is running; skipping"; exit 0; }

# ------------------------------------------------------------------
# 1-2. Anything new?
# ------------------------------------------------------------------

git fetch --quiet origin "$BRANCH"

current="$(git rev-parse HEAD)"
target="$(git rev-parse "origin/$BRANCH")"

if [[ "$current" == "$target" && "$FORCE" -eq 0 ]]; then
    exit 0
fi

# A commit that already failed to deploy is not retried every minute.
if [[ "$FORCE" -eq 0 && -f "$STATE_DIR/failed" \
      && "$(cat "$STATE_DIR/failed")" == "$target" ]]; then
    exit 0
fi

# ------------------------------------------------------------------
# 3. Did CI pass on that commit?
# ------------------------------------------------------------------

repo_slug="$(git remote get-url origin \
    | sed -E 's#^(https://github\.com/|git@github\.com:)##; s#\.git$##')"

ci_status() {
    curl -fsS --max-time 15 \
        -H "Accept: application/vnd.github+json" \
        "https://api.github.com/repos/$repo_slug/commits/$1/check-runs?check_name=${CHECK_NAME// /%20}" \
    | python3 -c '
import json, sys
runs = json.load(sys.stdin)["check_runs"]
if not runs:
    print("missing")
elif any(r["status"] != "completed" for r in runs):
    print("pending")
elif all(r["conclusion"] == "success" for r in runs):
    print("success")
else:
    print("failure")
'
}

if [[ "$current" != "$target" ]]; then
    status="$(ci_status "$target" || echo "unreachable")"

    case "$status" in
        success)
            ;;
        pending|missing)
            log "CI for ${target:0:7} is $status; waiting"
            exit 0
            ;;
        unreachable)
            log "GitHub API unreachable; will retry"
            exit 0
            ;;
        *)
            log "CI failed for ${target:0:7}; not deploying"
            echo "$target" > "$STATE_DIR/failed"
            exit 0
            ;;
    esac
fi

# ------------------------------------------------------------------
# 4. Update and restart
# ------------------------------------------------------------------

# --ff-only refuses if the Pi's checkout has diverged (e.g. local edits),
# rather than silently merging or discarding anything.
git merge --quiet --ff-only "origin/$BRANCH"

log "deploying ${current:0:7} -> ${target:0:7}: $(git log -1 --format=%s)"

compose_up() {
    [[ "$DRY_RUN" == "1" ]] && { log "(dry run) docker compose up"; return 0; }
    docker compose up -d --build --remove-orphans
}

healthy() {
    [[ "$DRY_RUN" == "1" ]] && return 0
    local deadline=$((SECONDS + HEALTH_TIMEOUT_S))
    while (( SECONDS < deadline )); do
        local ok=1
        for url in "${HEALTH_URLS[@]}"; do
            curl -fsS --max-time 3 "$url" > /dev/null 2>&1 || ok=0
        done
        (( ok )) && return 0
        sleep 5
    done
    return 1
}

if compose_up && healthy; then
    rm -f "$STATE_DIR/failed"
    log "deployed ${target:0:7}; all services healthy"
    exit 0
fi

# ------------------------------------------------------------------
# 5. Roll back
# ------------------------------------------------------------------

log "deployment of ${target:0:7} failed; rolling back to ${current:0:7}"
echo "$target" > "$STATE_DIR/failed"

# --keep moves back but refuses to touch files with local edits.
git reset --quiet --keep "$current"

if compose_up && healthy; then
    log "rolled back to ${current:0:7}"
else
    log "ROLLBACK FAILED: check 'docker compose ps' and logs"
fi

exit 1
