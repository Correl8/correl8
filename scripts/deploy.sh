#!/bin/bash
# Puts the committed code into production on this machine, and goes back if it doesn't start.
#
#   scripts/deploy.sh             the current commit
#   scripts/deploy.sh --back      the working release before this one
#
# Production is a copy, never a checkout that somebody edits:
#   /home/correl8/app/releases/<commit>   the last five that worked are kept; .works in each says since when
#   /home/correl8/app/current             link to the one in use
#   /home/correl8/app/shared              .env and data/, the same for all releases
set -euo pipefail

APP=${CORREL8_APP:-/home/correl8/app}
OWNER=${CORREL8_OWNER:-correl8}
PORT=${PORT:-6838}
KEEP=5
as_owner() { sudo -u "$OWNER" -H "$@"; }

# With && after each step: "set -e" doesn't count inside an "if"
use() { # the new link replaces the old one in one step
  as_owner ln -sfn "releases/$1" "$APP/next" &&
    as_owner mv -T "$APP/next" "$APP/current" &&
    # Deleted and started, not restarted: a restart would keep the folder of the release it began in
    as_owner sh -c "cd '$APP/current' && { pm2 delete ecosystem.config.cjs >/dev/null 2>&1 || true; } && pm2 start ecosystem.config.cjs && pm2 save" >/dev/null
}

answers() {
  for _ in $(seq 20); do
    curl -fsS --max-time 5 -o /dev/null "http://127.0.0.1:$PORT/" 2>/dev/null && return 0
    sleep 1
  done
  return 1
}

starts() { use "$1" && answers; }

working() { # the releases that have worked, newest first
  as_owner sh -c "cd '$APP/releases' 2>/dev/null && ls -1td */.works 2>/dev/null || true" | cut -d/ -f1
}

# As the owner: others may not be allowed to see the link, and would take it for missing
previous=$(as_owner sh -c "if [ -L '$APP/current' ]; then basename \"\$(readlink '$APP/current')\"; fi")

if [ "${1:-}" = --back ]; then
  target=$(working | grep -A1 -Fx -- "$previous" | tail -n +2 || true)
  [ -n "$target" ] || { echo "There is no earlier release that worked"; exit 1; }
  if starts "$target"; then echo "Back to $target"; exit; fi
  echo "$target doesn't answer: see pm2 logs correl8"
  if starts "$previous"; then echo "$previous is in use again"; fi
  exit 1
fi
[ $# -eq 0 ] || { echo "Usage: $0 [--back]"; exit 2; }

cd "$(dirname "$0")/.."
[ -z "$(git status --porcelain)" ] || { echo "Commit first: production gets only what is in git"; exit 1; }
as_owner test -f "$APP/shared/.env" || { echo "$APP/shared/.env is missing: see .env.example"; exit 1; }
release=$(git rev-parse --short=12 HEAD)
folder=$APP/releases/$release
if [ "$release" = "$previous" ]; then
  if answers; then echo "$release is in use already"; exit; fi
  echo "$release is in use already, but doesn't answer: see pm2 logs correl8"
  exit 1
fi
npm test --silent >/dev/null || { echo "The tests fail: nothing was deployed"; exit 1; }

as_owner rm -rf "$folder"
as_owner mkdir -p "$folder" "$APP/shared/data"
git archive HEAD | as_owner tar -x -C "$folder"
as_owner ln -s ../../shared/.env "$folder/.env"
as_owner ln -s ../../shared/data "$folder/data"
as_owner sh -c "cd '$folder' && npm ci --omit=dev --ignore-scripts --no-audit --no-fund --silent"
# Loads every adapter and opens the settings, before anything changes
as_owner sh -c "cd '$folder' && node packages/cli/correl8.js list" >/dev/null

if ! starts "$release"; then
  echo "$release doesn't answer: see pm2 logs correl8"
  [ -n "$previous" ] || exit 1
  if starts "$previous"; then echo "Back to $previous"; else echo "$previous doesn't answer either"; fi
  exit 1
fi
as_owner touch "$folder/.works"
# What failed, and what is old
kept=$(working | head -n "$KEEP")
as_owner ls -1 "$APP/releases" | { grep -vFx -- "$kept" || true; } | as_owner xargs -r -I{} rm -rf "$APP/releases/{}"
echo "$release is in use"
