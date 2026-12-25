#!/bin/bash
# Puts the committed code into production on this machine, and goes back if it doesn't start.
#
#   scripts/deploy.sh             the current commit
#   scripts/deploy.sh --back      the release before this one
#
# Production is a copy, never a checkout that somebody edits:
#   /home/correl8/app/releases/<commit>   the last five are kept
#   /home/correl8/app/current             link to the one in use
#   /home/correl8/app/shared              .env and data/, the same for all releases
set -euo pipefail

APP=${CORREL8_APP:-/home/correl8/app}
OWNER=${CORREL8_OWNER:-correl8}
PORT=${PORT:-6838}
KEEP=5
as_owner() { sudo -u "$OWNER" -H "$@"; }

use() { # the new link replaces the old one in one step
  as_owner ln -sfn "releases/$1" "$APP/next"
  as_owner mv -T "$APP/next" "$APP/current"
  as_owner sh -c "cd '$APP/current' && pm2 startOrRestart ecosystem.config.cjs --update-env && pm2 save" >/dev/null
}

answers() {
  for _ in $(seq 20); do
    curl -fsS -o /dev/null "http://127.0.0.1:$PORT/" 2>/dev/null && return 0
    sleep 1
  done
  return 1
}

previous=$(basename "$(readlink "$APP/current" 2>/dev/null || true)")

if [ "${1:-}" = --back ]; then
  # by the time of deployment
  target=$(as_owner ls -1t "$APP/releases" 2>/dev/null | grep -A1 -Fx -- "$previous" | tail -1 || true)
  [ -n "$target" ] && [ "$target" != "$previous" ] || { echo "There is no earlier release"; exit 1; }
  use "$target"
  answers || { echo "$target doesn't answer either: see pm2 logs correl8"; exit 1; }
  echo "Back to $target"
  exit
fi
[ $# -eq 0 ] || { echo "Usage: $0 [--back]"; exit 2; }

cd "$(dirname "$0")/.."
[ -z "$(git status --porcelain)" ] || { echo "Commit first: production gets only what is in git"; exit 1; }
as_owner test -f "$APP/shared/.env" || { echo "$APP/shared/.env is missing: see .env.example"; exit 1; }
npm test --silent >/dev/null || { echo "The tests fail: nothing was deployed"; exit 1; }

release=$(git rev-parse --short=12 HEAD)
folder=$APP/releases/$release
if [ "$release" = "$previous" ]; then echo "$release is in use already"; exit; fi
as_owner rm -rf "$folder"
as_owner mkdir -p "$folder" "$APP/shared/data"
git archive HEAD | as_owner tar -x -C "$folder"
as_owner ln -s ../../shared/.env "$folder/.env"
as_owner ln -s ../../shared/data "$folder/data"
as_owner sh -c "cd '$folder' && npm ci --omit=dev --no-audit --no-fund --silent"
# Loads every adapter and opens the settings, before anything changes
as_owner sh -c "cd '$folder' && node packages/cli/correl8.js list" >/dev/null

use "$release"
if ! answers; then
  echo "$release doesn't answer: see pm2 logs correl8"
  if [ -n "$previous" ]; then use "$previous"; echo "Back to $previous"; fi
  exit 1
fi
as_owner sh -c "cd '$APP/releases' && ls -1t | tail -n +$((KEEP + 1)) | grep -vFx '$release' | xargs -r rm -rf --"
echo "$release is in use"
