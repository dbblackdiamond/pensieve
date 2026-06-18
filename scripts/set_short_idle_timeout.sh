#!/usr/bin/env bash
# Sets a short episode idle timeout in configs/dev.env so the B1/B2 timing tests
# run in seconds instead of 30 minutes. You must restart `make dev` afterwards.
#
# Revert by editing configs/dev.env back to 30m (or removing the line) — see the
# note printed at the end.
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."   # repo root
ENVFILE=configs/dev.env
VALUE="${1:-10s}"

if grep -q '^PENSIEVE_EPISODE_IDLE_TIMEOUT=' "$ENVFILE"; then
  # portable in-place edit (BSD + GNU sed)
  sed -i.bak "s|^PENSIEVE_EPISODE_IDLE_TIMEOUT=.*|PENSIEVE_EPISODE_IDLE_TIMEOUT=$VALUE|" "$ENVFILE" && rm -f "$ENVFILE.bak"
else
  printf 'PENSIEVE_EPISODE_IDLE_TIMEOUT=%s\n' "$VALUE" >> "$ENVFILE"
fi

echo "set PENSIEVE_EPISODE_IDLE_TIMEOUT=$VALUE in $ENVFILE"
echo "RESTART REQUIRED: Ctrl-C the running 'make dev', then 'make dev' again."
echo "REMEMBER to revert this to 30m before treating dev as a realistic environment."
