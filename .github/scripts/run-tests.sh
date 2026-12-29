#!/usr/bin/env bash
set -euo pipefail

CONFIGURATION="${CONFIGURATION:-Release}"
LOG="$(mktemp)"
trap 'rm -f "$LOG"' EXIT

set +e
dotnet test --solution Locus.slnx \
  --configuration "$CONFIGURATION" \
  --no-build \
  --verbosity minimal 2>&1 | tee "$LOG"
status=${PIPESTATUS[0]}
set -e

if [ "$status" -ne 0 ]; then
  ESC=$'\033'
  sed \
    -e "s/${ESC}\[[0-9;]*m//g" \
    -e 's/\^\[\[[0-9;]*m//g' \
    -e 's/\r$//' \
    -e 's/^[[:space:]]*//' "$LOG" |
  while IFS= read -r line || [ -n "$line" ]; do
    case "$line" in
      'failed '*)
        name=${line#failed }
        name=${name//%/%25}
        name=${name//$'\r'/%0D}
        name=${name//$'\n'/%0A}
        printf '::error::Failed test: %s\n' "$name"
        ;;
    esac
  done
fi

exit "$status"
