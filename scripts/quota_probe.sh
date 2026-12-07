#!/usr/bin/env bash
# Probe that reports whether the session token quota is usable again.
# Override the check by setting FLOWFORGE_QUOTA_COMMAND to your own command.
# Exit code 0 means "quota available, go ahead and continue".
set -u
if [ -n "${FLOWFORGE_QUOTA_COMMAND:-}" ]; then
  eval "$FLOWFORGE_QUOTA_COMMAND"
  exit $?
fi
echo "[quota_probe] no FLOWFORGE_QUOTA_COMMAND configured, assuming the quota is available."
exit 0
