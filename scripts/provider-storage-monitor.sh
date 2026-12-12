#!/bin/bash
# Read-only storage observations. The status and lock live outside the runtime.
set -euo pipefail
H=/home/vic/data_providers
O="$H/.local/provider-storage"
mkdir -p "$O"
exec 9>"$O/monitor.lock"
flock -n 9 || exit 0
# The Windows capacity observation path is host-specific: one line in a git-ignored file.
source=$(head -n1 "$O/windows-source" 2>/dev/null || true)
if [[ -f "$source" ]]; then
 cp "$source" "$O/windows-space.tmp"
 chown vic:vic "$O/windows-space.tmp"
 chmod 0640 "$O/windows-space.tmp"
 mv "$O/windows-space.tmp" "$O/windows-space.env"
fi

now=$(date +%s)
ready=false
reason=storage_or_capacity_gate_failed
ext4=0
# Use the guard's measurement. A second df can fail before an old ready status is replaced.
guard_status=0
available=$("$H/scripts/provider-storage-guard.sh" --print-ext4-free-bytes 2>"$O/last-check.out") || guard_status=$?
if [[ $available =~ ^(0|[1-9][0-9]*)$ ]]; then
 ext4=$available
 if (( guard_status == 0 )); then ready=true; reason=ready; fi
fi
printf '{"observed_epoch":%s,"ready":%s,"reason":"%s","ext4_free_bytes":%s}\n' \
 "$now" "$ready" "$reason" "$ext4" > "$O/status.tmp"
chown vic:vic "$O/status.tmp"
mv "$O/status.tmp" "$O/status.json"
