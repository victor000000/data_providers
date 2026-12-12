#!/usr/bin/env bash
# Storage availability/capacity admission; never mounts, creates stores or requests data.
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd -P)
runtime="$repo/runtime"
expected=5a33ec6d-e682-401b-a222-68beb45c0e68
fail() { echo "provider storage unavailable: $1; maintenance admission withheld" >&2; exit 75; }
# Look up the exact mount table entry before probing the filesystem.
mount_field() { findmnt -C -n -r -o "$1" -M "$runtime" 2>/dev/null; }
target=$(mount_field TARGET) && [[ "$target" == "$runtime" ]] || fail missing_runtime_bind
subtree=$(mount_field FSROOT) && [[ "$subtree" == /runtime ]] || fail wrong_runtime_subtree
device=$(mount_field MAJ:MIN) || fail missing_backing_device
[[ $device =~ ^[0-9]+:[0-9]+$ ]] || fail missing_backing_device
block=$(readlink -e -- "/sys/dev/block/$device") || fail missing_backing_device
# A partition exposes its SCSI state on the containing disk.
if [[ -e "$block/partition" ]]; then block=${block%/*}; fi
check_device_state() {
 local state
 { IFS= read -r state < "$block/device/state"; } 2>/dev/null || fail backing_device_state_unavailable
 [[ "$state" == running ]] || fail "backing_device_not_running ($state)"
}
check_device_state
uuid=$(mount_field UUID) && [[ "$uuid" == "$expected" ]] || fail wrong_or_missing_volume
space="$repo/.local/provider-storage/windows-space.env"
[[ -f "$space" ]] || fail missing_windows_space_observation
observed= s_free= c_free= target_match=
while IFS='=' read -r key value; do
 value=${value%$'\r'}
 [[ "$value" =~ ^(0|[1-9][0-9]{0,17})$ ]] || fail invalid_space_observation
 case "$key" in
  OBSERVED_EPOCH) observed=$value;;
  S_FREE_BYTES) s_free=$value;;
  C_FREE_BYTES) c_free=$value;;
  TARGET_MATCH) target_match=$value;;
  *) fail unknown_space_field;;
 esac
done < "$space"
[[ -n "$observed" && -n "$s_free" && -n "$c_free" && "$target_match" == 1 ]] || fail incomplete_or_wrong_windows_volume
now=$(date +%s)
(( now-observed <= 600 && observed-now <= 300 )) || fail stale_or_future_space_observation
(( s_free >= 8000000000 )) || fail windows_S_reserve_below_8GB
(( c_free >= 16106127360 )) || fail windows_C_reserve_below_15GiB
timeout -k 1s 5s /usr/bin/python3 -ISB "$repo/scripts/provider_storage_probe.py" \
 "$runtime/lake/CURRENT" "$device" || fail release_pointer_read_failed
available=$(timeout -k 1s 5s df -B1 --output=avail "$runtime" | tail -n 1 | tr -d ' ') || fail ext4_space_query_failed
[[ "$available" =~ ^[0-9]+$ ]] || fail invalid_ext4_space
check_device_state
if [[ ${1-} == --print-ext4-free-bytes ]]; then printf '%s\n' "$available"; fi
(( available >= 21474836480 )) || fail ext4_reserve_below_20GiB
