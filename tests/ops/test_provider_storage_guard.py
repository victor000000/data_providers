"""Exercise storage admission with a temporary runtime and simulated OS observations."""
import json
import os
import runpy
import shlex
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch


PROJECT = Path(__file__).resolve().parents[2]
GUARD = PROJECT / "scripts/provider-storage-guard.sh"
PROBE = PROJECT / "scripts/provider_storage_probe.py"
MONITOR = PROJECT / "scripts/provider-storage-monitor.sh"
UUID = "5a33ec6d-e682-401b-a222-68beb45c0e68"
NOW = 1_800_000_000


class ProviderStorageGuardTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        runtime = root / "runtime"
        runtime.mkdir()
        self.pointer = runtime / "lake/CURRENT"
        self.pointer.parent.mkdir()
        self.pointer.write_bytes(b"20990102T030405Z_f00dabcd\n")
        device = runtime.stat().st_dev
        self.disk = root / "sys/devices/block/mockdisk"
        self.state = self.disk / "device/state"
        self.state.parent.mkdir(parents=True)
        self.state.write_text("running\n")
        self.guard = root / "scripts" / GUARD.name
        self.guard.parent.mkdir()
        shutil.copy2(GUARD, self.guard)
        self.probe = self.guard.parent / PROBE.name
        shutil.copy2(PROBE, self.probe)
        self.space = root / ".local/provider-storage/windows-space.env"
        self.space.parent.mkdir(parents=True)

        fake_bin = root / "bin"
        fake_bin.mkdir()
        commands = {
            "findmnt": '''[ "$1 $2" = "-C -n" ] || exit 1
shift 2
raw=0
if [ "$1" = -r ]; then raw=1; shift; fi
[ "$1" = -o ] && [ "$3" = -M ] && [ "$4" = "$TEST_RUNTIME" ] || exit 1
case "$2" in
  UUID) echo "$TEST_UUID" ;;
  TARGET) echo "$TEST_TARGET" ;;
  FSROOT) echo "$TEST_FSROOT" ;;
  MAJ:MIN)
    # findmnt right-aligns the device number unless raw output is selected.
    if [ "$raw" = 1 ]; then echo "$TEST_DEVNO"; else echo "  $TEST_DEVNO "; fi ;;
  *) exit 1 ;;
esac
test "$2" != "${TEST_FAILED_FIELD:-}"''',
            "readlink": '''test "$1" = -e && test "$2" = -- && test "$3" = "/sys/dev/block/$TEST_DEVNO" || exit 1
exec /usr/bin/readlink -e -- "$TEST_BLOCK"''',
            "df": '''[ "$1" = -B1 ] && [ "$2" = --output=avail ] && [ "$3" = "$TEST_RUNTIME" ] || exit 1
if [ -n "${TEST_DF_LOG:-}" ]; then echo "$3" >> "$TEST_DF_LOG"; fi
if [ -n "${TEST_STATE_AFTER_READ:-}" ]; then echo "$TEST_STATE_AFTER_READ" > "$TEST_BLOCK/device/state"; fi
echo Avail
echo "$TEST_AVAILABLE"
exit "${TEST_DF_STATUS:-0}"''',
            "date": 'test "$1" = +%s && echo "$TEST_NOW"',
            "chown": 'exit 0',
        }
        for name, script in commands.items():
            executable = fake_bin / name
            executable.write_text("#!/bin/sh\n" + script + "\n")
            executable.chmod(0o755)

        self.env = dict(PATH=os.pathsep.join([str(fake_bin), os.defpath]), TEST_RUNTIME=str(runtime),
                        TEST_TARGET=str(runtime), TEST_UUID=UUID, TEST_FSROOT="/runtime",
                        TEST_NOW=str(NOW), TEST_AVAILABLE="21474836480", TEST_BLOCK=str(self.disk),
                        TEST_DEVNO=f"{os.major(device)}:{os.minor(device)}")
        self.fields = dict(OBSERVED_EPOCH=NOW, S_FREE_BYTES=8_000_000_000,
                           C_FREE_BYTES=16_106_127_360, TARGET_MATCH=1)

    def write_observation(self, fields, newline="\n"):
        self.space.write_bytes("".join(f"{key}={value}{newline}" for key, value in fields.items()).encode())

    def check_guard(self, reason=None, *, detail=None, **env):
        result = subprocess.run([self.guard], env=self.env | env, capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 75 if reason else 0, result.stderr)
        self.assertEqual(result.stdout, "")
        if reason:
            self.assertIn(f"provider storage unavailable: {reason};", result.stderr)
        if detail:
            self.assertIn(detail, result.stderr)

    def test_accepts_seagate_observation_at_all_three_reserve_floors(self):
        for newline in ("\n", "\r\n"):
            with self.subTest(newline=newline):
                self.write_observation(self.fields, newline=newline)
                self.check_guard()

    def test_rejects_legacy_or_mixed_observation(self):
        for include_seagate in (False, True):
            with self.subTest(include_seagate=include_seagate):
                fields = self.fields | {"F_FREE_BYTES": 90_000_000_000}
                if not include_seagate:
                    del fields["S_FREE_BYTES"]
                self.write_observation(fields)
                self.check_guard("unknown_space_field")

    def test_checks_observation_identity_and_each_windows_reserve(self):
        cases = (
            ("TARGET_MATCH", 0, "incomplete_or_wrong_windows_volume"),
            ("S_FREE_BYTES", 7_999_999_999, "windows_S_reserve_below_8GB"),
            ("C_FREE_BYTES", 16_106_127_359, "windows_C_reserve_below_15GiB"),
            ("S_FREE_BYTES", "invalid", "invalid_space_observation"),
        )
        for field, value, reason in cases:
            with self.subTest(field=field, value=value):
                self.write_observation(self.fields | {field: value})
                self.check_guard(reason)

    def test_missing_file_or_required_field(self):
        self.check_guard("missing_windows_space_observation")
        for field in self.fields:
            with self.subTest(missing=field):
                self.write_observation({k: v for k, v in self.fields.items() if k != field})
                self.check_guard("incomplete_or_wrong_windows_volume")

    def test_observation_clock_bounds(self):
        for offset, accepted in ((-601, False), (-600, True), (300, True), (301, False)):
            with self.subTest(offset=offset):
                self.write_observation(self.fields | {"OBSERVED_EPOCH": NOW + offset})
                self.check_guard(None if accepted else "stale_or_future_space_observation")

    def test_checks_uuid_bind_subtree_and_ext4_space(self):
        self.write_observation(self.fields)
        cases = (
            ("TEST_UUID", "another-uuid", "wrong_or_missing_volume"),
            ("TEST_TARGET", "/", "missing_runtime_bind"),
            ("TEST_FSROOT", "/", "wrong_runtime_subtree"),
            ("TEST_AVAILABLE", "21474836479", "ext4_reserve_below_20GiB"),
            ("TEST_AVAILABLE", "unknown", "invalid_ext4_space"),
        )
        for field, value, reason in cases:
            with self.subTest(field=field, value=value):
                self.check_guard(reason, **{field: value})

    def test_cached_uuid_and_space_cannot_admit_an_offline_device(self):
        self.write_observation(self.fields)
        touched = self.guard.parent.parent / "file-read-attempted"
        self.probe.write_text(f"from pathlib import Path\nPath({str(touched)!r}).touch()\n")
        for state in ("offline", "transport-offline", "blocked", "unknown", ""):
            with self.subTest(state=state):
                self.state.write_text(state + "\n")
                self.check_guard(f"backing_device_not_running ({state})")
                self.assertFalse(touched.exists())

    def test_requires_a_known_backing_device_and_readable_state(self):
        self.write_observation(self.fields)
        self.check_guard("missing_backing_device", TEST_DEVNO="unknown")
        self.check_guard("missing_backing_device", TEST_BLOCK=str(self.disk / "missing"))
        self.state.unlink()
        self.check_guard("backing_device_state_unavailable")

    def test_rejects_plausible_output_from_failed_mount_lookups(self):
        self.write_observation(self.fields)
        errors = {"TARGET": "missing_runtime_bind", "FSROOT": "wrong_runtime_subtree",
                  "MAJ:MIN": "missing_backing_device", "UUID": "wrong_or_missing_volume"}
        for field, reason in errors.items():
            with self.subTest(field=field):
                self.check_guard(reason, TEST_FAILED_FIELD=field)

    def test_partition_checks_its_containing_scsi_disk(self):
        self.write_observation(self.fields)
        partition = self.disk / "mockdisk1"
        partition.mkdir()
        (partition / "partition").write_text("1\n")
        self.check_guard(TEST_BLOCK=str(partition))
        self.state.write_text("offline\n")
        self.check_guard("backing_device_not_running (offline)", TEST_BLOCK=str(partition))

    def test_device_falls_offline_during_the_check(self):
        self.write_observation(self.fields)
        self.check_guard("backing_device_not_running (offline)", TEST_STATE_AFTER_READ="offline")

    def test_release_pointer_must_be_on_the_mount_and_have_readable_data(self):
        self.write_observation(self.fields)
        self.check_guard("release_pointer_read_failed", detail="different device", TEST_DEVNO="412:17")
        self.pointer.unlink()
        self.check_guard("release_pointer_read_failed")
        self.pointer.symlink_to(self.space)
        self.check_guard("release_pointer_read_failed")
        self.pointer.unlink()
        for payload in (b"", b"\x00" * 26):
            with self.subTest(payload=payload):
                self.pointer.write_bytes(payload)
                self.check_guard("release_pointer_read_failed")

    def test_release_pointer_bypasses_the_page_cache_on_the_same_descriptor(self):
        read_pointer = runpy.run_path(str(PROBE))["read_pointer"]
        with (patch("os.open", wraps=os.open) as opened, patch("os.fstat", wraps=os.fstat) as fstat,
              patch("os.readv", wraps=os.readv) as read):
            read_pointer(self.pointer, self.env["TEST_DEVNO"])
        flags = opened.call_args.args[1]
        self.assertEqual(flags & os.O_ACCMODE, os.O_RDONLY)
        self.assertTrue(flags & os.O_DIRECT)
        self.assertTrue(flags & os.O_NOFOLLOW)
        fstat.assert_called_once()
        read.assert_called_once()
        self.assertEqual(fstat.call_args.args[0], read.call_args.args[0])

    def test_metadata_eio_data_eio_and_short_successful_read(self):
        self.write_observation(self.fields)
        cases = (
            ("os.fstat", "side_effect=OSError(5, 'fixture metadata EIO')", "fixture metadata EIO"),
            ("os.readv", "side_effect=OSError(5, 'fixture data EIO')", "fixture data EIO"),
            ("os.readv", "return_value=1", "short direct read"),
        )
        for call, outcome, detail in cases:
            with self.subTest(call=call, outcome=outcome):
                # Inject a syscall result only into the temporary copy of the probe.
                self.probe.write_text(f"from unittest.mock import patch\npatch({call!r}, {outcome}).start()\n"
                                      + PROBE.read_text())
                self.check_guard("release_pointer_read_failed", detail=detail)

    def test_timed_out_read_and_failed_df_with_plausible_output(self):
        self.write_observation(self.fields)
        self.check_guard("ext4_space_query_failed", TEST_DF_STATUS="1")
        self.probe.write_text("import time\ntime.sleep(60)\n")
        timeout = self.guard.parent.parent / "bin/timeout"
        timeout.write_text('#!/bin/sh\n[ "$1 $2 $3" = "-k 1s 5s" ] || exit 2\n'
                           'shift 3\nexec /usr/bin/timeout -k 0.2s 0.2s "$@"\n')
        timeout.chmod(0o755)
        self.check_guard("release_pointer_read_failed")

    def test_monitor_replaces_previous_ready_status_when_checks_fail(self):
        root = self.guard.parent.parent
        monitor = root / "monitor.sh"
        script = MONITOR.read_text()
        for setting, value in (("H=/home/vic/data_providers", root),
                               ('source=$(head -n1 "$O/windows-source" 2>/dev/null || true)', root / "host.env")):
            self.assertEqual(script.count(setting), 1)
            script = script.replace(setting, setting.partition("=")[0] + "=" + shlex.quote(str(value)))
        monitor.write_text(script)
        self.write_observation(self.fields, newline="\r\n")
        self.space.rename(root / "host.env")
        status = self.space.parent / "status.json"
        df_log = root / "df-calls"

        def check_status(ready, free, df_calls=1, **env):
            df_log.write_text("")
            environment = self.env | {"TEST_DF_LOG": str(df_log)} | env
            subprocess.run(["/bin/bash", monitor], env=environment, check=True, capture_output=True, timeout=10)
            result = json.loads(status.read_text())
            self.assertIs(result["ready"], ready)
            self.assertEqual(result["ext4_free_bytes"], free)
            self.assertEqual(df_log.read_text().splitlines(), [self.env["TEST_RUNTIME"]] * df_calls)

        floor = int(self.env["TEST_AVAILABLE"])
        check_status(True, floor)
        self.state.write_text("offline\n")
        check_status(False, 0, df_calls=0)
        self.state.write_text("running\n")
        check_status(True, floor)
        check_status(False, 0, TEST_DF_STATUS="1")
        check_status(False, floor - 1, TEST_AVAILABLE=str(floor - 1))
        check_status(True, floor)
        self.probe.write_text("from unittest.mock import patch\n"
                              "patch('os.readv', side_effect=OSError(5, 'fixture data EIO')).start()\n"
                              + PROBE.read_text())
        check_status(False, 0, df_calls=0)
        self.assertIn("fixture data EIO", (self.space.parent / "last-check.out").read_text())
        shutil.copy2(PROBE, self.probe)
        check_status(True, floor)
        self.pointer.unlink()
        check_status(False, 0, df_calls=0)

    def test_launchers_stop_at_simulated_operator_hold_before_storage_or_work(self):
        root = self.guard.parent.parent
        hold = root / ".local/storage-migration-20261108/HOLD.json"
        hold.parent.mkdir()
        hold.write_bytes(b'{"owner": "fixture"}\n')
        (self.space.parent / "enabled").touch()
        attempted = root / "storage-guard-invoked"
        self.guard.write_text(f"#!/bin/sh\ntouch {shlex.quote(str(attempted))}\nexit 75\n")
        for name, args in (("native.sh", ["/bin/false"]), ("ensure_thetadata.sh", [])):
            with self.subTest(name=name):
                launcher = self.guard.parent / name
                shutil.copy2(PROJECT / "scripts" / name, launcher)
                result = subprocess.run([launcher, *args], env=self.env, capture_output=True, timeout=5)
                self.assertEqual(result.returncode, 75)
                self.assertIn(b"paused", result.stderr)
                self.assertFalse(attempted.exists())
                self.assertEqual(hold.read_bytes(), b'{"owner": "fixture"}\n')


if __name__ == "__main__":
    unittest.main()
