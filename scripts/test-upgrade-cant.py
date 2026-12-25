#!/usr/bin/env python3
"""Synthetic stopped stores and fake candidates only. Never invoke a real Cant."""
from argparse import Namespace
from contextlib import closing
import importlib.util
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

SCRIPT = Path(__file__).with_name("upgrade-cant.py")
spec = importlib.util.spec_from_file_location("upgrade", SCRIPT)
up = importlib.util.module_from_spec(spec)
spec.loader.exec_module(up)
PREVIOUS = "cant-janet-runner-previous"
PREVIOUS_2 = "cant-janet-runner-previous-2"
PREVIOUS_3 = "cant-janet-runner-previous-3"
PREVIOUS_4 = "cant-janet-runner-previous-4"
CHECK = '''#!/usr/bin/python3 -I
import os, sys
from pathlib import Path
assert sys.argv[1:3] == ["checkpoint-check", "--data-dir"]
assert not any(k.startswith("CANT_") for k in os.environ)
assert Path(os.environ["HOME"]) == Path.cwd()
assert Path(sys.argv[0]) == Path.cwd() / "bin/cant"
assert Path(sys.argv[0]).with_name("cant-janet-runner-previous").is_file()
assert Path(sys.argv[0]).with_name("cant-janet-runner-previous-2").is_file()
assert Path(sys.argv[0]).with_name("cant-janet-runner-previous-3").is_file()
assert Path(sys.argv[0]).with_name("cant-janet-runner-previous-4").is_file()
data = Path(sys.argv[3])
assert data == Path.cwd() / "data"
assert set(os.listdir(data)) == {"cant.db", "cant.db.lock", "cant.db-wal", "cant.db-shm", "janet.key", "checkpoints"}
assert (data / "checkpoints/aa/body").read_bytes() == b"saved"
(data / "janet.key").unlink()  # Must not affect original or backup.
print('{"verified":2,"evicted":1,"inFlight":1,"unavailable":1}')
'''


class UpgradeTest(unittest.TestCase):
    def setUp(self):
        base = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.bin, self.new, self.data = base / "bin", base / "candidate", base / "state"
        self.backup = base / "backup"
        self.args = Namespace(bin_dir=self.bin, candidate_bin=self.new, data_dir=self.data,
                              manifest=base / "manifest.json", apply=True, backup=self.backup)
        for root in (self.bin, self.new, self.data):
            root.mkdir(mode=0o700)
        for name in up.MANAGED:
            if name != PREVIOUS_4:
                (self.bin / name).write_text("old " + name)
                (self.bin / name).chmod(0o700)
            (self.new / name).write_text(CHECK if name == "cant" else "new " + name)
            (self.new / name).chmod(0o700)
        self.pin()
        (self.data / "cant.db.lock").touch()
        with closing(sqlite3.connect(self.data / "cant.db")) as db:
            db.execute("CREATE TABLE repl_checkpoints(phase TEXT)")
            db.executemany("INSERT INTO repl_checkpoints VALUES (?)", [(p,) for p in [*up.PHASES, "clean"]])
            db.commit()
        (self.data / "cant.db-wal").touch()
        (self.data / "cant.db-shm").write_bytes(b"index")
        (self.data / "janet.key").write_bytes(b"x" * 32)
        for folder in ("checkpoints", "checkpoints/aa", "driver-sessions", "blobs"):
            (self.data / folder).mkdir(mode=0o700)
            (self.data / folder / "body").write_bytes(b"saved")
        self.original = up.snapshot(self.data)

    def pin(self):
        self.old, self.candidate = [{p.name: up.digest(p) for p in d.iterdir()} for d in (self.bin, self.new)]
        self.write_manifest(self.candidate)

    def write_manifest(self, candidate):
        self.args.manifest.write_text(json.dumps(dict(installed=self.old, candidate=candidate)))
        self.args.expect_manifest = up.digest(self.args.manifest)

    def add_installed_fifth_runner(self):
        (self.bin / PREVIOUS_4).write_text("old " + PREVIOUS_4)
        (self.bin / PREVIOUS_4).chmod(0o700)
        self.pin()

    def test_preflight_only(self):
        result = subprocess.run([sys.executable, "-I", "-B", SCRIPT, "--bin-dir", self.bin,
                                 "--candidate-bin", self.new, "--data-dir", self.data,
                                 "--manifest", self.args.manifest, "--expect-manifest", self.args.expect_manifest],
                                env={"CANT_SOCKET": "not-for-check"}, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("Preflight only", result.stdout)
        self.assertIn('"inFlight": 1', result.stdout)
        self.assertEqual(self.original, up.snapshot(self.data))
        up.check_bins(self.bin, self.old)

    def test_apply_preserves_backup_and_unmanaged_tools(self):
        (self.bin / "other").touch()
        report = up.upgrade(self.args)
        self.assertEqual(report, dict(verified=2, inFlight=1, unavailable=1, evicted=1))
        self.assertTrue((self.bin / "other").exists())
        up.check_bins(self.bin, self.candidate, shared=True)
        up.check_bins(self.backup / "bin", self.old)
        self.assertEqual(self.original, up.snapshot(self.backup / "data"))
        self.assertEqual(self.original, up.snapshot(self.data))

    def test_exchange_existing_fifth_runner(self):
        self.add_installed_fifth_runner()
        up.upgrade(self.args)
        up.check_bins(self.bin, self.candidate)
        up.check_bins(self.backup / "bin", self.old)

    def test_reject_failure_undercount_and_invalid_results(self):
        for code in ('raise SystemExit(1)', 'print("ok")', 'print("{}")',
                     CHECK.splitlines()[-1].replace('"verified":2', '"verified":1'),
                     CHECK.splitlines()[-1].replace('"evicted":1', '"evicted":0'),
                     CHECK.splitlines()[-1].replace('"inFlight":1', '"inFlight":true')):
            with self.subTest(code=code):
                (self.new / "cant").write_text("#!/usr/bin/python3 -I\n" + code)
                self.pin()
                with self.assertRaises(ValueError):
                    up.upgrade(self.args)
                self.assertFalse(self.backup.exists())
                up.check_bins(self.bin, self.old)

    def test_require_pins_and_preserve_optional_siblings(self):
        with patch.object(up, "admit") as run:
            self.args.manifest.write_text("{}")
            with self.assertRaisesRegex(ValueError, "manifest digest"):
                up.upgrade(self.args)
            self.pin()
            (self.new / "cant").write_bytes(b"unapproved")
            with self.assertRaisesRegex(ValueError, "cant digest"):
                up.upgrade(self.args)
            (self.new / "cant-psychoscript-runner").unlink()
            self.pin()
            with self.assertRaisesRegex(ValueError, "drop"):
                up.upgrade(self.args)
            run.assert_not_called()

    def test_cannot_drop_fifth_runner(self):
        self.add_installed_fifth_runner()
        (self.new / PREVIOUS_4).unlink()
        self.pin()
        with self.assertRaisesRegex(ValueError, "drop"):
            up.manifest(self.args)

    def test_require_contiguous_distinct_janet_runners(self):
        for missing in ((PREVIOUS,), (PREVIOUS_2,), (PREVIOUS_3,), (PREVIOUS, PREVIOUS_2), (PREVIOUS, PREVIOUS_3)):
            with self.subTest(missing=missing):
                self.write_manifest({k: v for k, v in self.candidate.items() if k not in missing})
                with self.assertRaisesRegex(ValueError, "missing previous"):
                    up.manifest(self.args)
        for name in (PREVIOUS_2, PREVIOUS_3, PREVIOUS_4):
            with self.subTest(duplicate=name):
                self.write_manifest({**self.candidate, name: self.candidate[PREVIOUS]})
                with self.assertRaisesRegex(ValueError, "duplicate Janet"):
                    up.manifest(self.args)

    def test_reject_malformed_or_out_of_range_pin(self):
        for name, digest in ((PREVIOUS_4, "bad"), ("cant-janet-runner-previous-5", "a" * 64)):
            with self.subTest(name=name):
                self.write_manifest({**self.candidate, name: digest})
                with self.assertRaisesRegex(ValueError, "invalid binary set or digest"):
                    up.manifest(self.args)

    def test_locks_and_existing_backup(self):
        for path in (self.bin, self.data / "cant.db.lock"):
            with up.locked(path), self.assertRaises(BlockingIOError):
                up.upgrade(self.args)
        self.backup.mkdir()
        with self.assertRaisesRegex(ValueError, "new backup"):
            up.upgrade(self.args)

    def test_unclean_store_or_link(self):
        wal = self.data / "cant.db-wal"
        wal.write_bytes(b"pending")
        with self.assertRaisesRegex(ValueError, "clean shutdown"):
            up.upgrade(self.args)
        wal.unlink()
        wal.symlink_to("cant.db")
        with self.assertRaisesRegex(ValueError, "linked"):
            up.upgrade(self.args)
        self.assertFalse(self.backup.exists())

    def test_recheck_after_admission(self):
        for path in (self.bin / "cant", self.new / PREVIOUS, self.new / PREVIOUS_2, self.new / PREVIOUS_3,
                     self.new / PREVIOUS_4, self.data / "janet.key", self.args.manifest):
            before = path.read_bytes()
            with self.subTest(path=path.name), patch.object(up, "admit", lambda work: path.write_bytes(b"changed")):
                with self.assertRaises(ValueError):
                    up.upgrade(self.args)
                self.assertFalse(self.backup.exists())
                path.write_bytes(before)
                up.check_bins(self.bin, self.old)

    def inject_rollback_fault(self, interrupt):
        move = up.move
        host = self.bin / "cant"

        def race(src, dst, exchange=False):
            if dst == host:
                host.write_bytes(b"first replacement")
            elif src == host:
                if interrupt:
                    raise OSError("rollback interrupted")
                host.write_bytes(b"second replacement")  # after rollback guard
            move(src, dst, exchange)

        with patch.object(up, "move", race), self.assertRaisesRegex(ValueError, "retained staging") as error:
            up.upgrade(self.args)
        retained, = self.bin.glob(".cant-upgrade-*")
        self.assertIn(str(retained), str(error.exception))
        self.assertFalse((retained / "data").exists())
        up.check_bins(self.backup / "bin", self.old)
        return (retained / "bin/cant").read_bytes()

    def test_failed_reverse_exchange_keeps_displaced_binary(self):
        self.assertEqual(self.inject_rollback_fault(True), b"first replacement")

    def test_reverse_exchange_detects_intervening_replacement(self):
        self.assertEqual(self.inject_rollback_fault(False), b"second replacement")
        self.assertEqual((self.bin / "cant").read_bytes(), b"first replacement")

    def test_new_sibling_does_not_clobber_concurrent_install(self):
        move = up.move
        sibling = self.bin / PREVIOUS_4

        def race(src, dst, exchange=False):
            if dst == sibling:
                sibling.write_bytes(b"concurrent")
                sibling.chmod(0o700)
            move(src, dst, exchange)

        with patch.object(up, "move", race), self.assertRaisesRegex(ValueError, "retained staging"):
            up.upgrade(self.args)
        self.assertEqual(sibling.read_bytes(), b"concurrent")
        up.check_bins(self.bin, {**self.old, PREVIOUS_4: up.digest(sibling)}, shared=True)
        up.check_bins(self.backup / "bin", self.old)

    def test_competing_install_during_exchange_restores_other_files(self):
        self.assert_rollback()

    def test_rollback_existing_fifth_runner(self):
        self.add_installed_fifth_runner()
        self.assert_rollback()

    def assert_rollback(self):
        move = up.move
        host = self.bin / "cant"

        def race(src, dst, exchange=False):
            if dst == host:
                self.assertEqual(up.digest(self.bin / PREVIOUS_4), self.candidate[PREVIOUS_4])  # host last
                host.write_bytes(b"concurrent")
            move(src, dst, exchange)

        with patch.object(up, "move", race), self.assertRaisesRegex(ValueError, "concurrent"):
            up.upgrade(self.args)
        self.assertEqual(host.read_bytes(), b"concurrent")
        up.check_bins(self.bin, {**self.old, "cant": up.digest(host)}, shared=True)
        up.check_bins(self.backup / "bin", self.old)
        self.assertEqual(self.original, up.snapshot(self.backup / "data"))


if __name__ == "__main__":
    unittest.main()
