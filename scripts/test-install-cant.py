#!/usr/bin/env python3
"""Unit tests for scripts/install-cant.py and scripts/rollback-cant.py."""
import importlib.util
import json
import os
from pathlib import Path
import tempfile
import unittest

SCRIPTS = Path(__file__).resolve().parent


def load_mod(name: str, filename: str):
    spec = importlib.util.spec_from_file_location(name, SCRIPTS / filename)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


inst = load_mod("install_cant", "install-cant.py")
rb = load_mod("rollback_cant", "rollback-cant.py")

FAKE_CANT_TEMPLATE = '''#!/usr/bin/python3 -I
import json, sys, time
from pathlib import Path

args = sys.argv[1:]
if args == ["--version"]:
    print("cant {tag}")
    raise SystemExit(0)
if "daemon" in args:
    time.sleep(30)
    raise SystemExit(0)
if "shutdown" in args:
    raise SystemExit(0)
if "repl" in args:
    if {smoke_fail}:
        print("repl · demo · g1/#1 · lost\\nWarning: REPL workspace unavailable.", file=sys.stderr)
        raise SystemExit(1)
    print("2")
    raise SystemExit(0)
if "restart" in args:
    Path("{log}").write_text("restarted {tag} " + " ".join(args) + "\\n")
    print("Cant daemon restarted.")
    raise SystemExit(0)
if "ping" in args:
    print(json.dumps({{"type": "pong", "supervised": {supervised}}}))
    raise SystemExit(0)
raise SystemExit(1)
'''


class InstallRollbackTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.bin = self.tmp / "bin"
        self.cand = self.tmp / "cand"
        self.rollback = self.tmp / "rollback"
        self.log = self.tmp / "restart.log"
        self.bin.mkdir(mode=0o700)
        self.cand.mkdir(mode=0o700)

        self._write_set(self.bin, "old", include_legacy=True, supervised=True)
        self._write_set(self.cand, "new", include_legacy=False, supervised=True)

    def _write_set(self, dest: Path, tag: str, *, include_legacy: bool, supervised: bool, smoke_fail: bool = False):
        names = ["cant", "cant-janet-runner", "cant-monty-runner", "cant-lua-runner", "cant-psychoscript-runner"]
        if include_legacy:
            names.append("cant-janet-runner-previous")
        for name in names:
            p = dest / name
            if name == "cant":
                p.write_text(FAKE_CANT_TEMPLATE.format(tag=tag, log=self.log, supervised=supervised, smoke_fail=smoke_fail))
            else:
                p.write_text(f"{tag}-{name}\n")
            p.chmod(0o700)

    def test_candidate_smoke_eval_rejects_mismatched_runner(self):
        old_cant_sha = inst.sha(self.bin / "cant")
        self._write_set(self.cand, "broken", include_legacy=False, supervised=True, smoke_fail=True)
        rc = inst.main([
            "--candidate-bin", str(self.cand),
            "--bin-dir", str(self.bin),
            "--rollback-dir", str(self.rollback),
        ])
        self.assertEqual(rc, 1)
        self.assertEqual(inst.sha(self.bin / "cant"), old_cant_sha)
        self.assertFalse((self.rollback / "pending.json").exists())

    def test_atomic_swap_backs_up_prev_cleans_legacy_and_arms_marker(self):
        old_cant_sha = inst.sha(self.bin / "cant")
        new_cant_sha = inst.sha(self.cand / "cant")

        rc = inst.main([
            "--candidate-bin", str(self.cand),
            "--bin-dir", str(self.bin),
            "--rollback-dir", str(self.rollback),
        ])
        self.assertEqual(rc, 0)
        self.assertEqual(inst.sha(self.bin / "cant"), new_cant_sha)
        self.assertFalse((self.bin / "cant-janet-runner-previous").exists())
        self.assertEqual(inst.sha(self.rollback / "prev/cant"), old_cant_sha)
        self.assertTrue((self.rollback / "prev/cant-janet-runner-previous").is_file())
        # Supervised daemon leaves pending.json for ExecStartPost --mark-healthy.
        self.assertTrue((self.rollback / "pending.json").is_file())
        self.assertEqual(self.log.read_text().strip(), "restarted new restart")

        # ExecStartPost --mark-healthy clears the marker so later unrelated crashes don't roll back.
        self.assertEqual(rb.main(["--rollback-dir", str(self.rollback), "--mark-healthy"]), 0)
        self.assertFalse((self.rollback / "pending.json").exists())
        # Subsequent rollback invocation is a safe no-op!
        self.assertEqual(rb.main(["--rollback-dir", str(self.rollback), "--no-start"]), 0)
        self.assertEqual(inst.sha(self.bin / "cant"), new_cant_sha)

    def test_one_shot_rollback_restores_prev_and_prevents_infinite_loop(self):
        old_hashes = {p.name: inst.sha(p) for p in self.bin.iterdir()}
        rc = inst.main([
            "--candidate-bin", str(self.cand),
            "--bin-dir", str(self.bin),
            "--rollback-dir", str(self.rollback),
            "--no-restart",
        ])
        self.assertEqual(rc, 0)
        self.assertTrue((self.rollback / "pending.json").is_file())

        # First rollback restores .prev binaries and consumes pending.json.
        self.assertEqual(rb.main(["--rollback-dir", str(self.rollback), "--no-start"]), 0)
        self.assertFalse((self.rollback / "pending.json").exists())
        self.assertTrue((self.rollback / "last-rollback.json").is_file())
        for name, expected in old_hashes.items():
            self.assertEqual(inst.sha(self.bin / name), expected)

        # Second rollback invocation (e.g., if .prev ALSO fails due to bad config) MUST NOT loop!
        (self.bin / "cant").write_text("sentinel-untouched\n")
        (self.bin / "cant").chmod(0o700)
        self.assertEqual(rb.main(["--rollback-dir", str(self.rollback), "--no-start"]), 0)
        self.assertEqual((self.bin / "cant").read_text(), "sentinel-untouched\n")

    def test_non_systemd_install_clears_marker_after_healthy_restart(self):
        self._write_set(self.cand, "standalone", include_legacy=False, supervised=False)
        rc = inst.main([
            "--candidate-bin", str(self.cand),
            "--bin-dir", str(self.bin),
            "--rollback-dir", str(self.rollback),
        ])
        self.assertEqual(rc, 0)
        self.assertFalse((self.rollback / "pending.json").exists())

    def test_manifest_pin_rejects_tampered_candidate(self):
        manifest = self.tmp / "manifest.json"
        cand_hashes = {p.name: inst.sha(p) for p in self.cand.iterdir()}
        manifest.write_text(json.dumps({"candidate": cand_hashes}))
        digest = inst.sha(manifest)

        (self.cand / "cant-janet-runner").write_text("tampered\n")
        rc = inst.main([
            "--candidate-bin", str(self.cand),
            "--bin-dir", str(self.bin),
            "--rollback-dir", str(self.rollback),
            "--manifest", str(manifest),
            "--expect-manifest", digest,
            "--no-restart",
        ])
        self.assertEqual(rc, 1)
        self.assertFalse((self.rollback / "pending.json").exists())

    def test_rollback_runs_reset_failed_before_start(self):
        rc = inst.main([
            "--candidate-bin", str(self.cand),
            "--bin-dir", str(self.bin),
            "--rollback-dir", str(self.rollback),
            "--no-restart",
        ])
        self.assertEqual(rc, 0)

        sc_log = self.tmp / "systemctl.log"
        fake_sc = self.tmp / "fake-systemctl"
        fake_sc.write_text(
            f"#!/usr/bin/env python3\n"
            f"import pathlib, sys\n"
            f"pathlib.Path({str(sc_log)!r}).open('a').write(' '.join(sys.argv[1:]) + '\\n')\n"
        )
        fake_sc.chmod(0o700)

        self.assertEqual(
            rb.main([
                "--rollback-dir", str(self.rollback),
                "--service", "cant.service",
                "--systemctl", str(fake_sc),
            ]),
            0,
        )
        self.assertEqual(
            sc_log.read_text().splitlines(),
            ["--user reset-failed cant.service", "--user start cant.service"],
        )

    def test_install_fails_loudly_if_automatic_rollback_restored_prev_during_restart(self):
        # Simulate a candidate whose `cant restart` exits 0 only because systemd
        # triggered rollback-cant.py and brought the .prev daemon back up.
        rollback_script = Path(__file__).resolve().parent / "rollback-cant.py"
        (self.cand / "cant").write_text(
            "#!/usr/bin/env python3\n"
            "import subprocess, sys\n"
            "cmd = sys.argv[1:]\n"
            "if cmd == ['--version']: print('cant 0.1.0-new'); sys.exit(0)\n"
            "if 'restart' in cmd:\n"
            f"    subprocess.run([sys.executable, '-I', '-B', {str(rollback_script)!r}, '--rollback-dir', {str(self.rollback)!r}, '--no-start'], check=True)\n"
            "    sys.exit(0)\n"
            "if 'ping' in cmd: print('{\"supervised\": true}'); sys.exit(0)\n"
        )
        (self.cand / "cant").chmod(0o700)

        rc = inst.main([
            "--candidate-bin", str(self.cand),
            "--bin-dir", str(self.bin),
            "--rollback-dir", str(self.rollback),
        ])
        self.assertEqual(rc, 1)
        self.assertFalse((self.rollback / "pending.json").exists())

    def test_partial_swap_error_restores_prev_and_clears_marker(self):
        old_hashes = {p.name: inst.sha(p) for p in self.bin.iterdir()}
        orig_copy = inst.copy_atomic
        calls = {"n": 0}

        def flaky_copy(src: Path, dst: Path):
            if dst.parent == self.bin:
                calls["n"] += 1
                if calls["n"] == 2:
                    raise OSError("simulated ENOSPC mid-swap")
            return orig_copy(src, dst)

        inst.copy_atomic = flaky_copy
        try:
            rc = inst.main([
                "--candidate-bin", str(self.cand),
                "--bin-dir", str(self.bin),
                "--rollback-dir", str(self.rollback),
                "--no-restart",
            ])
        finally:
            inst.copy_atomic = orig_copy

        self.assertEqual(rc, 1)
        self.assertFalse((self.rollback / "pending.json").exists())
        for name, expected in old_hashes.items():
            self.assertEqual(inst.sha(self.bin / name), expected)

    def test_drain_secs_passes_drain_flag_to_cant_restart(self):
        rc = inst.main([
            "--candidate-bin", str(self.cand),
            "--bin-dir", str(self.bin),
            "--rollback-dir", str(self.rollback),
            "--drain-secs", "15",
        ])
        self.assertEqual(rc, 0)
        self.assertEqual(self.log.read_text().strip(), "restarted new restart --drain 15")


if __name__ == "__main__":
    unittest.main()
