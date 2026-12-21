#!/usr/bin/env python3
"""Synthetic build-policy tests only. No Git, toolchain, or binary is run."""
from argparse import Namespace
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("package", Path(__file__).with_name("package-janet.py"))
pkg = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pkg)


class PackageTest(unittest.TestCase):
    def setUp(self):
        tmp = self.enterContext(tempfile.TemporaryDirectory())
        base = Path(tmp)
        self.root = base / "repo"
        self.args = Namespace(commit="a" * 40, out=base / "candidate", scratch=base,
                              registry=base / "registry", jobs=2)
        for part in ("cache", "index"):
            (self.args.registry / part / "index.crates.io-abc").mkdir(parents=True)
        builder = self.root / "scripts/package-janet.py"
        self.tree = self.index = ""
        for name in ("scripts/package-janet.py", "Cargo.lock", *pkg.NOTICES):
            path = self.root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            data = name.encode()
            path.write_bytes(data)
            oid = hashlib.sha1(f"blob {len(data)}\0".encode() + data, usedforsecurity=False).hexdigest()
            self.tree += f"100644 blob {oid} {len(data)}\t{name}\0"
            self.index += f"100644 {oid} 0\t{name}\0"
        self.calls = []
        self.dependencies = []
        self.enterContext(patch.multiple(pkg, ROOT=self.root, __file__=str(builder), run=self.fake,
                                        NOTICES={n: pkg.digest(self.root / n) for n in pkg.NOTICES}))
        self.enterContext(patch.object(pkg.platform, "machine", return_value="x86_64"))
        self.enterContext(patch.object(pkg.shutil, "which", return_value=str(base / "cargo")))
        (base / "rustc").touch()

    def fake(self, cwd, env, tool, *args):
        if tool == "git":
            if "rev-parse" in args:
                return self.args.commit if args[-1] == "HEAD" else "b" * 40
            return self.tree if "ls-tree" in args else self.index if "--stage" in args else ""
        if args == ("--version",):
            return f"{tool} 1.2.3"
        if tool == "rustc":
            return "rustc 1.2.3\nhost: x86_64-unknown-linux-gnu"
        if tool == "readelf":
            return ("Class: ELF64\nMachine: Advanced Micro Devices X86-64\n"
                    "[Requesting program interpreter: /lib64/ld-linux-x86-64.so.2]\n"
                    "(NEEDED) Shared library: [libc.so.6]")
        self.assertEqual(tool, "cargo")
        self.assertTrue({"--offline", "--locked"}.issubset(args))
        if args[0] == "metadata":
            self.assertIn("cant/janet", args)
            self.assertEqual(args[args.index("--filter-platform") + 1], "x86_64-unknown-linux-gnu")
            return json.dumps({"packages": self.dependencies})
        self.assertEqual(args[:8], ("rustc", "--locked", "--offline", "--release", "-p", "cant",
                                   "--features", "janet"))
        name = args[args.index("--bin") + 1]
        self.calls.append((name, env.get("CANT_BUILD_JANET_SHA256")))
        target = Path(env["CARGO_TARGET_DIR"]) / "release" / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(name)
        target.chmod(0o700)
        vm = " 0x1234 janet_init\n 0x2345 cant_janet_new\n"
        Path(args[-1].split("=")[-1]).write_text(
            vm + "Linker script and memory map\n 0x1111 main\n" +
            (vm if name == pkg.WORKER else "") + "OUTPUT(demo elf64-x86-64)\n")
        return ""

    def test_pin_only_the_final_worker_and_check_exact_contents(self):
        out = self.args.out
        expect = pkg.package(self.args)
        manifest = pkg.verify(out, expect)
        pin = hashlib.sha256(pkg.WORKER.encode()).hexdigest()
        self.assertEqual(manifest["janet_sha256"], pin)
        self.assertEqual(self.calls, [("cant-janet-runner", None), ("cant-steel-runner", None),
                                      ("cant-monty-runner", None), ("cant", pin)])
        with self.assertRaises(ValueError):
            pkg.verify(out, "0" * 64)
        (out / "extra").touch()
        with self.assertRaises(ValueError):
            pkg.verify(out, expect)
        (out / "extra").unlink()
        (out / "LICENSE").write_text("different")
        with self.assertRaises(ValueError):
            pkg.verify(out, expect)

    def test_dirty_filtered_or_linked_checkout_never_builds(self):
        lock = self.root / "Cargo.lock"
        lock.write_bytes(b"Cargo.lock\r\n")
        with self.assertRaisesRegex(ValueError, "filtered"):
            pkg.package(self.args)
        lock.unlink()
        lock.symlink_to(self.root / "LICENSE")
        with self.assertRaisesRegex(ValueError, "linked"):
            pkg.package(self.args)
        self.assertFalse(self.calls)

    def test_no_ancestor_overrides_or_postbuild_mutation(self):
        config = self.args.scratch / ".cargo/config.toml"
        config.parent.mkdir()
        config.touch()
        with self.assertRaisesRegex(ValueError, "config"):
            pkg.package(self.args)
        config.unlink()
        self.dependencies.append({"source": None, "manifest_path": str(self.root / "Cargo.lock")})
        with self.assertRaisesRegex(ValueError, "dependency outside"):
            pkg.package(self.args)
        self.dependencies.clear()

        def mutate(source, *_):
            lock = source / "Cargo.lock"
            lock.chmod(0o600)
            lock.write_text("changed")
            lock.chmod(0o400)
            return None, {}

        with patch.object(pkg, "build", mutate), self.assertRaisesRegex(ValueError, "source changed"):
            pkg.package(self.args)
        self.assertFalse(self.args.out.exists())

    def test_reject_wrong_link_products_and_runtime_paths(self):
        elf = self.fake(None, {}, "readelf")
        live = "Linker script and memory map\n 0x1234 main\nOUTPUT(demo elf64-x86-64)\n"
        for binary, extra, product in [
            (pkg.WORKER, "", live),
            ("cant", "", live + " 0x5678 janet_init\n"),
            ("cant", "", live + " libcant_janet_vm-demo.rlib(1234-janet.o)\n"),
            ("cant", "\n(RUNPATH) [/workspace/demo]", live),
            ("cant", "\n(NEEDED) [/workspace/demo/lib.so]", live),
        ]:
            with self.assertRaises(ValueError):
                pkg.check_link(binary, elf + extra, product, "x86_64")

    def test_reject_registry_links_and_candidate_hardlinks(self):
        link = self.args.registry / "cache/index.crates.io-abc/link"
        link.symlink_to(self.root / "LICENSE")
        with self.assertRaisesRegex(ValueError, "link"):
            pkg.package(self.args)
        link.unlink()
        expect = pkg.package(self.args)
        link.hardlink_to(self.args.out / "bin/cant")
        with self.assertRaisesRegex(ValueError, "link"):
            pkg.verify(self.args.out, expect)

    def test_failure_or_late_collision_cannot_replace_output(self):
        with patch.object(pkg, "NATIVE", {"x86_64": ("wrong", "loader")}):
            with self.assertRaisesRegex(ValueError, "target"):
                pkg.package(self.args)
        self.assertFalse(self.args.out.exists())
        self.args.out.mkdir()
        stage = self.args.scratch / "stage"
        stage.mkdir()
        with self.assertRaises(FileExistsError):
            pkg.publish(stage, self.args.out)
        self.assertTrue(stage.exists())


if __name__ == "__main__":
    os.umask(0o077)
    unittest.main()
