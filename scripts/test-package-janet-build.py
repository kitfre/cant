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
                              registry=base / "registry", jobs=2, upgrade_from=None, expect_previous=None)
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
        self.changed_runtime = self.unrelated = None
        self.dependencies = []
        self.enterContext(patch.multiple(pkg, ROOT=self.root, __file__=str(builder), run=self.fake,
                                        NOTICES={n: pkg.digest(self.root / n) for n in pkg.NOTICES}))
        self.enterContext(patch.object(pkg.platform, "machine", return_value="x86_64"))
        self.enterContext(patch.object(pkg.shutil, "which", return_value=str(base / "cargo")))
        (base / "rustc").touch()

    def fake(self, cwd, env, tool, *args):
        if tool == "git":
            if "rev-parse" in args:
                if args[-1] == "HEAD":
                    return self.args.commit
                return hashlib.sha1(args[-1].encode(), usedforsecurity=False).hexdigest()
            if "cat-file" in args:
                return "commit"
            if "merge-base" in args:
                return "f" * 40 if args[-2] == self.unrelated else args[-2]
            if "ls-tree" in args and "--" in args:
                self.assertEqual(args[-len(pkg.RUNTIME):], pkg.RUNTIME)
                old = args[args.index("--") - 1] == self.changed_runtime
                return "".join(f"{old} {path}\0" for path in pkg.RUNTIME)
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
        stamp = env.get("CANT_BUILD_JANET_PRODUCERS")
        self.calls.append((name, env.get("CANT_BUILD_JANET_SHA256"), stamp))
        target = Path(env["CARGO_TARGET_DIR"]) / "release" / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(name + (self.args.commit if name == "cant" else ""))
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
        self.assertEqual(manifest["janet_producers"], [])
        self.assertEqual(manifest["janet_runner_commit"], self.args.commit)
        self.assertIsNone(manifest["previous_package_sha256"])
        self.assertEqual(self.calls, [("cant-janet-runner", None, None), ("cant-steel-runner", None, None),
                                      ("cant-monty-runner", None, None), ("cant", pin, None)])
        with self.assertRaises(ValueError):
            pkg.verify(out, "0" * 64)
        (out / "extra").touch()
        with self.assertRaises(ValueError):
            pkg.verify(out, expect)
        (out / "extra").unlink()
        (out / "LICENSE").write_text("different")
        with self.assertRaises(ValueError):
            pkg.verify(out, expect)

    def previous(self):
        out = self.args.out
        prior = pkg.verify(out, pkg.package(self.args))
        self.calls.clear()
        self.args.upgrade_from = out
        self.args.out = out.with_name("next")
        self.args.commit = "c" * 40
        for key in pkg.LINEAGE:
            del prior[key]  # original first-party release
        self.receipt(prior)
        self.mount = self.enterContext(patch.object(pkg.os, "statvfs"))
        self.mount.return_value = Namespace(f_flag=os.ST_RDONLY)
        return prior

    def receipt(self, prior):
        root = self.args.upgrade_from
        (root / "manifest.json").write_bytes(pkg.manifest_bytes(prior))
        sums = root / "SHA256SUMS"
        sums.write_bytes(pkg.sums({str(p.relative_to(root)): pkg.digest(p) for p in root.rglob("*")
                                   if p.is_file() and p != sums}))
        self.args.expect_previous = pkg.digest(sums)

    def test_upgrade_reuses_verified_worker_and_stamps_only_final_host_newest_first(self):
        prior = self.previous()
        origin = prior["commit"]
        producers = []
        for commit in ("c" * 40, "e" * 40):
            self.args.commit = commit
            self.args.out = self.args.scratch / commit
            self.calls.clear()
            producers.insert(0, prior["binaries"]["cant"])
            out = self.args.out
            expect = pkg.package(self.args)
            current = pkg.verify(out, expect)
            self.assertEqual(current["janet_producers"], producers)
            self.assertEqual(current["janet_runner_commit"], origin)
            self.assertEqual(current["previous_package_sha256"], self.args.expect_previous)
            self.assertEqual(current["janet_sha256"], prior["janet_sha256"])
            self.assertEqual(self.calls, [("cant-steel-runner", None, None), ("cant-monty-runner", None, None),
                                          ("cant", prior["janet_sha256"], ",".join(producers))])
            pkg.verify(self.args.upgrade_from, self.args.expect_previous)
            self.args.upgrade_from, self.args.expect_previous = out, expect
            prior = current

    def test_upgrade_requires_trusted_readonly_matching_history_before_build(self):
        prior = self.previous()
        with patch.object(self.args, "expect_previous", None), self.assertRaisesRegex(ValueError, "together"):
            pkg.package(self.args)
        with patch.object(self.mount.return_value, "f_flag", 0), self.assertRaisesRegex(ValueError, "read-only"):
            pkg.package(self.args)
        with patch.object(self.args, "expect_previous", "f" * 64), self.assertRaisesRegex(ValueError, "digest"):
            pkg.package(self.args)
        self.changed_runtime = prior["commit"]
        with self.assertRaisesRegex(ValueError, "runtime changed"):
            pkg.package(self.args)
        self.unrelated, self.changed_runtime = prior["commit"], None
        with self.assertRaisesRegex(ValueError, "ancestor"):
            pkg.package(self.args)
        self.unrelated = None
        for overrides in ({"target": "aarch64-unknown-linux-gnu"}, {"tree": "f" * 40},
                          {"cargo_lock_sha256": "0" * 64}, {"commit": self.args.commit}):
            self.receipt(dict(prior, **overrides))
            with self.assertRaises(ValueError):
                pkg.package(self.args)
        self.assertFalse(self.calls)

    def test_reject_invalid_or_overflowing_lineage_and_wrong_worker_origin(self):
        prior = self.previous()
        prior.update(janet_runner_commit="b" * 40, previous_package_sha256="1" * 64)
        for producers in [["A" * 64], ["0" * 64] * 2, [prior["binaries"]["cant"]],
                          [f"{i:064x}" for i in range(64)]]:
            self.receipt(dict(prior, janet_producers=producers))
            with self.assertRaisesRegex(ValueError, "producer"):
                pkg.package(self.args)
        self.unrelated = prior["janet_runner_commit"]
        self.receipt(dict(prior, janet_producers=["2" * 64]))
        with self.assertRaisesRegex(ValueError, "ancestor"):
            pkg.package(self.args)
        self.assertFalse(self.calls)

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
