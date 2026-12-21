#!/usr/bin/env python3
"""Build one private native Linux Janet candidate, never install or start it.

Use Python 3.11+ with -I -B, an approved clean checkout, a trusted toolchain
(real cargo and rustc together first on PATH, system GNU cc/binutils), and a
prefetched crates.io sparse registry. Run in an egress-disabled sandbox:
Cargo offline mode does not sandbox build scripts. Scratch and the new output's
parent must be private (0700), outside the checkout, on the same filesystem.
Keep the printed SHA256SUMS digest separately; this is not a signature.
For a compatible upgrade only, mount the approved previous package read-only
and supply its independently retained digest. Never run a previous executable.
"""
import argparse
import ctypes
import hashlib
import json
import mmap
import os
from pathlib import Path
import platform
import re
import shutil
import stat
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
WORKER = "cant-janet-runner"
BINS = (WORKER, "cant-steel-runner", "cant-monty-runner", "cant")
# Include the worker's shared process setup and mount encoder, not unrelated host code.
RUNTIME = ("crates/cli/janet", "crates/cli/steel/process_setup.rs", "crates/janet-vm",
           "crates/lang-janet", "crates/host/src/sessions/preludes.rs", "crates/protocol/src/runner.rs",
           "crates/protocol/src/runner", "third-party/janet", "Cargo.lock")
LINEAGE = {"janet_producers", "janet_runner_commit", "previous_package_sha256"}
MAX_PRODUCERS = 64
NOTICES = {
    "LICENSE": "36732b0c8880aea011a8820b5307529b222b385bafce46d5217725148e87a7f6",
    "third-party/janet/LICENSE": "16e31703a3ab5c4d3e35aa8bd607551911a9d981fbf0b5fbd832fe6eed4b70ca",
}
NATIVE = {
    "x86_64": ("Advanced Micro Devices X86-64", "/lib64/ld-linux-x86-64.so.2"),
    "aarch64": ("AArch64", "/lib/ld-linux-aarch64.so.1"),
}


def require(ok, message):
    if not ok:
        raise ValueError(message)


def real_dir(path, *, private=False):
    require(path.is_absolute() and path.resolve(strict=True) == path and path.is_dir(),
            "expected an absolute directory without links")
    if private:
        info = path.stat()
        require(info.st_uid == os.geteuid() and stat.S_IMODE(info.st_mode) == 0o700,
                "expected a private directory owned by the builder")


def regular(path, *, cargo_output=False):
    info = path.lstat()
    # Cargo normally hardlinks release/<bin> to its hashed file under deps/.
    require(stat.S_ISREG(info.st_mode) and (cargo_output or info.st_nlink == 1),
            "unexpected link or special file")
    return info


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def run(cwd, env, *args):
    # Do not forward build output containing private paths into package receipts.
    result = subprocess.run(args, cwd=cwd, env=env, capture_output=True)
    require(result.returncode == 0, f"{Path(args[0]).name} {args[1]} failed")
    return result.stdout.decode()


def git(env, *args):
    return run(ROOT, env, "git", "--no-replace-objects", "--no-optional-locks",
               "-c", "core.fsmonitor=false", *args)


def export(commit, dest, env):
    # Compare the raw checkout and index to HEAD without invoking filters,
    # archive substitutions, hooks, or trusting Git's clean/stat cache.
    require(re.fullmatch("[0-9a-f]{40}", commit) and git(env, "rev-parse", "HEAD").strip() == commit,
            "expected the full local HEAD commit")
    tree = git(env, "rev-parse", commit + "^{tree}").strip()
    entries = git(env, "ls-tree", "-rlz", tree).split("\0")[:-1]
    index = git(env, "ls-files", "--stage", "-z").split("\0")[:-1]
    require(not git(env, "ls-files", "--others", "--exclude-standard", "-z") and len(index) == len(entries),
            "untracked files or index mismatch")
    dest.mkdir()
    for entry, staged in zip(entries, index):
        header, name = entry.split("\t", 1)
        mode, kind, oid, size = header.split()
        require(mode in ("100644", "100755") and kind == "blob" and
                staged == f"{mode} {oid} 0\t{name}" and not name.startswith("/") and
                not {"", ".", "..", ".git"}.intersection(name.split("/")), "unsupported or staged entry")
        src, dst = ROOT / name, dest / name
        require(src.resolve(strict=True) == src, "linked checkout path")
        executable = mode == "100755"
        require(bool(regular(src).st_mode & stat.S_IXUSR) == executable, "changed executable bit")
        data = src.read_bytes()
        blob = hashlib.sha1(f"blob {len(data)}\0".encode() + data, usedforsecurity=False)
        require(len(data) == int(size) and blob.hexdigest() == oid, "modified or filtered checkout bytes")
        dst.parent.mkdir(parents=True, exist_ok=True)
        with dst.open("xb") as f:
            f.write(data)
        dst.chmod(0o500 if executable else 0o400)
    require((dest / "scripts/package-janet.py").read_bytes() == Path(__file__).read_bytes(),
            "builder does not match the selected revision")
    require(all(digest(dest / n) == h for n, h in NOTICES.items()), "unreviewed notices")
    for directory in dest.rglob("*/"):
        directory.chmod(0o500)
    dest.chmod(0o500)
    return tree


def inventory(root):
    # Include empty directories and mode changes. Never follow links.
    real_dir(root)
    result = {}
    for path in root.rglob("*"):
        mode = path.lstat().st_mode
        value = None
        if not stat.S_ISDIR(mode):
            regular(path)
            value = digest(path)
        result[str(path.relative_to(root))] = (mode, value)
    return result


def environment(work, registry):
    tools = Path(shutil.which("cargo") or "").parent
    require(tools.is_absolute() and (tools / "rustc").is_file(), "put the native Rust bin first on PATH")
    require(not (tools / "rustup").exists() or not (tools / "cargo").samefile(tools / "rustup"),
            "use the real Rust toolchain, not the rustup proxy")
    env = dict(PATH=f"{tools}:/usr/bin:/bin", LC_ALL="C", CARGO_NET_OFFLINE="true",
               GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL="/dev/null", GIT_NO_LAZY_FETCH="1",
               GIT_ALLOW_PROTOCOL="", GIT_TERMINAL_PROMPT="0", CARGO_TARGET_DIR=str(work / "target"))
    env["CARGO_ENCODED_RUSTFLAGS"] = f"--remap-path-prefix={work}=/build"
    env["CFLAGS"] = env["CXXFLAGS"] = f"-ffile-prefix-map={work}=/build"
    for name in ("HOME", "TMPDIR", "CARGO_HOME", "XDG_CONFIG_HOME", "XDG_CACHE_HOME",
                 "XDG_DATA_HOME", "XDG_RUNTIME_DIR", "XDG_STATE_HOME"):
        (work / name).mkdir()
        env[name] = str(work / name)
    for part in ("cache", "index"):
        src = registry / part
        real_dir(src)
        for item in src.iterdir():
            require(re.fullmatch(r"index\.crates\.io-[a-f0-9]+", item.name), "expected only crates.io")
            real_dir(item)
            for path in item.rglob("*"):
                if not stat.S_ISDIR(path.lstat().st_mode):
                    regular(path)
            shutil.copytree(item, work / "CARGO_HOME/registry" / part / item.name)
    return env


def check_paths(source, env, target):
    # Cargo discovers config by walking up from its invocation directory.
    for parent in (source, *source.parents):
        for name in ("config", "config.toml"):
            require(not os.path.lexists(parent / ".cargo" / name), "ambient Cargo config")
    meta = json.loads(run(source, env, "cargo", "metadata", "--locked", "--offline",
                          "--features", "cant/janet", "--filter-platform", target, "--format-version=1"))
    registry_src = Path(env["CARGO_HOME"]) / "registry/src"
    for package in meta["packages"]:
        root = source if package["source"] is None else registry_src
        require(Path(package["manifest_path"]).resolve(strict=True).is_relative_to(root),
                "dependency outside the export or private registry")


def check_elf(elf, arch):
    machine, loader = NATIVE[arch]
    require(re.search(r"Class:\s+ELF64\b", elf) and re.search(r"Machine:\s+" + machine + r"\s*$", elf, re.M)
            and f"[Requesting program interpreter: {loader}]" in elf, "unexpected executable target")
    require(not re.search(r"\((?:RPATH|RUNPATH)\)", elf), "unexpected runtime path")
    needed = re.findall(r"\(NEEDED\).*?\[(.*?)\]", elf)
    require(needed and all("/" not in lib and "janet" not in lib.lower() for lib in needed),
            "unexpected dynamic dependency")


def check_link(name, elf, link_map, arch):
    check_elf(elf, arch)
    # GNU ld lists discarded inputs before this marker. Only live definitions
    # count, and a missing or unfamiliar map never passes the negative check.
    live = link_map.partition("Linker script and memory map\n")[2]
    symbols = set(re.findall(r"^[ \t]+0x[0-9a-f]+[ \t]+(\w+)[ \t]*$", live, re.M))
    require("main" in symbols and "\nOUTPUT(" in live, "incomplete GNU ld map")
    native = re.search(r"lib(?:cant_janet_vm|cant_janet_bridge|janet)[^/\s(]*\([^)]*\.o\)", live)
    if name == WORKER:
        require({"cant_janet_new", "janet_init"} <= symbols, "missing static Janet VM")
    else:
        require(not native and not any(s.startswith(("janet_", "cant_janet_")) for s in symbols),
                "unexpected Janet VM linkage")


def build(source, env, jobs, arch, prior, producers):
    # Build each final executable exactly once. No install, post-link strip or
    # byte rewriting. Map the actual stripped release link, not a debug proxy.
    release = Path(env["CARGO_TARGET_DIR"]) / "release"
    hashes = {WORKER: prior["janet_sha256"]} if prior else {}
    for name in BINS:
        if name in hashes:
            continue
        link_map = source.parent / f"{name}.map"
        build_env = env.copy()
        if name == "cant":
            build_env["CANT_BUILD_JANET_SHA256"] = hashes[WORKER]
            if producers:
                build_env["CANT_BUILD_JANET_PRODUCERS"] = ",".join(producers)
        run(source, build_env, "cargo", "rustc", "--locked", "--offline", "--release", "-p", "cant",
            "--features", "janet", "--bin", name, "--jobs", str(jobs), "--", "-Clinker=/usr/bin/cc",
            "-Clink-arg=-fuse-ld=bfd", f"-Clink-arg=-Wl,-Map={link_map}")
        real_dir(release)
        binary = release / name
        info = regular(binary, cargo_output=True)
        require(0 < info.st_size <= 512 * 1024**2 and info.st_mode & 0o6022 == 0
                and os.access(binary, os.X_OK), "unsafe release executable")
        regular(link_map)
        check_link(name, run(source, env, "readelf", "-Whld", binary), link_map.read_text(), arch)
        with binary.open("rb") as f, mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) as image:
            require(image.find(os.fsencode(source.parent)) < 0, "private build path in executable")
        hashes[name] = digest(binary)
    return release, hashes


def sums(hashes):
    return "".join(f"{h}  {p}\n" for p, h in sorted(hashes.items())).encode()


def hex_id(value, size=64):
    return isinstance(value, str) and re.fullmatch(f"[0-9a-f]{{{size}}}", value)


def check_manifest(manifest):
    # The first release has no lineage fields. Never infer a missing part of a chain.
    base = {"commit", "tree", "cargo_lock_sha256", "target", "toolchain", "profile", "features",
            "janet_sha256", "binaries"}
    tools = manifest.get("toolchain")
    require(manifest.keys() in (base, base | LINEAGE) and hex_id(manifest["commit"], 40)
            and hex_id(manifest["tree"], 40) and hex_id(manifest["cargo_lock_sha256"])
            and isinstance(tools, dict) and tools.keys() == {"cargo", "rustc", "cc", "ld.bfd"}
            and all(isinstance(v, str) and v.strip() for v in tools.values()), "unexpected build receipt")
    if "janet_producers" not in manifest:
        return
    producers = manifest["janet_producers"]
    origin, previous = manifest["janet_runner_commit"], manifest["previous_package_sha256"]
    require(isinstance(producers, list) and len(producers) <= MAX_PRODUCERS
            and all(hex_id(p) for p in producers) and len(set(producers)) == len(producers)
            and manifest["binaries"]["cant"] not in producers, "invalid Janet producers")
    require(hex_id(origin, 40) and (origin != manifest["commit"]) == bool(producers)
            and (hex_id(previous) if producers else previous is None), "invalid Janet runner origin")


def upgrade(args, env, target, lock):
    path = args.upgrade_from
    real_dir(path, private=True)
    require(os.statvfs(path).f_flag & os.ST_RDONLY, "mount previous package read-only")
    prior = verify(path, args.expect_previous)
    commit = prior["commit"]
    origin = prior.get("janet_runner_commit", commit)
    require(prior["target"] == target and prior["cargo_lock_sha256"] == lock,
            "incompatible previous platform or dependencies")
    require(len(prior.get("janet_producers", [])) < MAX_PRODUCERS, "Janet producer limit reached")
    runtime = git(env, "ls-tree", "-z", args.commit, "--", *RUNTIME)
    require(runtime.count("\0") == len(RUNTIME), "missing runtime sources")
    pairs = [(commit, args.commit)]
    if origin != commit:
        pairs.append((origin, commit))
    for old, new in pairs:
        require(old != new and git(env, "cat-file", "-t", old).strip() == "commit",
                "expected a previous Git commit")
        require(git(env, "merge-base", old, new).strip() == old, "not an ancestor release")
        require(git(env, "ls-tree", "-z", old, "--", *RUNTIME) == runtime, "Janet runtime changed")
    require(git(env, "rev-parse", commit + "^{tree}").strip() == prior["tree"], "wrong previous tree")
    require(0 < regular(path / "bin" / WORKER).st_size <= 512 * 1024**2, "invalid previous worker size")
    return prior


def manifest_bytes(manifest):
    return (json.dumps(manifest, sort_keys=True, separators=(",", ":")) + "\n").encode()


def verify(candidate: Path, expect: str) -> dict:
    """Check a private candidate against an independently retained digest, without executing it."""
    real_dir(candidate, private=True)
    files = inventory(candidate)
    dirs = {"bin", "third-party", "third-party/janet"}
    names = {f"bin/{n}" for n in BINS} | NOTICES.keys() | {"manifest.json", "SHA256SUMS"}
    require(files.keys() == names | dirs, "unexpected package contents")
    for name, (mode, _) in files.items():
        expected = stat.S_IFDIR | 0o700 if name in dirs else stat.S_IFREG | (
            0o700 if name.startswith("bin/") else 0o600)
        require(mode == expected, "incorrect package permissions")
    hashes = {name: files[name][1] for name in names}
    require(hashes.pop("SHA256SUMS") == expect and
            (candidate / "SHA256SUMS").read_bytes() == sums(hashes), "package digest mismatch")
    require(NOTICES.items() <= hashes.items(), "invalid notices")
    raw = (candidate / "manifest.json").read_bytes()
    manifest = json.loads(raw)
    require(raw == manifest_bytes(manifest), "noncanonical build receipt")
    require(isinstance(manifest, dict) and manifest.get("profile") == "release" and
            manifest.get("features") == ["janet"] and
            manifest.get("binaries") == {n: hashes[f"bin/{n}"] for n in BINS} and
            manifest.get("janet_sha256") == hashes[f"bin/{WORKER}"], "inconsistent package manifest")
    check_manifest(manifest)
    return manifest


def assemble(stage, source, release, manifest):
    stage.mkdir()
    (stage / "bin").mkdir()
    real_dir(release)
    for name in BINS:
        regular(release / name, cargo_output=True)
        dst = stage / "bin" / name
        shutil.copyfile(release / name, dst)
        dst.chmod(0o700)
    for name in NOTICES:
        (stage / name).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source / name, stage / name)
    info = stage / "manifest.json"
    info.write_bytes(manifest_bytes(manifest))
    hashes = {f"bin/{n}": h for n, h in manifest["binaries"].items()}
    checksums = stage / "SHA256SUMS"
    checksums.write_bytes(sums({**hashes, **NOTICES, info.name: digest(info)}))
    expected = digest(checksums)
    verify(stage, expected)
    return expected


def publish(stage, out):
    # os.rename would silently replace an empty directory created during build.
    rename = ctypes.CDLL(None, use_errno=True).renameat2
    if rename(-100, os.fsencode(stage), -100, os.fsencode(out), 1):  # AT_FDCWD, RENAME_NOREPLACE
        raise OSError(ctypes.get_errno(), "could not publish new package directory")


def package(args):
    arch = platform.machine()
    require(sys.platform == "linux" and arch in NATIVE and args.jobs > 0, "unsupported host or jobs")
    require((args.upgrade_from is None) == (args.expect_previous is None),
            "--upgrade-from and --expect-previous must be used together")
    if args.upgrade_from is not None:
        require(hex_id(args.expect_previous) and not args.scratch.is_relative_to(args.upgrade_from)
                and not args.out.is_relative_to(args.upgrade_from), "invalid previous receipt or paths")
    real_dir(args.scratch, private=True)
    real_dir(args.out.parent, private=True)
    real_dir(args.registry)
    require(not os.path.lexists(args.out) and args.scratch.stat().st_dev == args.out.parent.stat().st_dev,
            "expected a new output on the scratch filesystem")
    require(not any(p.is_relative_to(root) for p in (args.out, args.scratch)
                    for root in (ROOT, args.registry)) and not args.registry.is_relative_to(ROOT)
            and re.fullmatch(r"[/A-Za-z0-9_.-]+", str(args.scratch)), "unsafe destination")
    with tempfile.TemporaryDirectory(dir=args.scratch) as tmp:
        work = Path(tmp)
        env = environment(work, args.registry)
        source = work / "source"
        tree = export(args.commit, source, env)
        before = inventory(source)
        target = f"{arch}-unknown-linux-gnu"
        lock = digest(source / "Cargo.lock")
        prior = upgrade(args, env, target, lock) if args.upgrade_from else None
        producers = [prior["binaries"]["cant"], *prior.get("janet_producers", [])] if prior else []
        check_paths(source, env, target)
        compiler = run(source, env, "rustc", "-vV").splitlines()
        require(f"host: {target}" in compiler, "expected native GNU/Linux rustc")
        versions = {tool: run(source, env, tool, "--version").splitlines()[0]
                    for tool in ("cargo", "cc", "ld.bfd")}
        release, hashes = build(source, env, args.jobs, arch, prior, producers)
        if prior:
            # Copy only the pinned worker, after all builds, never into Cargo's inputs.
            worker = release / WORKER
            with (args.upgrade_from / "bin" / WORKER).open("rb") as src, worker.open("xb") as dst:
                shutil.copyfileobj(src, dst)
            require(digest(worker) == hashes[WORKER], "previous worker changed")
            check_elf(run(source, env, "readelf", "-Whld", worker), arch)
        require(inventory(source) == before and stat.S_IMODE(source.stat().st_mode) == 0o500,
                "source changed during build")
        origin = prior.get("janet_runner_commit", prior["commit"]) if prior else args.commit
        manifest = dict(commit=args.commit, tree=tree, cargo_lock_sha256=lock,
                        janet_producers=producers, janet_runner_commit=origin,
                        previous_package_sha256=args.expect_previous,
                        target=target, toolchain=dict(versions, rustc=compiler[0]), profile="release",
                        features=["janet"], janet_sha256=hashes[WORKER], binaries=hashes)
        stage = work / "package"
        expected = assemble(stage, source, release, manifest)
        publish(stage, args.out)
        return expected


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--commit", required=True)
    for option in ("out", "scratch", "registry"):
        parser.add_argument("--" + option, type=Path, required=True)
    parser.add_argument("--jobs", type=int, default=4)
    parser.add_argument("--upgrade-from", type=Path)
    parser.add_argument("--expect-previous", metavar="SHA256SUMS_DIGEST")
    args = parser.parse_args()
    os.umask(0o077)
    try:
        print(package(args))
    except (ValueError, OSError) as error:
        parser.error(error.strerror if isinstance(error, OSError) else str(error))


if __name__ == "__main__":
    main()
