#!/usr/bin/env python3
"""Exercise a Cargo install from outside the checkout without using the live daemon."""
import os
from pathlib import Path
import resource
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]


def cpu_limit():
    # The runner inherits this short budget; exercise actual runaway recovery
    # without waiting for the normal 120-second workspace lifetime limit.
    soft, hard = resource.getrlimit(resource.RLIMIT_CPU)
    limit = min([3] + [n for n in (soft, hard) if n != resource.RLIM_INFINITY])
    resource.setrlimit(resource.RLIMIT_CPU, (limit, limit))


def exercise(cant, stage, language):
    runner = cant.with_name(f"cant-{language}-runner")
    assert runner.is_file(), f"Cargo must install {runner.name}"
    stage.mkdir()
    data = stage / "data"
    data.mkdir(mode=0o700)
    config = stage / "config.json"
    if language == "monty":  # Leave Janet on the default.
        config.write_text('{"language":"monty"}')
    # No inherited daemon settings or runner overrides: exercise sibling discovery.
    env = dict(PATH=os.defpath, HOME=str(stage), CANT_SOCKET=str(stage / "cant.sock"),
               CANT_CONFIG=str(config), CANT_DATA_DIR=str(data))

    def call(*args, expect=0):
        result = subprocess.run([cant, *args], cwd=stage, env=env, capture_output=True,
                                text=True, timeout=30, preexec_fn=cpu_limit)
        assert result.returncode == expect, (result.stdout, result.stderr)
        return result.stdout + result.stderr if expect else result.stdout

    try:
        code = "(+ 2 3)" if language == "janet" else "2 + 3"
        moved_runner = runner.with_suffix(".disabled")
        runner.rename(moved_runner)
        try:
            if language == "janet":
                missing = call("daemon", expect=1)
                expected_err = "Cannot pin Janet runner"
            else:
                missing = call("repl", code, expect=1)
                expected_err = "runner not found"
            assert expected_err in missing, missing
        finally:
            moved_runner.rename(runner)
        assert "⇒ 5" in call("repl", code)
        (stage / "sentinel").write_text("host-callback-ok")
        if language == "janet":
            assert "host-callback-ok" in call("repl", '(get (files/read "sentinel") :text)')
            call("repl", '(workspace/pin "count" 12)')
            assert "⇒ 12" in call("repl", '(get (workspace/pins) "count")')
            assert "lost" in call("repl", "(forever nil)", expect=1)
            assert "lost" in call("repl", "--op", "history")
            assert "reset" in call("repl", "(+ 3 4)", expect=1).lower()
            call("repl", "--op", "reset")
            assert "⇒ 7" in call("repl", "(+ 3 4)")
        else:
            call("repl", 'saved = files.read("sentinel", limit=1).text')
            assert "SyntaxError" in call("repl", "if :", expect=1)
            mismatch = call("repl", "--language", "janet", "saved = None", expect=1)
            assert "janet" in mismatch.lower() and "monty" in mismatch.lower(), mismatch
            assert "host-callback-ok" in call("repl", "--language", "monty", "saved")
    finally:
        call("shutdown")


def main():
    # Keep the socket path short enough for sockaddr_un on macOS.
    with tempfile.TemporaryDirectory(prefix="cant-", dir="/tmp") as tmp:
        stage = Path(tmp).resolve()
        install = stage / "install"
        subprocess.run(
            ["cargo", "install", "--locked", "--path", str(ROOT / "crates/cli"),
             "--root", str(install), "--target-dir", str(stage / "target")],
            cwd=ROOT, check=True,
        )
        cant = install / "bin/cant"
        assert cant.is_file(), "Cargo must install cant"
        for language in ("janet", "monty"):
            exercise(cant, stage / language, language)
    print("Cargo install: Janet and Monty siblings, host callbacks, recovery and language checks OK")


if __name__ == "__main__":
    main()
