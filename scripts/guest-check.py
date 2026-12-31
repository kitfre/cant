"""Build matched debug siblings and check each real guest without using a live daemon."""

import os
from pathlib import Path
import subprocess
import sys
import tempfile


ROOT = Path(__file__).resolve().parents[1]
RUNNER = ROOT / "crates/lang-psychoscript/runner"


def main():
    env = {k: v for k, v in os.environ.items() if not k.startswith("CANT_")}
    with tempfile.TemporaryDirectory(prefix="cant-config-") as config:
        env["XDG_CONFIG_HOME"] = config

        def run(*args, cwd=ROOT):
            subprocess.run(args, cwd=cwd, env=env, check=True)

        cargo = ["--locked", "--target-dir", "target", "-p", "cant"]
        run("cargo", "build", *cargo, "--bins")
        run("bun", "install", "--frozen-lockfile", "--ignore-scripts", cwd=RUNNER)
        run("bun", "run", "build", cwd=RUNNER)
        run(sys.executable, "-I", "scripts/test-skill-examples.py", "--cant", "target/debug/cant",
            "--check-runtime")
        run("cargo", "test", *cargo, "--test", "guest_catalog", "--test", "lua_host", "--test", "eval_script", "--test", "psychoscript_host",
            "--test", "psychoscript_mcp", "--", "--include-ignored")


if __name__ == "__main__":
    main()
