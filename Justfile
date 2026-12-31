set positional-arguments

fmt:
    cargo fmt --all

fmt-check:
    cargo fmt --all -- --check

lint:
    cargo clippy --workspace --all-targets --locked -- -D warnings

# Unset inherited CANT_* env vars so tests never collide with a live daemon's
# cant.db.lock or worker routing when run inside a managed Cant session.
test *args:
    #!/usr/bin/env sh
    set -eu
    for v in $(awk 'BEGIN { for (k in ENVIRON) if (k ~ /^CANT_/) print k }'); do
        unset "$v"
    done
    unset NOTIFY_SOCKET WATCHDOG_USEC WATCHDOG_PID
    exec cargo test --workspace --locked "$@"

skills-check:
    python3 scripts/skills.py --check

blood-client-check:
    python3 scripts/gen-blood-client.py --check

ci: fmt-check lint test skills-check blood-client-check

# Requires Bun. Build all runners and exercise the registered guests on private daemons.
guest-check:
    python3 -I scripts/guest-check.py

# Native Lua worker and its host integration, without optional JS tooling.
test-lua:
    just test --test lua_host --test guest_catalog --test eval_script
    just test --bin cant-lua-runner

# Optional JavaScript guest. Keep Bun out of the normal Cargo build.
build-psychoscript:
    cargo build --locked --target-dir target -p cant --bin cant
    cd crates/lang-psychoscript/runner && bun install --frozen-lockfile --ignore-scripts && bun run build

test-psychoscript: build-psychoscript
    cd crates/lang-psychoscript/runner && bun run typecheck && bun test
    just test --target-dir target --test psychoscript_host --test psychoscript_mcp -- --ignored
