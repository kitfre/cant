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
    exec cargo test --workspace --locked "$@"

skills-check:
    python3 scripts/skills.py --check

ci: fmt-check lint test skills-check
