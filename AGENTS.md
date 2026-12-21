# Public repository

Treat everything committed here as public, including tests, fixtures, snapshots, examples, documentation, and commit messages. Use invented data rather than copying a real session or merely changing its most obvious identifiers.

Use temporary directories for filesystem tests, fictional paths such as `/workspace/demo` for display fixtures, and `example.com` for sample addresses. Keep personal details, machine-specific paths, private hostnames, credentials, and raw logs or transcripts out of the repository. Before committing, check the staged diff and new files (including generated output and images) for accidental disclosures.

# Running tests

When running `cargo test` from inside a managed Cant session, inherited `CANT_*` environment variables (such as `CANT_DATA_DIR`, `CANT_SOCKET`, or worker routing variables) can collide with a live daemon's `cant.db.lock` or routing checks.

Prefer the root `Justfile` recipes, which unset inherited `CANT_*` variables automatically:

- `just test` (forwards extra arguments to `cargo test --workspace --locked`)
- `just ci` (`fmt-check`, `lint`, `test`, and `skills-check`)

If invoking `cargo test` directly inside a Cant session, unset inherited `CANT_*` variables first (for example, `env -u ...` or a shell loop unsetting `CANT_*`).
