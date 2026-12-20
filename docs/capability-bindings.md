# Capability bindings

`CapabilityMeta` in `crates/host/src/capability.rs` is the operation declaration.
Register a capability with a stable `api_path`, exact `tool_name`, description,
parameter/result schemas and `arguments`. Don't write a second guest signature.

- `Arguments::Inferred` gives a representable object its keyword fields.
- `Arguments::positional(&["prompt", "items"])` also permits those fields in that
  order. They still accept keywords. Only the schema determines requiredness.
- `Arguments::fields(&["task"], &[("timeoutSec", "timeoutSeconds")])` gives a wire
  field a preferred logical name. Steel accepts `#:timeout-seconds` and the
  default `#:timeout-sec`; both encode `timeoutSec`.
- `Arguments::Spread` sends a list, not an object.

`CapabilityMeta::call_shape()` in `capability/arguments.rs` derives an ordered
view, not another schema or a validator. Alternatives share only common required
fields; `allOf` combines requirements. Inference uses the first array-valued
combinator in `anyOf`, `oneOf`, `allOf` order without merging sibling constraints.
Named properties work when `additionalProperties` is omitted; an explicitly
open map falls back to a single value. Discovery keeps the original schemas.

## Projection and dispatch

`repl/catalog.rs` admits operations under namespace policy, exact tool precedence
and the generation's ownership and call contracts. `GuestLanguage::project_live`
receives the whole admitted catalog so it can resolve name collisions. Its
`BindingPlan` is shared by the execution frame, capability discovery and REPL
help for that submission. Tool info builds its own plan using the same rules,
including frame preflight. A plan contains metadata, not authority: dispatch
still checks the live route. See [live changes](../README.md#live-capability-changes).
The adapter edge retains `steelPositional` and the contract byte encoding;
omission and an explicit empty array are distinct.

Steel and Monty project the same `api_path` (`["files", "read"]`). For example,
`(files/read "README.md" #:limit 1)` and `files.read("README.md", limit=1)` both send
`{"path":"README.md","limit":1}`. On the wire, `totalLines` keeps its spelling.
A display name is not a wire path, and an operation need not have the same
name as its exact tool.
Steel's slash/kebab spelling, dotted `tools.*` fallback, `x-steel-symbols`
and macros are guest-specific.

## Monty SDK

`from cant import files, FileRead` gives the namespace and its read result type.
Namespaces are also prebound. Use the live `binding` and `signature` from
`capabilities.search("read").items` or `op=describe` to write code. Names,
argument types and record attributes can differ from the raw schemas:

- `system.run(["git", "status"])` and `jobs.start(["cargo", "check"])` take
  nonempty string lists, not shell text. The wire paths are `system.exec` and
  `background.start`. Policy settings still use the wire paths.
- `MontyBinding::encode` maps arguments to wire keys. Omit an optional argument
  to request the default; pass `None` only for a nullable value. An opaque
  object may take a single dictionary rather than a series of keywords.
- For `page = files.read("README.md", limit=1)`, use `page.total_lines`.
  `cant.to_wire(page)` recovers the JSON structure, preserving absent fields
  and explicit nulls. Freezing record fields doesn't freeze nested containers.
  Open JSON data keeps its original keys; it doesn't become a record by shape.
- Bad call shapes or values can raise `TypeError` or `ValueError` before
  dispatch. Unavailable routes can raise `PermissionError`, file failures
  `OSError`, and execution or invalid result failures `RuntimeError`. An error
  after dispatch does not undo an effect. Check state before trying again.

For editors, `cant sdk stubs > cant.pyi` writes declarations for all built-ins
without connecting to a daemon. This is not an importable implementation,
a list of current permissions or a catalog of client extensions. To check the
stubs from a release build with an installed mypy (tested with 1.18.2), run
`MYPY="$(command -v mypy)" sh scripts/test-sdk-types.sh "$PWD/target/release/cant"`
from the repo root. The [example gate](skill-projection.md) separately checks
the actual guest runners.

## Adding a language

A provider is compiled in, not loaded from a user script. Keep the interpreter
out of the host process. Follow `crates/lang-steel` and `crates/lang-monty` for
projection and `crates/cli/{steel,monty}` for the separate runner binaries.

1. Implement `GuestLanguage` from `crates/host/src/language.rs`: stable ID,
   display name, program format, runner command, collision key, projection and
   guest-specific help/metadata. For example, Monty's ID is `monty` but its
   program format is `python`. Keep these distinct in source and preview routing.
2. Project the **whole** visible catalog into a `BindingPlan`. Paths competing
   for the same native spelling must have equal `binding_key`s. Derive names,
   signatures and argument encoders from `CallShape` and the same collision set.
   Reuse them for serialized `descriptors`, `discovery`, `tool_description`
   and `post_describe`. Reserve runtime helpers. Provide an unambiguous fallback
   for shapes the guest cannot express natively; don't drop unknown fields or
   synthesize a call to an operation withheld by policy.
3. Implement the runner protocol in `crates/protocol/src/runner.rs`. Check the
   guest identity and descriptors, encode native calls against the current plan,
   and dispatch their original paths. Bound requests, conversions, evaluation,
   history, inspection and output. Keep literal inputs submission-local. Never
   replay effects to reconstruct state. Validate mounts and run explicit room
   computations separately from the live workspace, without host calls.
4. Wire the ID into config and startup, package the sibling runner, and expose
   just the selected provider in the daemon's ping. Clients must pin that ID,
   reject mismatches and present its syntax. Review saved function and mount
   routing, preview format, [skill projections](skill-projection.md), native
   packages and adapter help. A new guest cannot inherit another guest's source.

Exercise the real catalog and runner: compare help to encoded arguments, check
reserved names, opaque schemas and collisions, and test disabled paths, stale
aliases, oversized frames, failed mounts and cross-language restarts. For a
Steel-specific example, run the built-in and argument encoding tests with
`cargo test --locked -p cant --bin cant-steel-runner bindings::`. See
`crates/cli/tests/lifecycle.rs` for end-to-end policy and runner tests.
