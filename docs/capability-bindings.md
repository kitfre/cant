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
and the generation's ownership and call contracts. `GuestLanguage::project`
receives the whole admitted catalog so it can resolve name collisions. Its
`BindingPlan` is shared by the execution frame, capability discovery and REPL
help for that submission. Tool info builds its own plan using the same rules,
including frame preflight. A plan contains metadata, not authority: dispatch
still checks the live route. See [live changes](../README.md#live-capability-changes).
The adapter edge retains `steelPositional` and the contract byte encoding;
omission and an explicit empty array are distinct.

Steel is the only installed provider. A provider implements `GuestLanguage`
(`crates/host/src/language.rs`), including a collision key consistent with its
projection, runner command and identity. The CLI injects it at startup, not per
request. Program format and language ID determine execution and prelude routing.
There is no runtime language switch.

## What remains Steel-specific

- `crates/lang-steel/src`: native slash/kebab spelling, reservations, dotted
  `tools.*` fallback, `x-steel-symbols`, source views, signatures, tool prose
  and literal rendering. A collision in projection falls back to dotted calls;
  conflicting external names can instead be withheld **before** projection.
- `crates/cli/steel`: descriptor validation and Steel value conversion, exact
  tool/raw calls, constructors, macros, pure helpers and VM behavior.
- Clients, skills, examples, existing capability prose and the protocol default
  still target Steel. Room functions and client-mounted source are native code,
  not operation declarations. Clients own their prelude exports and preview
  schemas; Cant's mount protocol is unchanged.

`cargo test --locked -p cant --bin cant-steel-runner bindings::` checks the
built-in inventory and representative argument encodings. `crates/cli/tests/lifecycle.rs`
exercises real runner fallback, policy, hot swaps and preflight.
