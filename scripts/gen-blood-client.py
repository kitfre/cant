#!/usr/bin/env python3
"""Generate the Blood wire types from Cant's checked-in Protocol v2 schema."""

import argparse
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = ROOT / "docs/protocol/v2.schema.json"
OUTPUT = ROOT / "clients/blood/protocol_gen.blood"
KEYWORDS = set("""
    as assert break catch const continue defer else ensures enum errdefer fail fails
    false fn for from if impl in is layer let linear loop match mod move mut namespace
    needs priv pub ref requires return service shareable struct test trait true type use
    where while with
""".split())
INTS = {"uint": "u64", "uint64": "u64", "uint32": "u32", "uint8": "u8",
        "int64": "i64", "int32": "i32"}


# The schema describes accepted input. These optional fields have no serde
# skip_serializing_if, so Rust emits null rather than omitting the key.
EMIT_NULL = {
    "BackendPin": {"guest"},
    "BackendSettings": {"channel_id", "channel_override", "route"},
    "BounceAgent": {"handle"},
    "DaemonRequest.backend_settings": {"channel_id"},
    "DaemonRequest.set_backend": {"channel_id"},
    "DaemonRequest.room_env_compare_and_set": {"expected_rev"},
    "DocumentMeta": {"author", "restored_from"},
    "DocumentRequest.get": {"revision"},
    "DocumentRequest.create": {"author"},
    "DocumentRequest.update": {"author"},
    "DrainSession": {"channel_id", "handle", "turn_seq"},
    "LeaseGrant": {"expiresAtMs"},
    "LeaseOwner.session": {"handle", "channel_id"},
    "PoolReply.diff": {"baseRev", "headRev"},
    "PoolRequest.list": {"repo"},
    "PoolRequest.acquire": {"task", "baseRef", "client", "runId", "ttlMs"},
    "PoolRequest.land": {"leaseId", "sessionId"},
    "PoolRequest.discard": {"leaseId", "sessionId"},
    "RepoSummary": {"baseRef", "sccache", "runCmd"},
    "SkillRequest.set_enabled": {"enabled"},
    "SlotSummary": {"baseRev", "headRev", "ahead", "observedAtMs"},
    "WorkspaceOptions": {"task", "baseRef"},
}


def snake(name):
    return re.sub(r"(?<=[a-z0-9])([A-Z])", r"_\1", name).lower()


def variant(name):
    return "".join(word.capitalize() for word in snake(name).split("_"))


def attrs(*args):
    return f"@std.Json({', '.join(args)}) " if args else ""


def blood_type(p):
    if p is True or not p.keys() - {"default", "description"}:
        return "std.json.Value"
    if "$ref" in p:
        return p["$ref"].removeprefix("#/$defs/")
    if "anyOf" in p:
        inner, null = p["anyOf"]
        assert null == {"type": "null"}
        return f"Option<{blood_type(inner)}>"
    kind = p["type"]
    if isinstance(kind, list):
        inner, null = kind
        assert null == "null"
        return f"Option<{blood_type(dict(p, type=inner))}>"
    if kind == "array":
        if "prefixItems" in p:
            assert [blood_type(item) for item in p["prefixItems"]] == ["u64", "u64"]
            return "DisplayRange"
        return f"Vec<{blood_type(p['items'])}>"
    if kind == "object":
        return f"Map<str, {blood_type(p['additionalProperties'])}>"
    if kind == "integer":
        return INTS[p["format"]]
    return {"string": "str", "boolean": "bool"}[kind]


def ident(wire):
    name = snake(wire)
    return "r#" + name if name in KEYWORDS else name


def omit_false(prop, required):
    # serde(default, skip_serializing_if = "std::ops::Not::not") has no schema default.
    return not required and prop is not True and prop.get("type") == "boolean" and "default" not in prop


def field(owner, wire, prop, required, public=False):
    name = ident(wire)
    ty = blood_type(prop)
    p = {} if prop is True else prop
    options = []
    default = None
    if p.get("x-nullable-patch"):
        # Option<Option<str>> decodes both missing and null as None in Blood.
        assert ty == "Option<str>" and not required
        if public:
            return f"{name}: StringPatch = .Keep,"
        name, ty, default = name + "_json", "str", '""'
        options.extend(["raw", "omit_empty"])
    elif required and ty.startswith("Option<") and not public:
        # A bare Option accepts an absent key. Preserve required nulls on decode.
        name, ty = name + "_json", "str"
        options.append("raw")
    elif ty == "std.json.Value" and "default" in p:
        default = ".Null"
    elif not required:
        if (ty.startswith("Option<") or ty in ("DisplayRange", "std.json.Value")
                or ty in INTS.values() and "default" not in p):
            if not ty.startswith("Option<"):
                ty = f"Option<{ty}>"
            if wire not in EMIT_NULL.get(owner, ()):
                options.append("omit_empty")
            default = ".None"
        elif ty.startswith(("Vec<", "Map<")):
            if "default" not in p:
                options.append("omit_empty")
            default = "[]" if ty.startswith("Vec<") else "Map.new()"
        elif "$ref" in p:
            value = p["default"]
            if isinstance(value, dict):
                fields = ", ".join(f"{snake(k)}: {json.dumps(v)}" for k, v in value.items())
                default = f"{ty} {{ {fields} }}"
            else:
                default = "." + variant(value)
        elif omit_false(prop, required):
            if public:
                default = "false"
            else:
                ty, default = "Option<bool>", ".None"
                options.append("omit_empty")
        else:
            default = json.dumps(p["default"])
    elif "const" in p:
        default = json.dumps(p["const"])
    if name != wire:
        options.append(f'rename: "{wire}"')
    suffix = f" = {default}" if default is not None else ""
    prefix = "" if public else attrs(*options)
    return f"{prefix}{name}: {ty}{suffix},"


def fields(owner, parent, branch, tag=None, public=False):
    props = {**parent.get("properties", {}), **branch.get("properties", {})}
    required = set(parent.get("required", [])) | set(branch.get("required", []))
    result = [field(owner, k, p, k in required, public) for k, p in props.items() if k != tag]
    if "$ref" in branch:
        prefix = "" if public else attrs("flatten")
        result.append(f"{prefix}payload: {blood_type(branch)},")
    return result


def external_codec(name, cases):
    wires = [next(iter(case["properties"])) for case in cases]
    writers = "\n".join(
        f'            .{variant(wire)}(v) => write_external("{wire}", v, mut out, mut at),'
        for wire in wires
    )
    readers = "\n".join(
        f'            "{wire}" => .{variant(wire)}(external_payload(bytes, mut at, depth)?),'
        for wire in wires
    )
    return f"""
impl std.Json for {name} {{
    fn to_json(x: {name}, mut out: [u8], mut at: u64) {{
        match x {{
{writers}
        }}
    }}
    fn from_json(bytes: [u8], mut at: u64) -> {name} fails {{ std.json.Bad }} {{
        std.Json.from_json_at(bytes, mut at, 0)?
    }}
    fn from_json_at(bytes: [u8], mut at: u64, depth: u64) -> {name} fails {{ std.json.Bad }} {{
        match external_tag(bytes, mut at, depth)? {{
{readers}
            _ => fail std.json.Bad {{ at, expected: "{name}", found: .Str }},
        }}
    }}
    fn absent() -> {name} fails {{ std.json.Bad }} {{
        fail std.json.Bad {{ at: 0, expected: "{name}", found: .Missing }}
    }}
}}"""


# Blood 0.0.19 limits derive_json to two million steps. Keep the public enum
# flat, but delegate its codec to bounded private groups selected by the tag.
# Larger chunks can also typecheck but fail native decode compilation with
# 'inconsistent unit input'. Exercise both roots in blood test.
CHUNK_SIZE = 15


def tagged(name, spec, tag, *, chunk=None, public=False):
    cases = spec["oneOf"]
    if not public:
        yield "@derive(std.Json)"
        options = [f'tag: "{tag}"']
        if all(b.get("additionalProperties") is False for b in cases):
            options.append("deny_unknown_fields")
        yield attrs(*options).rstrip()
    yield f"{'priv' if chunk else 'pub'} enum {chunk or name} {{"
    for case in cases:
        wire = case["properties"][tag]["const"]
        prefix = "" if public else attrs(f'rename: "{wire}"')
        head = f"    {prefix}{variant(wire)}"
        members = fields(f"{name}.{wire}", spec, case, tag, public)
        if not members:
            yield head + ","
        else:
            yield head + " {"
            for member in members:
                yield "        " + member
            yield "    },"
    yield "}"


def converted(case, tag, encode):
    props = case["properties"]
    v = variant(props[tag]["const"])
    bindings, args = [], []
    for key, prop in props.items():
        if key == tag:
            continue
        n = ident(key)
        if prop is not True and prop.get("x-nullable-patch"):
            bindings.append(n if encode else n + "_json")
            args.append(f"{n}_json: {n}.encode()" if encode else f"{n}: StringPatch.decode({n}_json)?")
        elif omit_false(prop, key in case["required"]):
            bindings.append(n)
            value = f"if {n} {{ .Some(true) }} else {{ .None }}" if encode else f"{n} ?? false"
            args.append(f"{n}: {value}")
        elif key in case["required"] and blood_type(prop).startswith("Option<"):
            bindings.append(n if encode else n + "_json")
            args.append(f"{n}_json: std.json.encode({n})" if encode else
                        f"{n}: std.json.decode<{blood_type(prop)}>({n}_json)?")
        else:
            bindings.append(n)
            args.append(n)
    if "$ref" in case:
        bindings.append("payload")
        args.append("payload")
    if not args:
        return v, v
    return v + " { " + ", ".join(bindings) + " }", v + " { " + ", ".join(args) + " }"


def chunked(name, spec, tag):
    yield from tagged(name, spec, tag, public=True)
    yield ""
    yield "@derive(std.Json)"
    yield f'priv struct {name}Tag {{ @std.Json(rename: "{tag}") kind: str }}'
    cases = spec["oneOf"]
    writers, readers = [], []
    for i in range(0, len(cases), CHUNK_SIZE):
        group = cases[i:i + CHUNK_SIZE]
        chunk = f"{name}Chunk{i // CHUNK_SIZE}"
        yield ""
        yield from tagged(name, dict(spec, oneOf=group), tag, chunk=chunk)
        tags = " | ".join(json.dumps(c["properties"][tag]["const"]) for c in group)
        readers.append(f"            {tags} => {{")
        readers.append(f"                let payload: {chunk} = std.Json.from_json_at(bytes, mut at, depth)?")
        readers.append("                match move payload {")
        for case in group:
            pattern, args = converted(case, tag, True)
            writers.append(f"            .{pattern} => std.Json.to_json({chunk}.{args}, mut out, mut at),")
            pattern, args = converted(case, tag, False)
            readers.append(f"                    .{pattern} => .{args},")
        readers.extend(["                }", "            },"])
    yield ""
    yield f"impl std.Json for {name} {{"
    yield f"    fn to_json(x: {name}, mut out: [u8], mut at: u64) {{"
    yield "        let owned = x.clone()"
    yield "        match move owned {"
    yield from writers
    yield "        }"
    yield "    }"
    yield f"    fn from_json(bytes: [u8], mut at: u64) -> {name} fails {{ std.json.Bad }} {{"
    yield "        std.Json.from_json_at(bytes, mut at, 0)?"
    yield "    }"
    yield f"    fn from_json_at(bytes: [u8], mut at: u64, depth: u64) -> {name} fails {{ std.json.Bad }} {{"
    yield "        let pos = at"
    yield f"        let header: {name}Tag = std.Json.from_json_at(bytes, mut pos, depth)?"
    yield "        match header.kind {"
    yield from readers
    yield f'            _ => fail std.json.Bad {{ at, expected: "{name}", found: .Str }},'
    yield "        }"
    yield "    }"
    yield f"    fn absent() -> {name} fails {{ std.json.Bad }} {{"
    yield f'        fail std.json.Bad {{ at: 0, expected: "{name}", found: .Missing }}'
    yield "    }"
    yield "}"


def definition(name, spec, tag):
    cases = spec.get("oneOf", [])
    units = spec.get("enum") or ([b["const"] for b in cases] if cases and "const" in cases[0] else [])
    if units:
        yield "@derive(std.Json, Copy, Eq)"
        yield f"pub enum {name} {{"
        for wire in units:
            yield f'    @std.Json(rename: "{wire}") {variant(wire)},'
    elif cases and not tag:
        # Rust's external newtype variants have no {"0": ...} payload wrapper.
        yield f"pub enum {name} {{"
        for case in cases:
            (wire, prop), = case["properties"].items()
            yield f"    {variant(wire)}({blood_type(prop)}),"
    elif cases:
        needs_adapter = any(
            omit_false(prop, key in case["required"])
            or (prop is not True and prop.get("x-nullable-patch"))
            or (key in case["required"] and blood_type(prop).startswith("Option<"))
            for case in cases for key, prop in case["properties"].items()
        )
        if needs_adapter or len(cases) > 20:
            yield from chunked(name, spec, tag)
        else:
            yield from tagged(name, spec, tag)
        return
    elif spec["type"] == "string":
        yield "@derive(std.Json, Eq)"
        yield "@std.Json(transparent)"
        yield f"pub struct {name} {{"
        yield "    value: str,"
    else:
        numeric = all(blood_type(p) in INTS.values() for p in spec["properties"].values())
        yield "@derive(std.Json, Copy, Eq)" if numeric else "@derive(std.Json)"
        if spec.get("additionalProperties") is False:
            yield "@std.Json(deny_unknown_fields)"
        yield f"pub struct {name} {{"
        for member in fields(name, spec, {}):
            yield "    " + member
    yield "}"
    if cases and not tag and not units:
        yield external_codec(name, cases)


def generate(schema):
    meta = schema["x-cant"]
    # A rename must not silently invalidate the serde-only null policy.
    unmatched = {(owner, key) for owner, keys in EMIT_NULL.items() for key in keys}
    for name, spec in schema["$defs"].items():
        tag = meta["discriminators"].get(name)
        for branch in spec["oneOf"] if tag else [spec]:
            props = branch.get("properties", {})
            owner = f"{name}.{props[tag]['const']}" if tag else name
            for key, prop in props.items():
                if key not in branch.get("required", ()) and blood_type(prop).startswith("Option<"):
                    unmatched.discard((owner, key))
    assert not unmatched, f"unmatched EMIT_NULL entries: {sorted(unmatched)}"
    yield "// Generated by scripts/gen-blood-client.py from docs/protocol/v2.schema.json. Do not edit."
    yield "namespace cant_client"
    yield ""
    yield f'pub const PROTOCOL_V2: u8 = {meta["protocol"]}'
    for name, endpoint in sorted(meta["endpoints"].items()):
        _, path = endpoint.split()
        yield f'pub const ENDPOINT_{name.upper()}: str = "{path}"'
    for name, spec in sorted(schema["$defs"].items()):
        yield ""
        yield from definition(name, spec, meta["discriminators"].get(name))

    ephemeral = " | ".join(f".{variant(k)} {{ .. }}" for k in meta["ephemeralEvents"])
    ws_only = " | ".join(f".{variant(k)} {{ .. }}" for k in meta["wsOnlyRequests"])
    assert meta["wsOnlyConditionalRequests"] == {"channel_send": "when reply_capabilities is non-empty"}
    yield f"""
pub fn DaemonEvent.is_ephemeral(event: DaemonEvent) -> bool {{
    event is {ephemeral}
}}

pub fn DaemonRequest.is_ws_only(request: DaemonRequest) -> bool {{
    match request {{
        {ws_only} => true,
        .ChannelSend {{ reply_capabilities, .. }} => !reply_capabilities.is_empty(),
        _ => false,
    }}
}}"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="fail on stale generated types")
    args = parser.parse_args()
    result = "\n".join(generate(json.loads(SCHEMA.read_bytes()))) + "\n"
    if args.check:
        if not OUTPUT.exists() or OUTPUT.read_bytes() != result.encode():
            raise SystemExit("Stale clients/blood/protocol_gen.blood; run python3 scripts/gen-blood-client.py "
                             "then git diff -- clients/blood/protocol_gen.blood")
    else:
        OUTPUT.write_bytes(result.encode())


if __name__ == "__main__":
    main()
