// Embedded by pi.rs. No CLI dispatch, resource discovery, tools, or session.
import { pathToFileURL } from "node:url";
import { text } from "node:stream/consumers";

const [, sdk, authPath, reference] = process.argv;
const { ModelRuntime, readStoredCredential } = await import(pathToFileURL(sdk));
const [provider, ...parts] = reference.split("/");
const id = parts.join("/");
const auth = { status: "auth" };
const failed = { status: "failed" };
let needsLogin = false;

// Pi's Responses adapter marks progress updates in TextSignatureV1. Legacy
// signatures are opaque IDs, and unphased text is ordinary answer text.
function isCommentary(block) {
    if (block.type !== "text" || !block.textSignature?.startsWith("{")) return false;
    try {
        const signature = JSON.parse(block.textSignature);
        return signature.v === 1 && typeof signature.id === "string" && signature.phase === "commentary";
    } catch {
        return false;
    }
}

// pi-schema compiles checks, not a meta-schema. Accept inline strict schemas
// only: no reference resolution, implicit open objects or untyped children.
function inlineSchema(node) {
    if (!node || typeof node !== "object" || Array.isArray(node)) return false;
    const { type, properties, required, items, anyOf } = node;
    if (anyOf !== undefined) {
        return Object.keys(node).every(k => ["anyOf", "description", "title"].includes(k)) &&
            Array.isArray(anyOf) && anyOf.length > 0 && anyOf.every(inlineSchema);
    }
    const types = Array.isArray(type) ? type : [type];
    const known = ["object", "array", "integer", "number", "string", "boolean", "null"];
    if (!types.length || !types.every(t => known.includes(t))) return false;
    if (types.includes("object")) {
        if (!properties || typeof properties !== "object" || Array.isArray(properties) ||
            node.additionalProperties !== false || !Array.isArray(required)) return false;
        const names = new Set(required);
        if (names.size !== required.length || names.size !== Object.keys(properties).length ||
            !Object.entries(properties).every(([key, child]) => names.has(key) && inlineSchema(child))) return false;
    }
    if (types.includes("array") && !inlineSchema(items)) return false;
    return Object.entries(node).every(([key, value]) => {
        switch (key) {
            case "type": case "const": return true;
            case "properties": case "required": case "additionalProperties": return types.includes("object");
            case "items": return types.includes("array");
            case "title": case "description": case "pattern": return typeof value === "string";
            case "enum": return Array.isArray(value) && value.length > 0;
            case "minimum": case "maximum": case "exclusiveMinimum": case "exclusiveMaximum": return typeof value === "number";
            case "multipleOf": return typeof value === "number" && value > 0;
            case "minLength": case "maxLength": case "minItems": case "maxItems": return Number.isInteger(value) && value >= 0;
            default: return false;
        }
    });
}

function parseJson(raw) {
    return JSON.parse(raw, (_, value, context) => {
        if (typeof value !== "number") return value;
        if (!Number.isFinite(value)) throw new Error("nonfinite number");
        if (Number.isInteger(value)) {
            // Don't let a rounded fraction or underflow pass an integer check.
            const [mantissa, exponent = 0] = context.source.split(/[eE]/);
            const places = (mantissa.split(".")[1]?.length ?? 0) - exponent;
            if (!Number.isSafeInteger(value) || (places > 0 && /[1-9]/.test(mantissa.replace(".", "").slice(-places)))) {
                throw new Error("unsafe integer");
            }
        }
        return value;
    });
}

function isQuotaError(err, text) {
    if (err && typeof err === "object" && (err.status === 429 || err.statusCode === 429)) return true;
    const errMsg = typeof err === "string" ? err : err?.message;
    const msg = [text, errMsg].filter(s => typeof s === "string" && s.length > 0).join(" ");
    if (!msg) return false;
    return /\b(?:individual quota reached|quota[ _-](?:reached|exceeded|exhausted)|insufficient_quota|(?:you (?:have )?)?exceeded your current quota|rate[ _-]limit[ _-](?:exceeded|reached)|(?:\d+[- ]hour )?(?:third-party )?usage limit reached|you(?:'|’| ha)ve hit your usage limit|too many requests|usageLimitExceeded|resource_exhausted|(?:http(?:\/\d(?:\.\d)?)?|status(?: code)?|code|error)[\s":=]+429)\b|(?:^|:\s*)429\b|\(429\)\s*$/i.test(msg);
}

async function complete() {
    // Use Pi's storage API without resolving command-backed keys. Never invoke
    // modify's callback: it can rotate a single-use OAuth token even in a copy.
    const deny = async () => {
        needsLogin = true;
        throw new Error("read-only login");
    };
    const credentials = {
        async read(name) {
            if (name === provider) {
                const login = readStoredCredential(name, authPath);
                if (login?.type === "oauth" && login.expires > Date.now()) return login;
            }
            return deny();
        },
        list: async () => [],
        modify: deny,
        delete: deny,
    };
    const runtime = await ModelRuntime.create({
        credentials, modelsPath: null, refreshOnCreate: false, allowModelNetwork: false,
    });
    const model = runtime.getModel(provider, id);
    if (model?.provider !== provider || model.id !== id) return { status: "model" };

    // Anthropic can otherwise route to an alternate model on the server.
    // Never mutate the shared SDK catalog entry.
    const requestModel = model.compat?.allowedFallbackModels?.length
        ? { ...model, compat: { ...model.compat, allowedFallbackModels: [] } }
        : model;
    const { message, schema } = JSON.parse(await text(process.stdin));
    const structured = schema !== undefined;
    let options, validator, applied = false;
    if (structured) {
        const invalid = { status: "schema" };
        if (provider !== "openai-codex" || model.api !== "openai-codex-responses") return invalid;
        try {
            const shape = parseJson(schema);
            if (!inlineSchema(shape)) return invalid;
            const { compile } = await import(new URL("../../pi-schema/dist/index.js", pathToFileURL(sdk)));
            validator = compile(shape);
            if (typeof validator.check !== "function") return invalid;
            const format = { type: "json_schema", name: "cant_output", strict: true, schema: shape };
            // Auto transport can retry WebSocket failures independently of maxRetries.
            options = {
                transport: "sse", maxRetries: 0,
                onPayload(body) {
                    applied = true;
                    return { ...body, text: { ...body.text, format } };
                },
            };
        } catch {
            return invalid;
        }
    }
    const reply = await runtime.completeSimple(requestModel, {
        systemPrompt: "Answer the request directly and only from the provided input.",
        messages: [{ role: "user", content: message.content, timestamp: Date.now() }],
    }, options);
    if (needsLogin) return auth;
    if (reply.stopReason === "length") return { status: "length" };
    if (reply.errorMessage && isQuotaError(null, reply.errorMessage)) return { status: "quota" };
    if (reply.role !== "assistant" || reply.stopReason !== "stop" ||
        reply.provider !== provider || reply.model !== id || reply.errorMessage ||
        (reply.responseModel !== undefined && reply.responseModel !== id)) return failed;
    const blocks = reply.content.filter(b => b.type !== "thinking" && !isCommentary(b));
    if (!blocks.length || blocks.some(b => b.type !== "text" || typeof b.text !== "string")) return failed;
    const u = reply.usage;
    const costTotal = u?.cost?.total;
    const cost = typeof costTotal === "number" && Number.isFinite(costTotal) && costTotal >= 0
        ? { total: costTotal } : undefined;
    const usage = u && {
        input_tokens: u.input, output_tokens: u.output, thinking_tokens: u.reasoning,
        cache_read_tokens: u.cacheRead, total_tokens: u.totalTokens,
    };
    const answer = blocks.map(b => b.text).join("");
    if (structured) {
        if (!applied) return { status: "schema" };
        try {
            if (validator.check(parseJson(answer)) !== true) return { status: "mismatch", usage, cost };
        } catch {
            return { status: "mismatch", usage, cost };
        }
    }
    return { status: "ok", text: answer, structured, usage, cost };
}

// Provider errors can contain request data. Return fixed codes, never exceptions.
const result = await complete().catch((err) => needsLogin ? auth : (isQuotaError(err, null) ? { status: "quota" } : failed));
process.stdout.write(JSON.stringify(result));
