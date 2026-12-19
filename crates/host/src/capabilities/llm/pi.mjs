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
    const { message } = JSON.parse(await text(process.stdin));
    const reply = await runtime.completeSimple(requestModel, {
        systemPrompt: "Answer the request directly and only from the provided input.",
        messages: [{ role: "user", content: message.content, timestamp: Date.now() }],
    });
    if (needsLogin) return auth;
    if (reply.stopReason === "length") return { status: "length" };
    if (reply.role !== "assistant" || reply.stopReason !== "stop" ||
        reply.provider !== provider || reply.model !== id || reply.errorMessage ||
        (reply.responseModel !== undefined && reply.responseModel !== id)) return failed;
    const blocks = reply.content.filter(b => b.type !== "thinking" && !isCommentary(b));
    if (!blocks.length || blocks.some(b => b.type !== "text" || typeof b.text !== "string")) return failed;
    const u = reply.usage;
    return {
        status: "ok", text: blocks.map(b => b.text).join(""),
        usage: u && {
            input_tokens: u.input, output_tokens: u.output, thinking_tokens: u.reasoning,
            cache_read_tokens: u.cacheRead, total_tokens: u.totalTokens,
        },
    };
}

// Provider errors can contain request data. Return fixed codes, never exceptions.
const result = await complete().catch(() => needsLogin ? auth : failed);
process.stdout.write(JSON.stringify(result));
