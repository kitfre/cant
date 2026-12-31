/* All Janet values, roots and signal handlers live on this side of the ABI.
 * No call into Rust, including while a fiber is suspended for a host call. */
#include "janet.h"
#include <math.h>
#include <stdio.h>
#include <stdlib.h>

#if JANET_VERSION_MAJOR != 1 || JANET_VERSION_MINOR != 43 || JANET_VERSION_PATCH != 1
#error "expected Janet 1.43.1"
#endif
#if defined(JANET_SINGLE_THREADED) || !defined(JANET_INT_TYPES)
#error "need the release TLS and integer support"
#endif

/* Keep these declarations in sync with src/lib.rs. */
enum { CAP = 2097152, CONSOLE = 65536, DEPTH = 64, NODES = 65536, FORMS = 4096 };
enum Op { START, INSTALL, SCAN, EXACT, MOUNTS, MODULE_EXPORTS, EVAL, RESUME, DENY, COMPUTE, EVAL_JSON, BIND };
enum Event { FATAL = -1, OK, COMPLETE, CALL, FAILED, LIMIT, UNSUPPORTED };
typedef struct { size_t len, printed, tape_len; uint32_t serial; } Report;

#define SAFE_MAX INT64_C(9007199254740991)
enum { RESULT_COUNT = 16, RESULT_BYTES = 4 << 20, TAPE = 32 << 10 };
/* Oldest first. Only this private fixed-size array is rooted, never an
 * arbitrary guest environment. Results are not part of saved user state. */
typedef struct {
    JanetArray *values;
    struct { uint64_t id; size_t bytes; } entries[RESULT_COUNT];
    size_t used;
    int count;
} Results;

typedef struct {
    JanetTryState trap;
    Results results;
    uint64_t submission;
    JanetTable *base, *frozen, *env, *projects;
    JanetArray *declarations;
    JanetFunction *factory;
    JanetFiber *pending;
    JanetArray *forms, *input_cell;
    enum { FRESH, MOUNTED, SEALED, BROKEN } phase;
    int pure, sandboxed, attempted_tool, return_json;
    int32_t next_form;
    Janet null, inputs_key, project_let;
    size_t printed;
    uint8_t console[CONSOLE];
} Bridge;
static JANET_THREAD_LOCAL Bridge *current;
static void print_null(void *data, JanetBuffer *buffer) {
    (void)data;
    janet_buffer_push_cstring(buffer, "cant/null");
}
static const JanetAbstractType null_type = { .name = "cant/null", .tostring = print_null };

Bridge *cant_janet_new(void) {
    if (current) return NULL;
    Bridge *b = calloc(1, sizeof(*b));
    if (!b || janet_init()) { free(b); return NULL; }
    return current = b;
}

void cant_janet_drop(Bridge *b) {
    janet_deinit();
    current = NULL;
    free(b);
}

/* Print redirects through a private Janet closure; never expose the sink or
 * a raw protocol FD as a user binding. This callback stays entirely in C. */
static Janet emit(int32_t argc, Janet *argv) {
    janet_fixarity(argc, 1);
    JanetBuffer *chunk = janet_getbuffer(argv, 0);
    if ((size_t)chunk->count > CONSOLE - current->printed) janet_panic("console limit");
    if (chunk->count) memcpy(current->console + current->printed, chunk->data, chunk->count);
    current->printed += chunk->count;
    return janet_wrap_nil();
}

static int core_is(const char *name, const char *expected) {
    Janet v = janet_resolve_core(name);
    return janet_checktype(v, JANET_STRING) && !janet_cstrcmp(janet_unwrap_string(v), expected);
}

static Janet result_get(int32_t argc, Janet *argv) {
    janet_fixarity(argc, 1);
    Janet x = argv[0];
    uint64_t id = 0;
    if (janet_checktype(x, JANET_NUMBER)) {
        double d = janet_unwrap_number(x);
        if (d > 0 && d <= SAFE_MAX && d == (uint64_t)d) id = (uint64_t)d;
    } else if (janet_checktype(x, JANET_ABSTRACT)) {
        const JanetAbstractType *type = janet_abstract_type(janet_unwrap_abstract(x));
        if (type == &janet_u64_type) id = janet_unwrap_u64(x);
        if (type == &janet_s64_type && janet_unwrap_s64(x) > 0) id = (uint64_t)janet_unwrap_s64(x);
    }
    if (!id) janet_panic("expected a positive exact submission ID");
    Results *r = &current->results;
    for (int i = 0; i < r->count; i++)
        if (r->entries[i].id == id) return r->values->data[i];
    janet_panic("result not retained");
}

static Janet result_last(int32_t argc, Janet *argv) {
    (void)argv;
    janet_fixarity(argc, 0);
    Results *r = &current->results;
    if (!r->count) janet_panic("no retained results");
    return r->values->data[r->count - 1];
}

static Janet result_list(int32_t argc, Janet *argv) {
    (void)argv;
    janet_fixarity(argc, 0);
    Results *r = &current->results;
    int lock = janet_gclock();
    Janet *list = janet_tuple_begin(r->count);
    for (int i = 0; i < r->count; i++) {
        Janet x = r->values->data[i];
        const char *name = janet_type_names[janet_type(x)];
        if (janet_checktype(x, JANET_ABSTRACT)) {
            const JanetAbstractType *type = janet_abstract_type(janet_unwrap_abstract(x));
            name = type == &null_type ? "cant/null" : type == &janet_s64_type ? "int/s64" : "int/u64";
        }
        uint64_t id = r->entries[i].id;
        JanetKV *row = janet_struct_begin(3);
        janet_struct_put(row, janet_ckeywordv("id"), id <= SAFE_MAX ? janet_wrap_number((double)id) : janet_wrap_u64(id));
        janet_struct_put(row, janet_ckeywordv("type"), janet_ckeywordv(name));
        janet_struct_put(row, janet_ckeywordv("bytes"), janet_wrap_number((double)r->entries[i].bytes));
        list[r->count - 1 - i] = janet_wrap_struct(janet_struct_end(row));
    }
    JanetTuple tuple = janet_tuple_end(list);
    janet_tuple_flag(tuple) |= JANET_TUPLE_FLAG_BRACKETCTOR;
    janet_gcunlock(lock);
    return janet_wrap_tuple(tuple);
}

static int sym_has_prefix(JanetSymbol sym, const char *prefix) {
    size_t plen = strlen(prefix);
    return (size_t)janet_string_length(sym) >= plen && !memcmp(sym, prefix, plen);
}

static int sym_eq(JanetSymbol sym, const char *name) {
    return !janet_cstrcmp(sym, name);
}

/* Bridge and image framing guard for Mode::Live. Everything else in
 * janet_core_env is copied into b->base automatically. */
static int bridge_blocked(JanetSymbol sym) {
    static const char *const prefixes[] = {
        "fiber/", "module/", "ffi/", "debug/", "debugger", "ev/", "filewatch/", NULL
    };
    static const char *const blocked[] = {
        /* Host-call RPC framing and fiber/signal control */
        "yield", "emit", "resume", "propagate", "cancel", "signal",
        /* Protects Cant's :out, :err, :module-paths and :peg-grammar dynamics */
        "dyn", "setdyn", "with-dyns", "default-peg-grammar",
        /* Protects b->base/core isolation, globals and image identity */
        "curenv", "root-env", "make-env", "with-env",
        "getproto", "table/setproto", "table/getproto", "table/proto-flatten",
        "struct/with-proto", "struct/getproto", "struct/proto-flatten",
        "defglobal", "varglobal", "varfn",
        /* Bytecode/loader/REPL/FFI/debug bypasses of b->base */
        "asm", "disasm", "dofile", "import", "import*", "require", "use",
        "merge-module", "cli-main", "run-context", "native", "sandbox",
        "repl", "flycheck", "debug",
        /* Keeps image serialization Cant-owned */
        "marshal", "unmarshal",
        "make-image", "make-image-dict", "load-image", "load-image-dict",
        /* Prevents guest code from terminating the runner process abruptly */
        "quit", "os/exit",
        NULL
    };
    for (int i = 0; prefixes[i]; i++) {
        if (sym_has_prefix(sym, prefixes[i])) return 1;
    }
    for (int i = 0; blocked[i]; i++) {
        if (sym_eq(sym, blocked[i])) return 1;
    }
    return 0;
}

static void start(Bridge *b, int sandbox) {
    if (sandbox) {
        janet_sandbox(JANET_SANDBOX_ALL);
        b->sandboxed = 1;
    }
    JanetTable *core = janet_core_env(NULL);
    /* janet/config-bits describes the boot image producer, not this target
     * (pointer shifts can differ on ARM64). Use JANET_CURRENT_CONFIG_BITS for images. */
    if (!core_is("janet/version", JANET_VERSION) || !core_is("janet/build", "b80a5a9"))
        janet_panic("Janet release mismatch");

    b->base = janet_table(core->count + 16); /* deliberately not a child of core */
    janet_gcroot(janet_wrap_table(b->base));
    /* Native doc falls back to module/find on a miss. Give it no paths to
     * probe, so an unknown or retired symbol prints normal missing help. */
    janet_table_put(b->base, janet_ckeywordv("module-paths"), janet_wrap_tuple(janet_tuple_n(NULL, 0)));
    /* Clone Janet's default PEG grammar into a private dynamic on b->base so
     * peg/match built-in rules (e.g. :d) work without exposing core's shared table. */
    Janet peg_grammar = janet_table_rawget(core, janet_ckeywordv("peg-grammar"));
    if (!janet_checktype(peg_grammar, JANET_TABLE)) janet_panic("missing Janet peg-grammar");
    janet_table_put(b->base, janet_ckeywordv("peg-grammar"),
                    janet_wrap_table(janet_table_clone(janet_unwrap_table(peg_grammar))));
    for (int32_t i = 0; i < core->capacity; i++) {
        Janet key = core->data[i].key;
        Janet entry = core->data[i].value;
        if (!janet_checktype(key, JANET_SYMBOL) || !janet_checktype(entry, JANET_TABLE)) continue;
        if (bridge_blocked(janet_unwrap_symbol(key))) continue;
        janet_table_put(b->base, key, entry);
    }
    /* Pin the syntax transformer before any REPL definition can shadow it. */
    if (janet_resolve(core, janet_csymbol("let"), &b->project_let) != JANET_BINDING_MACRO ||
        !janet_checktype(b->project_let, JANET_FUNCTION)) janet_panic("missing core let macro");
    janet_gcroot(b->project_let);
    b->null = janet_wrap_abstract(janet_abstract(&null_type, 1));
    janet_def(b->base, "cant/null", b->null, "Explicit JSON null, distinct from nil.");

    Results *r = &b->results;
    r->values = janet_array(RESULT_COUNT);
    janet_array_setcount(r->values, RESULT_COUNT);
    janet_gcroot(janet_wrap_array(r->values));
    janet_def(b->base, "results/get", janet_wrap_cfunction(result_get),
              "(results/get id) Return a retained result by positive submission ID, or error if missing.");
    janet_def(b->base, "results/last", janet_wrap_cfunction(result_last),
              "(results/last) Return the latest retained result, or error if empty.");
    janet_def(b->base, "results/list", janet_wrap_cfunction(result_list),
              "(results/list) List retained results newest first, with :id, :type and :bytes.");

    /* A def would bake this submission's value into compiled closures. A
     * dynamic def reads the same cell at runtime, but unlike a var cannot
     * be assigned by set. Only this entry (not the env) gets :redef. */
    janet_var(b->base, "inputs", janet_wrap_nil(),
              "Immutable literal strings for this submission. (get inputs \"key\") returns nil if absent.");
    b->inputs_key = janet_csymbolv("inputs");
    JanetTable *entry = janet_unwrap_table(janet_table_rawget(b->base, b->inputs_key));
    janet_table_put(entry, janet_ckeywordv("redef"), janet_wrap_true());
    b->input_cell = janet_unwrap_array(janet_table_rawget(entry, janet_ckeywordv("ref")));

    /* Compile only constant bootstrap source, in a private environment.
     * Capture the serial and yield the ordered raw tail, never &named: that
     * would lose duplicates, nils and odd tails before validation. */
    JanetTable *bootstrap = janet_table(2);
    janet_def(bootstrap, "emit", janet_wrap_cfunction(emit), NULL);
    janet_def(bootstrap, "yield", janet_resolve_core("yield"), NULL);
    Janet pair;
    const char *source = "[(fn [id] (fn [& args] (yield [id args]))) (fn [chunk] (emit chunk))]";
    if (janet_dostring(bootstrap, source, "bootstrap", &pair) || !janet_checktype(pair, JANET_TUPLE))
        janet_panic("Janet bootstrap failed");
    JanetTuple functions = janet_unwrap_tuple(pair);
    if (janet_tuple_length(functions) != 2 || !janet_checktype(functions[0], JANET_FUNCTION) ||
        !janet_checktype(functions[1], JANET_FUNCTION)) janet_panic("invalid bootstrap");
    b->factory = janet_unwrap_function(functions[0]);
    janet_gcroot(functions[0]);
    janet_table_put(b->base, janet_ckeywordv("out"), functions[1]);
    janet_table_put(b->base, janet_ckeywordv("err"), functions[1]);
    b->env = janet_table(8);
    b->env->proto = b->frozen = b->base;
    janet_gcroot(janet_wrap_table(b->env));
}

/* src/codec.rs: bounded LE payloads, never a Janet image. Decode into
 * immutable containers. The Rust sender rejects nil fields and duplicates. */
typedef struct { const uint8_t *p; size_t n; uint32_t nodes; } Reader;
static const uint8_t *take(Reader *r, size_t count) {
    if (count > r->n) janet_panic("short payload");
    const uint8_t *p = r->p;
    r->p += count;
    r->n -= count;
    return p;
}
static uint32_t word(Reader *r) {
    const uint8_t *p = take(r, 4);
    return p[0] | (p[1] << 8) | (p[2] << 16) | ((uint32_t)p[3] << 24);
}
static uint64_t wide(Reader *r) {
    uint64_t low = word(r);
    return low | ((uint64_t)word(r) << 32);
}
static JanetString string(Reader *r) {
    uint32_t n = word(r);
    const uint8_t *p = take(r, n);
    return janet_string(p, (int32_t)n);
}
static Janet stringlike(Reader *r, int tag) {
    if (tag == 's') return janet_wrap_string(string(r));
    if (tag != 'k') janet_panic("invalid key");
    uint32_t n = word(r);
    const uint8_t *p = take(r, n);
    return janet_keywordv(p, (int32_t)n);
}
static Janet decode(Reader *r, int depth) {
    if (depth > DEPTH || ++r->nodes > NODES) janet_panic("value limit");
    int tag = *take(r, 1);
    switch (tag) {
        case 'n': return janet_wrap_nil();
        case '0': return current->null;
        case 't': return janet_wrap_true();
        case 'f': return janet_wrap_false();
        case 'k': case 's': return stringlike(r, tag);
        case 'i': {
            int64_t n = (int64_t)wide(r);
            return n >= -SAFE_MAX && n <= SAFE_MAX ? janet_wrap_number((double)n) : janet_wrap_s64(n);
        }
        case 'u': {
            uint64_t n = wide(r);
            return n <= SAFE_MAX ? janet_wrap_number((double)n) : janet_wrap_u64(n);
        }
        case 'd': {
            uint64_t bits = wide(r);
            double x;
            memcpy(&x, &bits, sizeof(x));
            if (!isfinite(x) || fabs(x) > SAFE_MAX) janet_panic("unsafe number");
            return janet_wrap_number(x);
        }
        case '[': case '{': {
            uint32_t n = word(r);
            if (n > NODES - r->nodes) janet_panic("value limit");
            if (tag == '[') {
                Janet *t = janet_tuple_begin(n);
                for (uint32_t i = 0; i < n; i++) t[i] = decode(r, depth + 1);
                return janet_wrap_tuple(janet_tuple_end(t));
            }
            JanetKV *st = janet_struct_begin(n);
            for (uint32_t i = 0; i < n; i++) {
                Janet key = stringlike(r, *take(r, 1));
                janet_struct_put(st, key, decode(r, depth + 1));
            }
            return janet_wrap_struct(janet_struct_end(st));
        }
        default: janet_panic("invalid tag");
    }
}

static int mount_reserved(JanetString name) {
    return !janet_cstrcmp(name, "cant/attempt") || !janet_cstrcmp(name, "cant/resolve");
}

/* Replace just the catalog layer. On any failure keep the old prototype;
 * the runner must never retain its authority or reuse a retired serial. */
static void install(Bridge *b, Reader *r) {
    JanetTable *bindings = janet_table(8);
    bindings->proto = b->frozen;
    while (r->n) {
        Janet id = janet_wrap_integer((int32_t)word(r)), fn;
        JanetString name = string(r);
        JanetString doc = string(r);
        Janet key = janet_csymbolv((const char *)name);
        if ((b->declarations && mount_reserved(name)) ||
            !janet_checktype(janet_table_get(bindings, key), JANET_NIL)) janet_panic("reserved name");
        if (janet_pcall(b->factory, 1, &id, &fn, NULL) != JANET_SIGNAL_OK) janet_panic("binding failed");
        janet_def(bindings, (const char *)name, fn, (const char *)doc);
        Janet entry = janet_table_rawget(bindings, key);
        if (!janet_checktype(entry, JANET_TABLE)) janet_panic("bad binding entry");
        janet_table_put(janet_unwrap_table(entry), janet_ckeywordv("serial"), id);
    }
    b->env->proto = bindings;
}

/* A Writer is valid only during the C call. Failed conversions discard all
 * partial output. Limit traversal too: cyclic or shared mutable data must
 * never turn into unbounded recursion or expansion. */
typedef struct { uint8_t *buf; size_t len; uint32_t nodes; } Writer;
static void put(Writer *w, const void *bytes, size_t n) {
    if (n > CAP - w->len) janet_panic("Janet payload too large");
    memcpy(w->buf + w->len, bytes, n);
    w->len += n;
}
static void byte(Writer *w, uint8_t x) { put(w, &x, 1); }
static void number(Writer *w, uint64_t n, int width) {
    for (int i = 0; i < width; i++, n >>= 8) byte(w, (uint8_t)n);
}
static void text(Writer *w, uint8_t tag, JanetString s) {
    size_t n = janet_string_length(s);
    byte(w, tag);
    number(w, n, 4);
    put(w, s, n);
}
static int valid_text(JanetString text);
static void key(Writer *w, Janet x) {
    int keyword = janet_checktype(x, JANET_KEYWORD);
    if (!keyword && !janet_checktype(x, JANET_STRING)) janet_panic("expected string or keyword key");
    JanetString s = keyword ? janet_unwrap_keyword(x) : janet_unwrap_string(x);
    text(w, keyword ? 'k' : 's', s);
    /* Validate only after the bounded copy, while the trap can still
     * release the suspended fiber instead of publishing a malformed CALL. */
    if (!valid_text(s)) janet_panic("invalid UTF-8 in tool argument");
}
static void encode(Writer *w, Janet x, int depth) {
    if (depth > DEPTH || ++w->nodes > NODES) janet_panic("Janet value limit");
    switch (janet_type(x)) {
        case JANET_NIL: byte(w, 'n'); return;
        case JANET_BOOLEAN: byte(w, janet_truthy(x) ? 't' : 'f'); return;
        case JANET_STRING: case JANET_KEYWORD: key(w, x); return;
        case JANET_NUMBER: {
            double n = janet_unwrap_number(x);
            if (!isfinite(n) || fabs(n) > SAFE_MAX) janet_panic("unsafe unboxed number");
            if ((double)(int64_t)n == n && (n || !signbit(n))) {
                byte(w, 'i');
                number(w, (uint64_t)(int64_t)n, 8);
            } else {
                uint64_t bits;
                memcpy(&bits, &n, sizeof(bits));
                byte(w, 'd');
                number(w, bits, 8);
            }
            return;
        }
        case JANET_ABSTRACT: {
            const JanetAbstractType *type = janet_abstract_type(janet_unwrap_abstract(x));
            if (type == &null_type) { byte(w, '0'); return; }
            if (type == &janet_s64_type) {
                byte(w, 'i'); number(w, (uint64_t)janet_unwrap_s64(x), 8); return;
            }
            if (type == &janet_u64_type) {
                byte(w, 'u'); number(w, janet_unwrap_u64(x), 8); return;
            }
            break;
        }
        case JANET_ARRAY: case JANET_TUPLE: {
            const Janet *items;
            int32_t count;
            if (!janet_indexed_view(x, &items, &count)) janet_panic("bad sequence");
            byte(w, '['); number(w, count, 4);
            for (int32_t i = 0; i < count; i++) encode(w, items[i], depth + 1);
            return;
        }
        case JANET_STRUCT: case JANET_TABLE: {
            if (janet_checktype(x, JANET_TABLE) ? janet_unwrap_table(x)->proto != NULL
                    : janet_struct_proto(janet_unwrap_struct(x)) != NULL)
                janet_panic("cannot copy inherited data");
            const JanetKV *pairs;
            int32_t count, capacity;
            if (!janet_dictionary_view(x, &pairs, &count, &capacity)) janet_panic("bad dictionary");
            byte(w, '{'); number(w, count, 4);
            for (int32_t i = 0; i < capacity; i++) {
                if (janet_checktype(pairs[i].key, JANET_NIL)) continue;
                key(w, pairs[i].key);
                encode(w, pairs[i].value, depth + 1);
            }
            return;
        }
        default: break;
    }
    janet_panic("non-data argument");
}

/* Discovery has its own shallow wire format (src/codec.rs). Never ask a
 * guest value for a property, a description or even its abstract name. */
enum { DOC_BYTES = 8192, EXACT_BYTES = 512, LIST_BYTES = 128, NAME_BYTES = 4096 };
static void prefix(Writer *w, JanetString s, size_t cap) {
    size_t n = janet_string_length(s);
    byte(w, n > cap ? '+' : '=');
    if (n > cap) n = cap;
    number(w, n, 4);
    put(w, s, n);
}

static void sample(Writer *w, Janet v, size_t cap) {
    switch (janet_type(v)) {
        case JANET_NIL: byte(w, 'n'); break;
        case JANET_BOOLEAN: byte(w, janet_truthy(v) ? 't' : 'f'); break;
        case JANET_NUMBER: {
            double d = janet_unwrap_number(v);
            uint64_t bits;
            memcpy(&bits, &d, sizeof(bits));
            byte(w, 'd'); number(w, bits, 8); break;
        }
        case JANET_STRING: byte(w, 's'); prefix(w, janet_unwrap_string(v), cap); break;
        case JANET_KEYWORD: byte(w, 'k'); prefix(w, janet_unwrap_keyword(v), cap); break;
        case JANET_SYMBOL: byte(w, 'y'); prefix(w, janet_unwrap_symbol(v), cap); break;
        case JANET_ABSTRACT: {
            const JanetAbstractType *type = janet_abstract_type(janet_unwrap_abstract(v));
            if (type == &null_type) byte(w, '0');
            else if (type == &janet_s64_type) { byte(w, 'i'); number(w, (uint64_t)janet_unwrap_s64(v), 8); }
            else if (type == &janet_u64_type) { byte(w, 'u'); number(w, janet_unwrap_u64(v), 8); }
            else byte(w, 'A');
            break;
        }
        case JANET_ARRAY: byte(w, 'a'); break;
        case JANET_TUPLE: byte(w, '['); break;
        case JANET_TABLE: byte(w, 'm'); break;
        case JANET_STRUCT: byte(w, '{'); break;
        case JANET_BUFFER: byte(w, 'b'); break;
        case JANET_FUNCTION: byte(w, 'F'); break;
        case JANET_CFUNCTION: byte(w, 'C'); break;
        case JANET_FIBER: byte(w, 'r'); break;
        case JANET_POINTER: byte(w, 'p'); break;
    }
}

/* Result presentation is not argument conversion. Visit each occurrence
 * (including shared descendants) once per path, with independent cutoffs
 * for the prefix tape and the immutable value. Nothing here invokes Janet
 * code, formats a guest object, or allocates a new guest graph. */
static int valid_text(JanetString text) {
    const uint8_t *p = text, *end = p + janet_string_length(text);
    while (p < end) {
        uint8_t c = *p++;
        if (c < 0x80) continue;
        if (c < 0xc2 || c > 0xf4) return 0;
        int n = c < 0xe0 ? 1 : c < 0xf0 ? 2 : 3;
        if (end - p < n) return 0;
        /* No overlong sequences, surrogates or values past U+10FFFF. */
        if ((c == 0xe0 && *p < 0xa0) || (c == 0xed && *p >= 0xa0) ||
            (c == 0xf0 && *p < 0x90) || (c == 0xf4 && *p >= 0x90)) return 0;
        while (n--) if ((*p++ & 0xc0) != 0x80) return 0;
    }
    return 1;
}

enum { JSON_TEXT = 512 << 10, RESULT_SLOTS = 1 << 17 };
typedef struct {
    Writer *w;
    size_t bytes, slots, text;
    int reason, cut, not_json, has_kind;
} Walk;

static void reject(Walk *p, int reason) {
    if (!p->reason) p->reason = reason;
}

static void charge(Walk *p, size_t bytes) {
    if (bytes > RESULT_BYTES - p->bytes) reject(p, 'L');
    else p->bytes += bytes;
}

static int visiting(Walk *p) {
    return !p->cut || !p->reason;
}

static void visit(Walk *p, Janet x, int depth) {
    Writer *w = p->w;
    if (depth > DEPTH || ++w->nodes > NODES) {
        reject(p, 'L');
        p->cut = 1;
        return;
    }
    /* A sample needs at most 9 fixed bytes, plus its raw text prefix.
     * Reserve a closing delimiter separately; a cutoff may omit it. */
    if (TAPE - w->len < 9) p->cut = 1;
    size_t cap = p->cut ? 0 : TAPE - w->len - 9;
    if (!p->cut) {
        if (janet_checktype(x, JANET_TUPLE) &&
            !(janet_tuple_flag(janet_unwrap_tuple(x)) & JANET_TUPLE_FLAG_BRACKETCTOR)) byte(w, '(');
        else sample(w, x, cap);
    }
    /* Charge backing separately from a per-occurrence floor and alignment
     * allowance. Reject rather than assuming shared storage is free. */
    charge(p, sizeof(Janet) + 16);
    switch (janet_type(x)) {
        case JANET_NIL: p->not_json = 1; return;
        case JANET_BOOLEAN: return;
        case JANET_NUMBER: {
            double d = janet_unwrap_number(x);
            if (!isfinite(d) || fabs(d) > SAFE_MAX) reject(p, 'U');
            return;
        }
        case JANET_ABSTRACT: {
            JanetAbstract a = janet_unwrap_abstract(x);
            const JanetAbstractType *type = janet_abstract_type(a);
            if (type != &null_type && type != &janet_s64_type && type != &janet_u64_type) reject(p, 'U');
            else charge(p, sizeof(JanetAbstractHead) + janet_abstract_size(a));
            return;
        }
        case JANET_STRING: case JANET_KEYWORD: case JANET_SYMBOL: {
            if (janet_checktype(x, JANET_SYMBOL)) reject(p, 'U');
            JanetString s = janet_unwrap_string(x);
            size_t len = janet_string_length(s);
            /* JSON eligibility never changes retention or tape clipping. */
            if (!janet_checktype(x, JANET_STRING) || len > JSON_TEXT - p->text) p->not_json = 1;
            else p->text += len;
            if (len > cap) p->cut = 1;
            charge(p, sizeof(JanetStringHead) + len + 1);
            if (!p->reason && !valid_text(s)) reject(p, 'I');
            return;
        }
        case JANET_BUFFER: reject(p, 'M'); return;
        case JANET_ARRAY: case JANET_TUPLE: {
            const Janet *items;
            int32_t n;
            janet_indexed_view(x, &items, &n);
            int array = janet_checktype(x, JANET_ARRAY);
            if (array) reject(p, 'M');
            else if (n > NODES) reject(p, 'L');
            else charge(p, sizeof(JanetTupleHead) + n * sizeof(Janet));
            for (int32_t i = 0; i < n && visiting(p); i++) visit(p, items[i], depth + 1);
            if (w->len == TAPE) p->cut = 1;
            if (!p->cut) byte(w, array || (janet_tuple_flag(items) & JANET_TUPLE_FLAG_BRACKETCTOR) ? ']' : ')');
            return;
        }
        case JANET_TABLE: case JANET_STRUCT: {
            int table = janet_checktype(x, JANET_TABLE);
            if (table) reject(p, 'M');
            if (table ? janet_unwrap_table(x)->proto != NULL : janet_struct_proto(janet_unwrap_struct(x)) != NULL) {
                reject(p, 'U');
                p->cut = 1;
                return;
            }
            const JanetKV *data;
            int32_t count, capacity;
            janet_dictionary_view(x, &data, &count, &capacity);
            if ((size_t)capacity > p->slots) {
                reject(p, 'L');
                p->cut = 1;
                return;
            }
            p->slots -= capacity;
            if (!table) charge(p, sizeof(JanetStructHead) + capacity * sizeof(JanetKV));
            for (int32_t i = 0; i < capacity && visiting(p); i++) {
                Janet k = data[i].key;
                if (janet_checktype(k, JANET_NIL)) {
                    if (!janet_checktype(data[i].value, JANET_NIL)) reject(p, 'U');
                    continue;
                }
                if (!janet_checktype(k, JANET_KEYWORD) && !janet_checktype(k, JANET_STRING)) reject(p, 'U');
                if (!depth && !table && janet_checktype(k, JANET_STRING) &&
                    janet_string_length(janet_unwrap_string(k)) == 4 &&
                    !memcmp(janet_unwrap_string(k), "kind", 4) &&
                    janet_checktype(data[i].value, JANET_STRING)) {
                    int32_t len = janet_string_length(janet_unwrap_string(data[i].value));
                    p->has_kind = len > 0 && len <= 128;
                }
                visit(p, k, depth + 1);
                if (visiting(p)) visit(p, data[i].value, depth + 1);
            }
            if (w->len == TAPE) p->cut = 1;
            if (!p->cut) byte(w, '}');
            return;
        }
        default: reject(p, 'U'); return;
    }
}

/* The complete walk charged every occurrence, including dictionary keys
 * and shared tails, at encode's depth or deeper. Each copied tag needs at
 * most nine fixed bytes plus the aggregate text. No optional copy can hit
 * a writer limit or encounter a new type while the GC lock is held. */
_Static_assert(TAPE + JSON_TEXT + 9 * NODES <= CAP, "whole result fits after tape");
static int copy_json(Walk *p, Janet x) {
    if (p->reason || p->not_json) return 0;
    p->w->nodes = 0;
    encode(p->w, x, 0);
    return 1;
}

static void present(Bridge *b, Writer *w, Janet x, Report *out) {
    Results *r = &b->results;
    Walk p = {.w = w, .slots = RESULT_SLOTS, .reason = b->submission ? 0 : 'N'};
    w->len = 2; /* retention and cutoff, followed by the typed prefix */
    visit(&p, x, 0);
    size_t budget = RESULT_BYTES - sizeof(Results) - sizeof(JanetArray) - r->values->capacity * sizeof(Janet);
    if (p.bytes > budget) reject(&p, 'L');
    w->buf[0] = (uint8_t)p.reason;
    w->buf[1] = (uint8_t)p.cut;
    out->tape_len = w->len;
    if (p.reason) return;
    if (b->declarations && !b->pure && p.has_kind) copy_json(&p, x);

    /* Commit only after complete validation. No allocation or guest call
     * between eviction and installing the new value in the rooted array. */
    while (r->count == RESULT_COUNT || r->used + p.bytes > budget) {
        r->used -= r->entries[0].bytes;
        r->count--;
        memmove(r->entries, r->entries + 1, r->count * sizeof(*r->entries));
        memmove(r->values->data, r->values->data + 1, r->count * sizeof(Janet));
        r->values->data[r->count] = janet_wrap_nil();
    }
    r->entries[r->count].id = b->submission;
    r->entries[r->count].bytes = p.bytes;
    r->values->data[r->count++] = x;
    r->used += p.bytes;
}

/* Only bounded string diagnostics and direct keyword fields cross on an
 * uncaught error. A caught error stays intact inside Janet. */
static int diagnostic(Janet x, int cap) {
    return janet_checktype(x, JANET_STRING) && janet_string_length(janet_unwrap_string(x)) <= cap &&
           valid_text(janet_unwrap_string(x));
}

static void failure(Writer *w, Janet x) {
    if (diagnostic(x, 8192)) {
        text(w, 's', janet_unwrap_string(x));
        return;
    }
    const JanetKV *data;
    int32_t count, capacity;
    if (janet_dictionary_view(x, &data, &count, &capacity) && capacity <= 4096) {
        byte(w, '{');
        number(w, 0, 4);
        int fields = 0;
        for (int32_t i = 0; i < capacity; i++) {
            if (!janet_checktype(data[i].key, JANET_KEYWORD)) continue;
            JanetKeyword k = janet_unwrap_keyword(data[i].key);
            int n = janet_string_length(k);
            int name = n == 4 && !memcmp(k, "name", 4);
            if (!name && !(n == 7 && (!memcmp(k, "message", 7) || !memcmp(k, "binding", 7)))) continue;
            if (!diagnostic(data[i].value, name ? 128 : 8192)) continue;
            text(w, 'k', k);
            text(w, 's', janet_unwrap_string(data[i].value));
            fields++;
        }
        if (fields) { w->buf[1] = (uint8_t)fields; return; }
        w->len = 0;
    }
    static const char fallback[] = "Janet evaluation failed";
    byte(w, 's');
    number(w, sizeof(fallback) - 1, 4);
    put(w, fallback, sizeof(fallback) - 1);
}

typedef struct { Janet doc, ref, macro, redef, value, serial; } Fields;
static uint64_t estimate_entry_bytes(JanetTable *entry, const Fields *keys, size_t max_nodes);
static void local_info(Writer *w, JanetTable *entry, const Fields *keys, int inputs, size_t cap) {
    Janet doc = janet_table_rawget(entry, keys->doc);
    if (janet_checktype(doc, JANET_NIL)) byte(w, 'n');
    else {
        byte(w, 's');
        if (janet_checktype(doc, JANET_STRING)) prefix(w, janet_unwrap_string(doc), DOC_BYTES);
        else byte(w, '?');
    }
    if (inputs) { byte(w, '{'); return; } /* Never inspect the input cell. */
    /* Follow only a real one-slot variable/dynamic-definition cell. A plain
     * macro, like a def, uses :value even if it also carries :ref metadata. */
    Janet ref = janet_table_rawget(entry, keys->ref);
    if (janet_checktype(ref, JANET_ARRAY) &&
        (!janet_truthy(janet_table_rawget(entry, keys->macro)) ||
          janet_truthy(janet_table_rawget(entry, keys->redef)))) {
        JanetArray *cell = janet_unwrap_array(ref);
        if (cell->count == 1) sample(w, cell->data[0], cap);
        else byte(w, '?');
    } else sample(w, janet_table_rawget(entry, keys->value), cap);
}

/* janet_table_rawget cannot limit probes. Mirror the pinned janet_maphash
 * and janet_dict_find_shallow for interned symbols only, under the GC lock.
 * A nil/false tombstone continues the chain; only nil/nil ends a miss. */
static int symbol_slot(const JanetTable *layer, JanetSymbol key, const JanetKV **slot) {
    *slot = NULL;
    if (!layer->count) return OK;
    int32_t i = (uint32_t)janet_string_hash(key) & (layer->capacity - 1);
    for (int n = 0; n < 1024; n++) {
        const JanetKV *kv = &layer->data[i];
        if (janet_checktype(kv->key, JANET_SYMBOL) && janet_unwrap_symbol(kv->key) == key) {
            *slot = kv;
            return OK;
        }
        if (janet_checktype(kv->key, JANET_NIL) && janet_checktype(kv->value, JANET_NIL)) return OK;
        if (++i == layer->capacity) i = 0;
    }
    return LIMIT;
}

/* Emit physical layers in precedence order, low to high. The Rust fold
 * resolves shadows without probing every other table once per name. */
static int project_info(Writer *w, Janet sym, JanetTable *entry);
static int discover(Bridge *b, Reader *r, Writer *w, int exact) {
    if (r->n > NAME_BYTES) return LIMIT;
    JanetSymbol key = exact ? janet_symbol(r->p, (int32_t)r->n) : NULL;
    /* Intern once per request, not once per binding. The GC is locked. */
    const Fields keys = {
        janet_ckeywordv("doc"), janet_ckeywordv("ref"), janet_ckeywordv("macro"),
        janet_ckeywordv("redef"), janet_ckeywordv("value"), janet_ckeywordv("serial")
    };
    JanetTable *layers[] = {b->base, b->frozen, b->env->proto, b->env};
    const char owners[] = {'C', 'M', 'H', 'U'};
    size_t slots = 65536, rows = 16384, probes = 1 << 20;
    size_t cap = exact ? EXACT_BYTES : LIST_BYTES;
    for (int i = 0; i < 4; i++) {
        JanetTable *layer = layers[i];
        if (i && layer == layers[i - 1]) continue; /* Absent mount or host layer. */
        const JanetKV *data = layer->data;
        int32_t count = layer->capacity;
        if (exact) {
            if (symbol_slot(layer, key, &data) != OK) return LIMIT;
            if (!data) continue;
            count = 1;
        } else {
            if ((size_t)count > slots) return LIMIT;
            slots -= count;
        }
        for (int32_t j = 0; j < count; j++) {
            Janet sym = data[j].key;
            if (!janet_checktype(sym, JANET_SYMBOL)) continue;
            Janet v = data[j].value;
            if (janet_checktype(v, JANET_NIL)) continue;
            if (!janet_checktype(v, JANET_TABLE)) return FATAL;
            JanetTable *entry = janet_unwrap_table(v);
            JanetSymbol name = janet_unwrap_symbol(sym);
            size_t len = janet_string_length(name);
            /* Reserve one worst-case row, including its tags, lengths and size estimate. */
            if (!rows || len > NAME_BYTES || CAP - w->len < len + DOC_BYTES + cap + 48) return LIMIT;
            rows--;
            size_t cost = owners[i] == 'H' ? 1 : owners[i] == 'U' ? 7 : 5; /* maximum raw keyword lookups */
            if ((size_t)entry->capacity > probes / cost) return LIMIT;
            probes -= cost * entry->capacity;
            size_t tag = w->len;
            text(w, owners[i], name);
            if (owners[i] == 'H') {
                Janet id = janet_table_rawget(entry, keys.serial);
                if (!janet_checkint(id) || janet_unwrap_integer(id) <= 0) return FATAL;
                number(w, janet_unwrap_integer(id), 4);
            } else {
                int inputs = i == 0 && name == janet_unwrap_symbol(b->inputs_key);
                local_info(w, entry, &keys, inputs, cap);
                if (owners[i] == 'U') {
                    number(w, estimate_entry_bytes(entry, &keys, 256), 8);
                    int project = project_info(w, sym, entry);
                    if (project == LIMIT) return LIMIT;
                    if (project) w->buf[tag] = 'P';
                }
            }
        }
    }
    return OK;
}

/* Parse everything before compiling anything: even compilation can change
 * the environment. Drain completed forms promptly since parser_produce
 * shifts all remaining arguments. The parser is a GC-managed abstract and
 * never crosses an unlock; only the forms and active fiber need roots. */
static JanetArray *parse_forms(const uint8_t *source, uint32_t len) {
    JanetParser *p = janet_abstract(&janet_parser_type, sizeof(*p));
    janet_parser_init(p);
    JanetArray *forms = janet_array(8);
    for (size_t i = 0; i <= len; i++) {
        if (i == len) janet_parser_eof(p);
        else janet_parser_consume(p, source[i]);
        if (janet_parser_status(p) == JANET_PARSE_ERROR) janet_panic(janet_parser_error(p));
        while (janet_parser_has_more(p)) {
            if (forms->count == FORMS) janet_panic("too many Janet forms");
            janet_array_push(forms, janet_parser_produce(p));
        }
    }
    if (!forms->count) janet_panic("expected a Janet form");
    return forms;
}

#include "mounts.inc"
#include "modules.inc"

static void prepare(Bridge *b, Reader *r) {
    b->submission = wide(r);
    uint32_t len = word(r);
    b->forms = parse_forms(take(r, len), len);
    janet_gcroot(janet_wrap_array(b->forms));
    b->next_form = 0;

    uint32_t count = word(r);
    if (count > NODES) janet_panic("too many inputs");
    JanetKV *inputs = janet_struct_begin((int32_t)count);
    for (uint32_t i = 0; i < count; i++) {
        Janet key = janet_wrap_string(string(r));
        janet_struct_put(inputs, key, janet_wrap_string(string(r)));
    }
    if (r->n) prepare_projects(b, r);
    b->input_cell->data[0] = janet_wrap_struct(janet_struct_end(inputs));
}

static void compile_next(Bridge *b) {
    Janet form = b->forms->data[b->next_form++];
    if (project_import(b, form)) form = janet_wrap_nil();
    JanetCompileResult cr = janet_compile(form, b->env, janet_cstring("repl"));
    if (cr.status != JANET_COMPILE_OK) janet_panics(cr.error);
    /* Compilation installs top-level definitions, including destructuring.
     * Local bindings are fine, but never let a global hide the fresh cell. */
    if (!janet_checktype(janet_table_rawget(b->env, b->inputs_key), JANET_NIL))
        janet_panic("cannot redefine inputs");
    b->pending = janet_fiber(janet_thunk(cr.funcdef), 64, 0, NULL);
    b->pending->env = b->env;
    janet_gcroot(janet_wrap_fiber(b->pending));
}

static void release_fiber(Bridge *b) {
    if (b->pending) janet_gcunroot(janet_wrap_fiber(b->pending));
    b->pending = NULL;
}

/* Also called on longjmp: no allocation, including on a failed compile. */
static void finish(Bridge *b) {
    b->submission = 0;
    b->return_json = 0;
    release_fiber(b);
    if (b->forms) janet_gcunroot(janet_wrap_array(b->forms));
    b->forms = NULL;
    if (b->projects) janet_gcunroot(janet_wrap_table(b->projects));
    b->projects = NULL;
    b->input_cell->data[0] = janet_wrap_nil();
    janet_table_remove(b->env, b->inputs_key);
}

static int advance(Bridge *b, int op, Reader *r, Writer *w, Report *out, int lock) {
    Janet input = janet_wrap_nil(), value;
    JanetSignal sig = op == DENY ? JANET_SIGNAL_ERROR : JANET_SIGNAL_OK;
    if (op == EVAL || op == EVAL_JSON) {
        b->return_json = op == EVAL_JSON;
        prepare(b, r);
    }
    else {
        input = decode(r, 0);
        if (r->n) janet_panic("trailing input");
    }
    for (;;) {
        if (!b->pending) compile_next(b);
        /* Run unlocked. The fiber stores the input before executing code. */
        janet_gcunlock(lock);
        sig = janet_continue_signal(b->pending, input, &value, sig);
        janet_gclock();
        if (sig != JANET_SIGNAL_OK || b->next_form == b->forms->count) break;
        release_fiber(b);
        input = janet_wrap_nil();
    }
    if (sig == JANET_SIGNAL_YIELD) {
        if (!janet_checktype(value, JANET_TUPLE)) return FATAL;
        JanetTuple pair = janet_unwrap_tuple(value);
        if (janet_tuple_length(pair) != 2 || !janet_checktype(pair[1], JANET_TUPLE)) return FATAL;
        out->serial = janet_getnat(pair, 0);
        encode(w, pair[1], 0);
        return CALL;
    }
    if (sig == JANET_SIGNAL_ERROR) {
        failure(w, value);
        return FAILED;
    }
    if (sig != JANET_SIGNAL_OK) {
        static const char msg[] = "uncaught Janet signal";
        byte(w, 's');
        number(w, sizeof(msg) - 1, 4);
        put(w, msg, sizeof(msg) - 1);
        return FAILED;
    }
    if (b->return_json) {
        w->len = 0;
        w->nodes = 0;
        encode(w, value, 0);
        out->tape_len = 0;
        return COMPLETE;
    }
    present(b, w, value, out);
    return COMPLETE;
}

#include "image.inc"

/* Janet's setjmp target lives entirely inside this call. Only b and out
 * (not modified automatic locals) carry state across longjmp. */
int cant_janet_step(Bridge *b, int op, const uint8_t *data, size_t n,
                    uint8_t *buf, size_t cap, Report *out) {
    if (b != current || n > CAP || cap != CAP + CONSOLE) return FATAL;
    if ((op == START) != !b->base || !!b->pending != (op == RESUME || op == DENY)) return FATAL;
    if (b->phase == BROKEN || (op == MOUNTS && b->phase != FRESH)) return FATAL;
    if (op == COMPUTE && (!b->pure || b->phase != MOUNTED)) return FATAL;
    if (b->pure && op == INSTALL && n) return FATAL;
    /* Fail closed even on a longjmp during setup. Only successful mount
     * installation leaves this VM eligible for a single trusted restore. */
    b->phase = op == START ? FRESH : op == MOUNTS ? BROKEN : SEALED;
    b->printed = 0;
    if (janet_try(&b->trap)) {
        janet_restore(&b->trap);
        int is_eval = op == EVAL || op == EVAL_JSON || op == RESUME || op == DENY;
        if (op == MODULE_EXPORTS) return LIMIT;
        if (is_eval) finish(b);
        if (!is_eval || !janet_checktype(b->trap.payload, JANET_STRING)) return FATAL;
        Writer error = {buf, 0, 0};
        failure(&error, b->trap.payload);
        out->len = error.len;
        out->printed = b->printed;
        memcpy(buf + CAP, b->console, b->printed);
        return FAILED;
    }
    janet_collect();
    int lock = janet_gclock();
    Reader r = {data, n, 0};
    Writer w = {buf, 0, 0};
    int event = OK;
    switch (op) {
        case START: {
            int sandbox = 0;
            if (r.n == 1) {
                uint8_t flag = *take(&r, 1);
                if (flag > 1) janet_panic("invalid start");
                sandbox = flag != 0;
            } else if (r.n) {
                janet_panic("invalid start");
            }
            start(b, sandbox);
            break;
        }
        case INSTALL: install(b, &r); break;
        case MOUNTS: install_mounts(b, &r); b->phase = MOUNTED; break;
        case MODULE_EXPORTS: module_exports(&r, &w); break;
        case SCAN: case EXACT:
            event = discover(b, &r, &w, op == EXACT);
            if (event != OK) w.len = 0;
            break;
        case EVAL: case EVAL_JSON: case RESUME: case DENY: event = advance(b, op, &r, &w, out, lock); break;
        case COMPUTE: event = compute(b, &r, &w, lock); break;
        case BIND: {
            const uint8_t *name = string(&r);
            int32_t name_len = janet_string_length(name);
            if (!name_len || memchr(name, 0, (size_t)name_len)) janet_panic("invalid binding name");
            Janet sym = janet_symbolv(name, name_len);
            if (janet_equals(sym, b->inputs_key)) janet_panic("cannot redefine inputs");
            Janet val = decode(&r, 0);
            if (r.n) janet_panic("trailing input");
            janet_def(b->env, (const char *)name, val, NULL);
            break;
        }
        default: event = FATAL;
    }
    if ((op == EVAL || op == EVAL_JSON || op == RESUME || op == DENY) && event != CALL) finish(b);
    janet_restore(&b->trap); /* also restores the original GC lock */
    out->len = w.len;
    out->printed = b->printed;
    memcpy(buf + CAP, b->console, b->printed);
    return event;
}
