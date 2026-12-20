/* All Janet values, roots and signal handlers live on this side of the ABI.
 * No call into Rust, including while a fiber is suspended for a host call. */
#include "janet.h"
#include <math.h>

#if JANET_VERSION_MAJOR != 1 || JANET_VERSION_MINOR != 43 || JANET_VERSION_PATCH != 1
#error "expected Janet 1.43.1"
#endif
#if defined(JANET_SINGLE_THREADED) || !defined(JANET_INT_TYPES)
#error "need the release TLS and integer support"
#endif

/* Keep these declarations in sync with src/lib.rs. */
enum { CAP = 2097152, CONSOLE = 65536, DEPTH = 64, NODES = 65536, FORMS = 4096 };
enum Op { START, INSTALL, SCAN, EXACT, EVAL, RESUME, DENY };
enum Event { FATAL = -1, OK, COMPLETE, CALL, FAILED, LIMIT };
typedef struct { size_t len, printed; uint32_t serial; } Report;

typedef struct {
    JanetTryState trap;
    JanetTable *base, *env;
    JanetFunction *factory;
    JanetFiber *pending;
    JanetArray *forms, *input_cell;
    int32_t next_form;
    Janet null, inputs_key;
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

static void start(Bridge *b) {
    janet_sandbox(JANET_SANDBOX_ALL);
    JanetTable *core = janet_core_env(NULL);
    /* janet/config-bits describes the boot image producer, not this target
     * (pointer shifts can differ on ARM64). Any future snapshot ABI must
     * use the target's JANET_CURRENT_CONFIG_BITS instead. */
    if (!core_is("janet/version", JANET_VERSION) || !core_is("janet/build", "b80a5a9"))
        janet_panic("Janet release mismatch");

    b->base = janet_table(16); /* deliberately not a child of core */
    janet_gcroot(janet_wrap_table(b->base));
    /* Native doc falls back to module/find on a miss. Give it no paths to
     * probe, so an unknown or retired symbol prints normal missing help. */
    janet_table_put(b->base, janet_ckeywordv("module-paths"), janet_wrap_tuple(janet_tuple_n(NULL, 0)));
    const char *allow[] = {
        "doc", "print", "error", "protect", "defn", "let", "->", "->>", "when", "unless",
        "cond", "case", "and", "or", "each", "eachp", "for", "loop",
        /* loop emits as-macro with literal transformers for :let, :when,
         * :unless and :repeat. It applies that literal, not an evaluator. */
        "as-macro",
        "+", "-", "*", "/", "=", "not=", "<", "<=", ">", ">=", "not", "int/s64", "int/u64",
        "nil?", "empty?", "type", "length", "get", "get-in", "has-key?", "put", "keys",
        "values", "pairs", "first", "last", "slice", "range", "map", "filter", "reduce",
        "partial", "identity", "apply", "array/push", "freeze", "thaw-keep-keys",
        "string", "string/split", "string/join", "string/trim", "string/has-prefix?",
        "string/has-suffix?", "string/find", "string/replace-all", NULL
    };
    for (int i = 0; allow[i]; i++) {
        Janet key = janet_csymbolv(allow[i]);
        Janet entry = janet_table_rawget(core, key);
        if (janet_checktype(entry, JANET_NIL)) janet_panic("missing Janet core entry");
        janet_table_put(b->base, key, entry);
    }
    b->null = janet_wrap_abstract(janet_abstract(&null_type, 1));
    janet_def(b->base, "cant/null", b->null, "Explicit JSON null, distinct from nil.");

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
    b->env->proto = b->base;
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
#define SAFE_MAX INT64_C(9007199254740991)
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

/* Replace just the catalog layer. On any failure keep the old prototype;
 * the runner must never retain its authority or reuse a retired serial. */
static void install(Bridge *b, Reader *r) {
    JanetTable *bindings = janet_table(8);
    bindings->proto = b->base;
    while (r->n) {
        Janet id = janet_wrap_integer((int32_t)word(r)), fn;
        JanetString name = string(r);
        JanetString doc = string(r);
        Janet key = janet_csymbolv((const char *)name);
        if (!janet_checktype(janet_table_get(bindings, key), JANET_NIL)) janet_panic("reserved name");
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
static void key(Writer *w, Janet x) {
    if (janet_checktype(x, JANET_STRING)) text(w, 's', janet_unwrap_string(x));
    else if (janet_checktype(x, JANET_KEYWORD)) text(w, 'k', janet_unwrap_keyword(x));
    else janet_panic("expected string or keyword key");
}
static void encode(Writer *w, Janet x, int depth, int display) {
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
            for (int32_t i = 0; i < count; i++) encode(w, items[i], depth + 1, display);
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
                encode(w, pairs[i].value, depth + 1, display);
            }
            return;
        }
        default: break;
    }
    if (!display) janet_panic("non-data argument");
    text(w, 'o', janet_formatc("<%t>", x));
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

typedef struct { Janet doc, ref, macro, redef, value, serial; } Fields;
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
static int discover(Bridge *b, Reader *r, Writer *w, int exact) {
    if (r->n > NAME_BYTES) return LIMIT;
    JanetSymbol key = exact ? janet_symbol(r->p, (int32_t)r->n) : NULL;
    /* Intern once per request, not once per binding. The GC is locked. */
    const Fields keys = {
        janet_ckeywordv("doc"), janet_ckeywordv("ref"), janet_ckeywordv("macro"),
        janet_ckeywordv("redef"), janet_ckeywordv("value"), janet_ckeywordv("serial")
    };
    JanetTable *layers[] = {b->base, b->env->proto, b->env};
    const char owners[] = {'C', 'H', 'U'};
    size_t slots = 65536, rows = 16384, probes = 1 << 20;
    size_t cap = exact ? EXACT_BYTES : LIST_BYTES;
    for (int i = 0; i < 3; i++) {
        JanetTable *layer = layers[i];
        if (i == 1 && layer == b->base) continue; /* No host layer installed. */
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
            /* Reserve one worst-case row, including its tags and lengths. */
            if (!rows || len > NAME_BYTES || CAP - w->len < len + DOC_BYTES + cap + 32) return LIMIT;
            rows--;
            size_t cost = i == 1 ? 1 : 5; /* maximum raw keyword lookups */
            if ((size_t)entry->capacity > probes / cost) return LIMIT;
            probes -= cost * entry->capacity;
            text(w, owners[i], name);
            if (i == 1) {
                Janet id = janet_table_rawget(entry, keys.serial);
                if (!janet_checkint(id) || janet_unwrap_integer(id) <= 0) return FATAL;
                number(w, janet_unwrap_integer(id), 4);
            } else {
                int inputs = i == 0 && name == janet_unwrap_symbol(b->inputs_key);
                local_info(w, entry, &keys, inputs, cap);
            }
        }
    }
    return OK;
}

/* Parse everything before compiling anything: even compilation can change
 * the environment. Drain completed forms promptly since parser_produce
 * shifts all remaining arguments. The parser is a GC-managed abstract and
 * never crosses an unlock; only the forms and active fiber need roots. */
static void prepare(Bridge *b, Reader *r) {
    uint32_t len = word(r);
    const uint8_t *source = take(r, len);
    JanetParser *p = janet_abstract(&janet_parser_type, sizeof(*p));
    janet_parser_init(p);
    b->forms = janet_array(8);
    janet_gcroot(janet_wrap_array(b->forms));
    b->next_form = 0;
    for (size_t i = 0; i <= len; i++) {
        if (i == len) janet_parser_eof(p);
        else janet_parser_consume(p, source[i]);
        if (janet_parser_status(p) == JANET_PARSE_ERROR) janet_panic(janet_parser_error(p));
        while (janet_parser_has_more(p)) {
            if (b->forms->count == FORMS) janet_panic("too many Janet forms");
            janet_array_push(b->forms, janet_parser_produce(p));
        }
    }
    if (!b->forms->count) janet_panic("expected a Janet form");

    uint32_t count = word(r);
    if (count > NODES) janet_panic("too many inputs");
    JanetKV *inputs = janet_struct_begin((int32_t)count);
    for (uint32_t i = 0; i < count; i++) {
        Janet key = janet_wrap_string(string(r));
        janet_struct_put(inputs, key, janet_wrap_string(string(r)));
    }
    if (r->n) janet_panic("trailing input");
    b->input_cell->data[0] = janet_wrap_struct(janet_struct_end(inputs));
}

static void compile_next(Bridge *b) {
    Janet form = b->forms->data[b->next_form++];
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
    release_fiber(b);
    if (b->forms) janet_gcunroot(janet_wrap_array(b->forms));
    b->forms = NULL;
    b->input_cell->data[0] = janet_wrap_nil();
    janet_table_remove(b->env, b->inputs_key);
}

static int advance(Bridge *b, int op, Reader *r, Writer *w, Report *out, int lock) {
    Janet input = janet_wrap_nil(), value;
    JanetSignal sig = op == DENY ? JANET_SIGNAL_ERROR : JANET_SIGNAL_OK;
    if (op == EVAL) prepare(b, r);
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
        encode(w, pair[1], 0, 0);
        return CALL;
    }
    if (sig != JANET_SIGNAL_OK && sig != JANET_SIGNAL_ERROR) return FATAL;
    encode(w, value, 0, 1);
    return sig == JANET_SIGNAL_OK ? COMPLETE : FAILED;
}

/* Janet's setjmp target lives entirely inside this call. Only b and out
 * (not modified automatic locals) carry state across longjmp. */
int cant_janet_step(Bridge *b, int op, const uint8_t *data, size_t n,
                    uint8_t *buf, size_t cap, Report *out) {
    if (b != current || n > CAP || cap != CAP + CONSOLE) return FATAL;
    if ((op == START) != !b->base || !!b->pending != (op == RESUME || op == DENY)) return FATAL;
    b->printed = 0;
    if (janet_try(&b->trap)) {
        janet_restore(&b->trap);
        if (op >= EVAL) finish(b);
        if (op < EVAL || !janet_checktype(b->trap.payload, JANET_STRING)) return FATAL;
        JanetString message = janet_unwrap_string(b->trap.payload);
        if (janet_string_length(message) > CAP - 5) return FATAL;
        Writer failure = {buf, 0, 0};
        text(&failure, 's', message);
        out->len = failure.len;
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
        case START: start(b); break;
        case INSTALL: install(b, &r); break;
        case SCAN: case EXACT:
            event = discover(b, &r, &w, op == EXACT);
            if (event != OK) w.len = 0;
            break;
        case EVAL: case RESUME: case DENY: event = advance(b, op, &r, &w, out, lock); break;
        default: event = FATAL;
    }
    if (op >= EVAL && event != CALL) finish(b);
    janet_restore(&b->trap); /* also restores the original GC lock */
    out->len = w.len;
    out->printed = b->printed;
    memcpy(buf + CAP, b->console, b->printed);
    return event;
}
