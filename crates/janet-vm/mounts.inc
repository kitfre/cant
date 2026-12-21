/* Private to bridge.c. A mount is a sequence of declarations, not a script.
 * The only macro expansion here is in the constant cant/attempt bootstrap.
 * Installation stays under cant_janet_step's GC lock and trap. */
static Janet mount_resolve(int32_t argc, Janet *argv) {
    if (current->pure) {
        /* A mounted cant/attempt may catch the error, but a one-shot
         * computation still fails even if its final value looks valid. */
        current->attempted_tool = 1;
        janet_panic("tool unavailable");
    }
    janet_fixarity(argc, 1);
    JanetString name = janet_getstring(argv, 0);
    int32_t len = janet_string_length(name);
    Bridge *b = current;
    JanetTable *tools = b->env->proto;
    if (tools == b->frozen || !len || len > NAME_BYTES) janet_panic("tool unavailable");
    /* No prototype walk, user lookup, path normalization or C-string prefix.
     * Return the actual wrapper: the worker still checks its serial on yield. */
    Janet entry = janet_table_rawget(tools, janet_symbolv(name, len));
    if (!janet_checktype(entry, JANET_TABLE)) janet_panic("tool unavailable");
    JanetTable *table = janet_unwrap_table(entry);
    Janet id = janet_table_rawget(table, janet_ckeywordv("serial"));
    Janet fn = janet_table_rawget(table, janet_ckeywordv("value"));
    if (!janet_checkint(id) || janet_unwrap_integer(id) <= 0 || !janet_checktype(fn, JANET_FUNCTION))
        janet_panic("tool unavailable");
    return fn;
}

typedef struct {
    int nodes, slots, instructions;
    JanetTable *trusted;
} Freeze;
static const Freeze freeze_limits = {
    .nodes = NODES, .slots = 1 << 17, .instructions = (1 << 20) / sizeof(uint32_t)
};

/* Charge every occurrence across the set. Reject mutable syntax even under
 * quote and inspect the compiled constants as well, including nested defs.
 * Only previously checked functions and the fixed primitives are leaves. */
static void frozen_value(Freeze *f, Janet x, int depth) {
    if (depth > DEPTH || --f->nodes < 0) janet_panic("mount value limit");
    switch (janet_type(x)) {
        case JANET_NIL: case JANET_BOOLEAN: case JANET_NUMBER:
        case JANET_STRING: case JANET_SYMBOL: case JANET_KEYWORD: return;
        case JANET_ABSTRACT: {
            void *a = janet_unwrap_abstract(x);
            const JanetAbstractType *t = janet_abstract_type(a);
            if (a == janet_unwrap_abstract(current->null) || t == &janet_s64_type || t == &janet_u64_type)
                return;
            break;
        }
        case JANET_FUNCTION: case JANET_CFUNCTION:
            if (janet_truthy(janet_table_rawget(f->trusted, x))) return;
            break;
        case JANET_TUPLE: {
            JanetTuple t = janet_unwrap_tuple(x);
            for (int32_t i = 0; i < janet_tuple_length(t); i++) frozen_value(f, t[i], depth + 1);
            return;
        }
        case JANET_STRUCT: {
            JanetStruct s = janet_unwrap_struct(x);
            int32_t cap = janet_struct_capacity(s);
            if (janet_struct_proto(s) || cap > f->slots) janet_panic("mount dictionary limit");
            f->slots -= cap;
            for (int32_t i = 0; i < cap; i++) {
                if (janet_checktype(s[i].key, JANET_NIL)) continue;
                frozen_value(f, s[i].key, depth + 1);
                frozen_value(f, s[i].value, depth + 1);
            }
            return;
        }
        default: break;
    }
    janet_panic("unsupported mount constant");
}

static void frozen_def(Freeze *f, JanetFuncDef *d, int depth) {
    if (depth > DEPTH || --f->nodes < 0 || d->bytecode_length > f->instructions)
        janet_panic("mount function limit");
    f->instructions -= d->bytecode_length;
    for (int32_t i = 0; i < d->constants_length; i++) frozen_value(f, d->constants[i], depth + 1);
    for (int32_t i = 0; i < d->defs_length; i++) frozen_def(f, d->defs[i], depth + 1);
}

/* Pinned janetc_fn emits one direct child for the outer fn literal. Never
 * run the top-level thunk. janet_thunk requires zero outer environments;
 * nested closures may of course capture their own invocation's locals. */
static JanetFuncDef *compile_literal(JanetTable *env, Janet form) {
    JanetCompileResult cr = janet_compile(form, env, janet_cstring("mount"));
    if (cr.status != JANET_COMPILE_OK || cr.funcdef->defs_length != 1 ||
        cr.funcdef->defs[0]->environments_length) janet_panic("invalid mount function");
    return cr.funcdef->defs[0];
}

static Janet mount_attempt(Bridge *b) {
    static const uint8_t src[] = "(fn [thunk] (protect (thunk)))";
    /* protect expands through let. This environment sees constant source
     * only and is never reused for a declaration. */
    JanetTable *env = janet_table(4);
    static const char *const names[] = {"protect", "let", "=", NULL};
    for (int i = 0; names[i]; i++) {
        Janet key = janet_csymbolv(names[i]);
        janet_table_put(env, key, janet_table_rawget(b->base, key));
    }
    Janet form = parse_forms(src, sizeof(src) - 1)->data[0];
    return janet_wrap_function(janet_thunk(compile_literal(env, form)));
}

static void primitive(Freeze *f, JanetTable *env, const char *name, Janet fn) {
    janet_def(env, name, fn, NULL);
    janet_table_put(f->trusted, fn, janet_wrap_true());
}

/* Exclude impure, I/O, reflection, compiler, macro and host-session helpers
 * from Mode::Pure (mounted preludes and one-shot room views). Only pure
 * JANET_BINDING_DEF functions/cfunctions from b->base are admitted. */
static int pure_excluded(JanetSymbol sym) {
    static const char *const prefixes[] = {
        "os/", "file/", "filewatch/", "net/", "ev/", "ffi/", "module/", "debug/", "bundle/",
        "results/", "eval", "defmacro", "macex", "import", "gc",
        "print", "prin", "eprin", "xprin", "doc",
        NULL
    };
    static const char *const exact[] = {
        "compile", "asm", "disasm",
        "require", "use", "dofile", "slurp", "spit",
        "run-context", "flycheck", "repl", "sandbox", "native",
        "pp", "flush", "eflush", "xflush", "getline",
        "stdin", "stdout", "stderr",
        "protect", "inputs", "cant/null",
        "debugger", "debugger-on-status", "debugger-env", "debug",
        "cli-main", "defglobal", "varglobal", "getproto", "struct/proto-flatten",
        "return", "describe",
        "array/weak", "table/weak", "table/weak-keys", "table/weak-values",
        "all-bindings", "all-dynamics", "env-lookup", "merge-module",
        "bad-compile", "bad-parse", "warn-compile", "maclintf",
        "trace", "untrace", "tracev",
        "math/random", "math/seedrandom",
        NULL
    };
    for (int i = 0; prefixes[i]; i++) {
        if (sym_has_prefix(sym, prefixes[i])) return 1;
    }
    for (int i = 0; exact[i]; i++) {
        if (sym_eq(sym, exact[i])) return 1;
    }
    return 0;
}

static JanetTable *data_env(Bridge *b, Freeze *f) {
    JanetTable *env = janet_table(256); /* no ambient prototype or macro entries */
    f->trusted = janet_table(256);
    for (int32_t i = 0; i < b->base->capacity; i++) {
        Janet key = b->base->data[i].key;
        if (!janet_checktype(key, JANET_SYMBOL)) continue;
        JanetSymbol sym = janet_unwrap_symbol(key);
        if (pure_excluded(sym)) continue;
        Janet fn;
        if (janet_resolve(b->base, sym, &fn) != JANET_BINDING_DEF ||
            !janet_checktypes(fn, JANET_TFLAG_FUNCTION | JANET_TFLAG_CFUNCTION))
            continue;
        primitive(f, env, (const char *)sym, fn);
    }
    Janet peg_grammar = janet_table_rawget(b->base, janet_ckeywordv("peg-grammar"));
    if (janet_checktype(peg_grammar, JANET_TABLE))
        janet_table_put(env, janet_ckeywordv("peg-grammar"), peg_grammar);
    janet_def(env, "cant/null", b->null, NULL);
    return env;
}

static void declare(Bridge *b, Freeze *f, JanetTable *env, JanetArray *all, Janet form) {
    /* Keep in sync with janetc_specials in the pinned compiler. */
    static const char *const special[] = {
        "break", "def", "do", "fn", "if", "quasiquote", "quote", "set", "splice", "unquote",
        "upscope", "var", "while", NULL
    };
    if (all->count > FORMS || !janet_checktype(form, JANET_TUPLE)) janet_panic("expected defn");
    JanetTuple t = janet_unwrap_tuple(form);
    int32_t n = janet_tuple_length(t);
    if (n < 4 || (janet_tuple_flag(t) & JANET_TUPLE_FLAG_BRACKETCTOR) ||
        !janet_equals(t[0], janet_csymbolv("defn")) || !janet_checktype(t[1], JANET_SYMBOL) ||
        !janet_checktype(t[2], JANET_TUPLE) ||
        !(janet_tuple_flag(janet_unwrap_tuple(t[2])) & JANET_TUPLE_FLAG_BRACKETCTOR))
        janet_panic("expected (defn name [parameters] body...)");
    JanetSymbol name = janet_unwrap_symbol(t[1]);
    if (memchr(name, 0, janet_string_length(name)) ||
        !janet_checktype(janet_table_rawget(b->base, t[1]), JANET_NIL) ||
        !janet_checktype(janet_table_rawget(env, t[1]), JANET_NIL)) janet_panic("reserved mount name");
    for (int i = 0; special[i]; i++) {
        if (!janet_cstrcmp(name, special[i])) janet_panic("special mount name");
    }
    frozen_value(f, form, 0);
    Janet *literal = janet_tuple_begin(n);
    literal[0] = janet_csymbolv("fn");
    memcpy(literal + 1, t + 1, (n - 1) * sizeof(Janet));
    JanetFuncDef *d = compile_literal(env, janet_wrap_tuple(janet_tuple_end(literal)));
    frozen_def(f, d, 0);
    Janet fn = janet_wrap_function(janet_thunk(d));
    primitive(f, env, (const char *)name, fn);
    janet_array_push(all, fn);
}

static void install_mounts(Bridge *b, Reader *r) {
    b->pure = word(r) != 0;
    if (b->pure && !b->sandboxed) {
        janet_sandbox(JANET_SANDBOX_ALL);
        b->sandboxed = 1;
    }
    if (!r->n) return; /* the empty set has the legacy registry */
    JanetTable *exports = janet_table(8);
    exports->proto = b->base;
    JanetArray *all = janet_array(8);
    Janet attempt = mount_attempt(b);
    janet_array_push(all, attempt);
    Freeze f = freeze_limits;
    while (r->n) {
        JanetTable *env = data_env(b, &f);
        primitive(&f, env, "cant/resolve", janet_wrap_cfunction(mount_resolve));
        primitive(&f, env, "cant/attempt", attempt);
        uint32_t len = word(r);
        JanetArray *forms = parse_forms(take(r, len), len);
        for (int32_t i = 0; i < forms->count; i++) declare(b, &f, env, all, forms->data[i]);
        uint32_t count = word(r);
        for (uint32_t i = 0; i < count; i++) {
            JanetString name = string(r);
            JanetString doc = string(r);
            JanetSymbol sym = janet_symbol(name, janet_string_length(name));
            Janet fn;
            if (!janet_checktype(janet_table_get(exports, janet_wrap_symbol(sym)), JANET_NIL) ||
                mount_reserved(sym) ||
                janet_resolve(env, sym, &fn) != JANET_BINDING_DEF || !janet_checktype(fn, JANET_FUNCTION))
                janet_panic("invalid mount export");
            janet_def(exports, (const char *)name, fn, (const char *)doc);
        }
    }
    /* Publish only after every declaration and export has passed. The private
     * array also keeps unexported functions alive for identity rebinding. */
    janet_gcroot(janet_wrap_array(all));
    b->declarations = all;
    b->env->proto = b->frozen = exports;
}

/* Compute sees only the data primitives and this set's own validated public
 * declarations. Never chain the compiler or fiber environment to the REPL,
 * the frozen table's ambient prototype, or even the mount-private helpers. */
static JanetTable *compute_env(Bridge *b, Freeze *f) {
    JanetTable *env = data_env(b, f);
    if (b->frozen == b->base) return env;
    for (int32_t i = 0; i < b->frozen->capacity; i++) {
        JanetKV kv = b->frozen->data[i];
        if (janet_checktype(kv.key, JANET_NIL)) continue;
        if (!janet_checktype(kv.key, JANET_SYMBOL) || !janet_checktype(kv.value, JANET_TABLE))
            janet_panic("invalid frozen binding");
        Janet fn = janet_table_rawget(janet_unwrap_table(kv.value), janet_ckeywordv("value"));
        if (!janet_checktype(fn, JANET_FUNCTION)) janet_panic("invalid frozen function");
        primitive(f, env, (const char *)janet_unwrap_symbol(kv.key), fn);
    }
    return env;
}

static int unary_literal(Janet form) {
    if (!janet_checktype(form, JANET_TUPLE)) return 0;
    JanetTuple t = janet_unwrap_tuple(form);
    if (janet_tuple_length(t) < 3 || (janet_tuple_flag(t) & JANET_TUPLE_FLAG_BRACKETCTOR) ||
        !janet_equals(t[0], janet_csymbolv("fn")) || !janet_checktype(t[1], JANET_TUPLE)) return 0;
    JanetTuple params = janet_unwrap_tuple(t[1]);
    return (janet_tuple_flag(params) & JANET_TUPLE_FLAG_BRACKETCTOR) &&
           janet_tuple_length(params) == 1 && janet_checktype(params[0], JANET_SYMBOL) &&
           janet_string_length(janet_unwrap_symbol(params[0])) > 0 &&
           janet_unwrap_symbol(params[0])[0] != '&';
}

static int compute(Bridge *b, Reader *r, Writer *w, int lock) {
    uint32_t len = word(r);
    JanetArray *forms = parse_forms(take(r, len), len);
    if (forms->count != 1 || !unary_literal(forms->data[0])) return FATAL;
    Freeze f = freeze_limits;
    JanetTable *env = compute_env(b, &f);
    frozen_value(&f, forms->data[0], 0);
    JanetFuncDef *d = compile_literal(env, forms->data[0]);
    if (d->arity != 1 || d->min_arity != 1 || d->max_arity != 1) return FATAL;
    frozen_def(&f, d, 0);
    Janet state = decode(r, 0), value;
    if (r->n || !janet_checktype(state, JANET_STRUCT)) return FATAL;

    /* The rooted fiber owns the compiled closure, state argument and env
     * across the only unlock. finish() releases it on every exit, including
     * a trapped panic. No yield or error is ever a resumable host request. */
    b->pending = janet_fiber(janet_thunk(d), 64, 1, &state);
    if (!b->pending) return FATAL;
    b->pending->env = env;
    janet_gcroot(janet_wrap_fiber(b->pending));
    janet_gcunlock(lock);
    JanetSignal sig = janet_continue(b->pending, janet_wrap_nil(), &value);
    janet_gclock();
    if (sig != JANET_SIGNAL_OK || b->attempted_tool || b->printed) return FATAL;
    Walk p = {.w = w, .slots = RESULT_SLOTS, .cut = 1}; /* no tape or retention */
    visit(&p, value, 0);
    return copy_json(&p, value) ? OK : FATAL;
}
