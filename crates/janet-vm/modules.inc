/* Project modules are per-submission source candidates, not mounts. Their
 * exported functions and documentation live in ordinary workspace entries.
 * The candidate table never enters the compiler, a fiber or an image. */
static JanetTuple read_project(Reader *r, Janet *key) {
    *key = janet_wrap_string(string(r));
    Janet fields[3]; /* digest, origin, source */
    for (int i = 0; i < 3; i++) fields[i] = janet_wrap_string(string(r));
    return janet_tuple_n(fields, 3);
}

static void prepare_projects(Bridge *b, Reader *r) {
    if (b->pure) janet_panic("project modules unavailable");
    JanetTable *projects = janet_table(8);
    while (r->n) {
        Janet key;
        JanetTuple item = read_project(r, &key);
        /* Duplicate origins never silently select a winner. */
        Janet value = janet_checktype(janet_table_rawget(projects, key), JANET_NIL)
            ? janet_wrap_tuple(item) : janet_wrap_false();
        janet_table_put(projects, key, value);
    }
    janet_gcroot(janet_wrap_table(projects));
    b->projects = projects;
}

static int project_identifier(Janet x) {
    if (!janet_checktype(x, JANET_SYMBOL)) return 0;
    JanetSymbol s = janet_unwrap_symbol(x);
    int32_t n = janet_string_length(s);
    if (!n || n > 64) return 0;
    for (int32_t i = 0; i < n; i++) {
        uint8_t c = s[i];
        if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_') continue;
        if (i && ((c >= '0' && c <= '9') || c == '-' || c == '?' || c == '!')) continue;
        return 0;
    }
    return 1;
}

/* Discovery stops here. Inspect reader values, not expanded forms. A bracket
 * constructor is data, not a declaration. Reject malformed siblings together. */
static JanetArray *project_forms(JanetString source, Freeze *f) {
    int32_t len = janet_string_length(source);
    if (memchr(source, 0, len)) janet_panic("invalid project source");
    JanetArray *forms = parse_forms(source, len);
    if (forms->count > 128) janet_panic("too many project exports");
    JanetTable *names = janet_table(forms->count);
    for (int32_t i = 0; i < forms->count; i++) {
        Janet form = forms->data[i];
        if (!janet_checktype(form, JANET_TUPLE)) janet_panic("expected defn");
        JanetTuple t = janet_unwrap_tuple(form);
        if (janet_tuple_length(t) < 5 || (janet_tuple_flag(t) & JANET_TUPLE_FLAG_BRACKETCTOR) ||
            !janet_equals(t[0], janet_csymbolv("defn")) || !project_identifier(t[1]) ||
            !janet_checktype(t[2], JANET_STRING) || !janet_checktype(t[3], JANET_TUPLE))
            janet_panic("expected (defn name \"doc\" [parameters] body...)");
        if (janet_truthy(janet_table_rawget(names, t[1]))) janet_panic("duplicate project export");
        janet_table_put(names, t[1], janet_wrap_true());
        JanetString doc = janet_unwrap_string(t[2]);
        int32_t n = janet_string_length(doc);
        if (!n || n > 4096 || !valid_text(doc) || memchr(doc, 0, n) ||
            strspn((const char *)doc, " \n\t\r") == (size_t)n) janet_panic("invalid project doc");
        JanetTuple params = janet_unwrap_tuple(t[3]);
        if (!(janet_tuple_flag(params) & JANET_TUPLE_FLAG_BRACKETCTOR) || janet_tuple_length(params) > 32)
            janet_panic("expected positional parameters");
        for (int32_t j = 0; j < janet_tuple_length(params); j++) {
            if (!project_identifier(params[j])) janet_panic("expected positional parameter");
            for (int32_t k = 0; k < j; k++) {
                if (janet_equals(params[j], params[k])) janet_panic("duplicate parameter");
            }
        }
        frozen_value(f, form, 0);
    }
    return forms;
}

static void project_string(Writer *w, JanetString s) {
    number(w, janet_string_length(s), 4);
    put(w, s, janet_string_length(s));
}

static void project_signature(Writer *w, Janet doc, Janet args) {
    project_string(w, janet_unwrap_string(doc));
    JanetTuple params = janet_unwrap_tuple(args);
    number(w, janet_tuple_length(params), 4);
    for (int32_t i = 0; i < janet_tuple_length(params); i++)
        project_string(w, janet_unwrap_symbol(params[i]));
}

static void module_exports(Reader *r, Writer *w) {
    Janet key;
    JanetTuple item = read_project(r, &key);
    Freeze f = freeze_limits;
    JanetArray *forms = project_forms(janet_unwrap_string(item[2]), &f);
    for (int32_t i = 0; i < forms->count; i++) {
        JanetTuple t = janet_unwrap_tuple(forms->data[i]);
        project_string(w, janet_unwrap_symbol(t[1]));
        project_signature(w, t[2], t[3]);
    }
}

/* Use the actual binding entry as its own metadata key. A new def creates a
 * new entry even when it aliases the same function or copies user attributes.
 * Table identity (including cycles) survives the ordinary workspace image. */
static JanetTuple project_owner(Janet key, JanetTable *entry) {
    Janet meta = janet_table_rawget(entry, janet_wrap_table(entry));
    if (!janet_checktype(meta, JANET_TUPLE)) return NULL;
    JanetTuple t = janet_unwrap_tuple(meta);
    if (janet_tuple_length(t) != 6 || !janet_equals(t[0], key) ||
        !janet_checktype(t[1], JANET_FUNCTION) ||
        !janet_equals(t[1], janet_table_rawget(entry, janet_ckeywordv("value"))) ||
        !janet_checktype(t[2], JANET_STRING) || !janet_checktype(t[3], JANET_STRING) ||
        !janet_checktype(t[4], JANET_STRING) || !janet_checktype(t[5], JANET_TUPLE)) return NULL;
    JanetTuple params = janet_unwrap_tuple(t[5]);
    if (janet_tuple_length(params) > 32) return NULL;
    for (int32_t i = 0; i < janet_tuple_length(params); i++) {
        if (!project_identifier(params[i])) return NULL;
    }
    return t;
}

static int project_info(Writer *w, Janet sym, JanetTable *entry) {
    JanetTuple t = project_owner(sym, entry);
    if (!t) return 0;
    /* Digest, origin, doc, up to 32 positional names and length prefixes. */
    if (CAP - w->len < 8192) return LIMIT;
    project_string(w, janet_unwrap_string(t[2]));
    project_string(w, janet_unwrap_string(t[3]));
    project_signature(w, t[4], t[5]);
    return 1;
}

/* A fixed literal per admitted path. The generated function captures the
 * path, not a serial or a user lookup. Even a saved alias must resolve a
 * currently installed wrapper before yielding to the ordinary call gate. */
static JanetTable *project_env(Bridge *b, Freeze *f) {
    JanetTable *env = data_env(b, f);
    /* The pinned boot.janet let only constructs (do (def ...) ...); it never
     * evaluates an RHS. Install a fresh macro entry here, not in data_env,
     * and don't whitelist the transformer as a runtime function constant. */
    janet_def(env, "let", b->project_let, NULL);
    Janet entry = janet_table_rawget(env, janet_csymbolv("let"));
    janet_table_put(janet_unwrap_table(entry), janet_ckeywordv("macro"), janet_wrap_true());
    JanetTable *tools = b->env->proto;
    if (tools == b->frozen) return env;
    static const uint8_t src[] = "(fn [& args] (apply (resolve path) args))";
    Janet form = parse_forms(src, sizeof(src) - 1)->data[0];
    JanetTable *private = janet_table(4);
    janet_def(private, "apply", janet_resolve_core("apply"), NULL);
    janet_def(private, "resolve", janet_wrap_cfunction(mount_resolve), NULL);
    for (int32_t i = 0; i < tools->capacity; i++) {
        Janet key = tools->data[i].key;
        if (!janet_checktype(key, JANET_SYMBOL)) continue;
        JanetSymbol path = janet_unwrap_symbol(key);
        janet_def(private, "path", janet_stringv(path, janet_string_length(path)), NULL);
        Janet fn = janet_wrap_function(janet_thunk(compile_literal(private, form)));
        primitive(f, env, (const char *)path, fn);
    }
    return env;
}

static void project_declare(Freeze *f, JanetTable *env, JanetTable *next, JanetString stem,
                            JanetTuple item, JanetTuple t) {
    /* Strip the doc and compile (fn name [params] body...), never the defn
     * macro. The only syntax transformer in this private environment is let. */
    int32_t n = janet_tuple_length(t);
    Janet *literal = janet_tuple_begin(n - 1);
    literal[0] = janet_csymbolv("fn");
    literal[1] = t[1];
    memcpy(literal + 2, t + 3, (n - 3) * sizeof(Janet));
    JanetSymbol leaf = janet_unwrap_symbol(t[1]);
    JanetString name = janet_formatc("%s/%s", (const char *)stem, (const char *)leaf);
    JanetCompileResult cr = janet_compile(janet_wrap_tuple(janet_tuple_end(literal)), env, name);
    if (cr.status != JANET_COMPILE_OK)
        janet_panicf("project module %s: %s", (const char *)name, (const char *)cr.error);
    /* Same no-thunk, no-outer-environment invariant as compile_literal. */
    if (cr.funcdef->defs_length != 1 || cr.funcdef->defs[0]->environments_length)
        janet_panicf("invalid project module function %s", (const char *)name);
    JanetFuncDef *d = cr.funcdef->defs[0];
    frozen_def(f, d, 0);
    Janet fn = janet_wrap_function(janet_thunk(d));
    primitive(f, env, (const char *)leaf, fn);

    JanetBuffer *help = janet_buffer(128);
    janet_buffer_push_u8(help, '(');
    janet_buffer_push_string(help, name);
    JanetTuple params = janet_unwrap_tuple(t[3]);
    for (int32_t i = 0; i < janet_tuple_length(params); i++) {
        janet_buffer_push_u8(help, ' ');
        janet_buffer_push_string(help, janet_unwrap_symbol(params[i]));
    }
    janet_buffer_push_cstring(help, ")\n");
    janet_buffer_push_string(help, janet_unwrap_string(t[2]));
    janet_buffer_push_u8(help, 0);
    janet_def(next, (const char *)name, fn, (const char *)help->data);
    Janet key = janet_csymbolv((const char *)name);
    Janet entry = janet_table_rawget(next, key);
    Janet fields[] = {key, fn, item[0], item[1], t[2], t[3]};
    janet_table_put(janet_unwrap_table(entry), entry, janet_wrap_tuple(janet_tuple_n(fields, 6)));
}

/* Check the whole root, not only new exports: reject a partial user rebind,
 * and never let deleting an export on reload delete someone else's value. */
static int project_namespace(Bridge *b, JanetString stem, JanetTuple item, JanetTable *next) {
    int loaded = 0;
    int32_t n = janet_string_length(stem);
    for (JanetTable *layer = b->env; layer; layer = layer->proto) {
        for (int32_t i = 0; i < layer->capacity; i++) {
            JanetKV kv = layer->data[i];
            if (!janet_checktype(kv.key, JANET_SYMBOL)) continue;
            JanetSymbol sym = janet_unwrap_symbol(kv.key);
            if (janet_string_length(sym) < n || memcmp(stem, sym, n) ||
                (janet_string_length(sym) > n && sym[n] != '/')) continue;
            JanetTuple owner = layer == b->env && janet_checktype(kv.value, JANET_TABLE)
                ? project_owner(kv.key, janet_unwrap_table(kv.value)) : NULL;
            if (!owner) janet_panic("project module name already in use");
            loaded = 1;
            if (next) janet_table_remove(next, kv.key);
            else if (!janet_equals(owner[2], item[0]) || !janet_equals(owner[3], item[1]))
                janet_panic("project module changed; use explicit reload");
        }
    }
    return loaded;
}

static int project_import(Bridge *b, Janet form) {
    if (!janet_checktype(form, JANET_TUPLE)) return 0;
    JanetTuple t = janet_unwrap_tuple(form);
    if (janet_tuple_length(t) != 2 || (janet_tuple_flag(t) & JANET_TUPLE_FLAG_BRACKETCTOR) ||
        !janet_checktype(t[1], JANET_SYMBOL)) return 0;
    int reload = janet_equals(t[0], janet_csymbolv("reload"));
    if (!reload && !janet_equals(t[0], janet_csymbolv("import"))) return 0;
    JanetSymbol path = janet_unwrap_symbol(t[1]);
    if (!sym_has_prefix(path, "cant/")) return 0;
    if (!b->projects) janet_panic("project module unavailable");
    JanetString stem = janet_string(path + 5, janet_string_length(path) - 5);
    Janet candidate = janet_table_rawget(b->projects, janet_wrap_string(stem));
    if (janet_checktype(candidate, JANET_BOOLEAN)) janet_panic("ambiguous project module");
    if (!janet_checktype(candidate, JANET_TUPLE)) janet_panic("project module unavailable");
    JanetTuple item = janet_unwrap_tuple(candidate);
    JanetTable *next = reload ? janet_table_clone(b->env) : NULL;
    int loaded = project_namespace(b, stem, item, next);
    if (loaded && !reload) return 1;
    if (!loaded && reload) janet_panic("import project module before reload");
    if (!next) next = janet_table_clone(b->env);
    Freeze f = freeze_limits;
    JanetArray *forms = project_forms(janet_unwrap_string(item[2]), &f);
    JanetTable *env = project_env(b, &f);
    for (int32_t i = 0; i < forms->count; i++)
        project_declare(&f, env, next, stem, item, janet_unwrap_tuple(forms->data[i]));
    /* One publication, only after validation and compilation of every export.
     * No fiber is pending; other entries and captured cells retain identity. */
    janet_gcroot(janet_wrap_table(next));
    janet_gcunroot(janet_wrap_table(b->env));
    b->env = next;
    return 1;
}
