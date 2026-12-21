/* Private to bridge.c. Images are trusted, same-executable Janet bytecode,
 * never a public data format. Keep the graph policy and registry in the ABI
 * digest. All operations here run under the bridge's try frame and GC lock. */
uint32_t cant_janet_config_bits(void) {
    return JANET_CURRENT_CONFIG_BITS;
}

enum { IMAGE_BYTES = 1 << 20, IMAGE_SLOTS = 1 << 17 };
enum Mark { NEW, VISITED, BLOCKED };
/* Slot zero is the root. Nonzero indices fit in a single child link. */
_Static_assert(NODES == UINT16_MAX + 1 && sizeof(uintptr_t) <= 8, "image trie bounds");
typedef struct {
    const void *object;
    enum Mark mark;
    uint16_t child[16];
} ImageSlot;
typedef struct {
    enum { IMAGE_VALUE, IMAGE_DEF, IMAGE_ENV } kind;
    int depth;
    union { Janet value; JanetFuncDef *def; JanetFuncEnv *env; };
} ImageStep;
typedef struct {
    Bridge *vm;
    JanetTable *forward, *reverse;
    ImageSlot *seen;
    ImageStep *queue;
    size_t used, queued, nodes, slots, bytes, defs, envs;
} Graph;

/* A missing registry token decodes to nil in Janet 1.43.1. Check the entire
 * fixed set in both directions before decoding. First name wins for aliases;
 * never register a tool, user binding, live parent or ambient core table. */
static int register_identity(Graph *g, Janet name, Janet value) {
    Janet canonical = janet_table_rawget(g->reverse, value);
    if (janet_checktype(canonical, JANET_NIL)) {
        janet_table_put(g->reverse, value, name);
        canonical = name;
    }
    janet_table_put(g->forward, name, value);
    return janet_equals(janet_table_rawget(g->forward, canonical), value) &&
           janet_equals(janet_table_rawget(g->reverse, value), canonical);
}

static int sym_cmp(const void *a, const void *b) {
    JanetSymbol sa = *(const JanetSymbol *)a;
    JanetSymbol sb = *(const JanetSymbol *)b;
    int32_t la = janet_string_length(sa), lb = janet_string_length(sb);
    int32_t min = la < lb ? la : lb;
    int cmp = memcmp(sa, sb, (size_t)min);
    if (cmp) return cmp;
    return la < lb ? -1 : la > lb ? 1 : 0;
}

static int image_registry(Graph *g) {
    Bridge *b = g->vm;
    g->forward = janet_table(1024);
    g->reverse = janet_table(1024);
    /* Register every function/cfunction in b->base (core + Cant helpers) in
     * deterministic sorted symbol order so alias canonicalization never
     * depends on hash-table layout across runs. */
    JanetSymbol *syms = janet_smalloc((size_t)(b->base->count + 1) * sizeof(*syms));
    size_t count = 0;
    for (int32_t i = 0; i < b->base->capacity; i++) {
        Janet key = b->base->data[i].key;
        if (!janet_checktype(key, JANET_SYMBOL)) continue;
        JanetSymbol sym = janet_unwrap_symbol(key);
        Janet fn;
        if (janet_resolve(b->base, sym, &fn) == JANET_BINDING_NONE ||
            !janet_checktypes(fn, JANET_TFLAG_FUNCTION | JANET_TFLAG_CFUNCTION)) continue;
        syms[count++] = sym;
    }
    qsort(syms, count, sizeof(*syms), sym_cmp);
    for (size_t i = 0; i < count; i++) {
        Janet fn;
        if (janet_resolve(b->base, syms[i], &fn) == JANET_BINDING_NONE ||
            !register_identity(g, janet_wrap_symbol(syms[i]), fn)) {
            janet_sfree(syms);
            return 0;
        }
    }
    janet_sfree(syms);
    /* Private core literals emitted by the tool factory or core macros (e.g.
     * protect, try, defer, prompt); they are NOT added to the guest env. */
    static const char *const literals[] = {
        "yield", "fiber/new", "resume", "fiber/status", "propagate", "signal", "cancel",
        "fiber/current", "fiber/getenv", "fiber/setenv", "fiber/last-value",
        "dyn", "setdyn", "curenv", NULL
    };
    JanetTable *core = janet_core_env(NULL);
    for (const char *const *s = literals; *s; s++) {
        Janet key = janet_csymbolv(*s), fn;
        if (janet_resolve(core, janet_unwrap_symbol(key), &fn) == JANET_BINDING_NONE ||
            !janet_checktypes(fn, JANET_TFLAG_FUNCTION | JANET_TFLAG_CFUNCTION) ||
            !register_identity(g, key, fn)) return 0;
    }
    /* The parent establishes the exact ordered set before decode. Use a
     * private ordinal namespace, not export names: even unexported helpers,
     * cant/attempt (slot zero) and the resolver can escape as values. */
    if (b->declarations) {
        if (!register_identity(g, janet_csymbolv("#mount/resolve"), janet_wrap_cfunction(mount_resolve)))
            return 0;
        for (int32_t i = 0; i < b->declarations->count; i++) {
            JanetString token = janet_formatc("#mount/%d", i);
            Janet key = janet_symbolv(token, janet_string_length(token));
            if (!register_identity(g, key, b->declarations->data[i])) return 0;
        }
    }
    /* Dynamic references in compiled functions point to the cell, whereas
     * an explicitly saved input value is ordinary user data. */
    return register_identity(g, b->inputs_key, janet_wrap_array(b->input_cell)) &&
           register_identity(g, janet_csymbolv("cant/null"), b->null) &&
           janet_get_abstract_type(janet_csymbolv("core/s64")) == &janet_s64_type &&
           janet_get_abstract_type(janet_csymbolv("core/u64")) == &janet_u64_type;
}

/* Identity only, never guest hashing/equality. Each descent consumes four
 * pointer bits. With at most one lookup per charged visit (including blocked
 * identities), even a completely different heap needs at most 16 * NODES
 * probes. A collision budget tied to save addresses could fail on adoption. */
static ImageSlot *image_slot(Graph *g, const void *object) {
    ImageSlot *slot = g->seen;
    uintptr_t bits = (uintptr_t)object;
    for (size_t i = 0; i < 2 * sizeof(bits); i++, bits >>= 4) {
        uint16_t *link = &slot->child[bits & 15];
        if (!*link) {
            if (g->used == NODES - 1) return NULL;
            *link = (uint16_t)++g->used;
            g->seen[*link].object = object;
        }
        slot = &g->seen[*link];
        if (slot->object == object) return slot;
    }
    return NULL;
}

#define IMAGE_CHECK(expr) do { int status_ = (expr); if (status_ != OK) return status_; } while (0)

static int image_block(Graph *g, const void *object) {
    if (!g->nodes) return LIMIT;
    g->nodes--;
    ImageSlot *slot = image_slot(g, object);
    if (!slot) return LIMIT;
    slot->mark = BLOCKED;
    return OK;
}

static int image_block_layer(Graph *g, JanetTable *layer) {
    IMAGE_CHECK(image_block(g, layer));
    if ((size_t)layer->capacity > g->slots) return LIMIT;
    g->slots -= layer->capacity;
    for (int32_t i = 0; i < layer->capacity; i++) {
        Janet x = layer->data[i].value;
        if (janet_checktype(x, JANET_TABLE)) IMAGE_CHECK(image_block(g, janet_unwrap_table(x)));
    }
    return OK;
}

static int spend(Graph *g, size_t count, size_t width) {
    if (count > g->bytes / width) return LIMIT;
    g->bytes -= count * width;
    return OK;
}

static int check_value(Graph *g, Janet x, int depth);
static int check_def(Graph *g, JanetFuncDef *d, int depth);
static int check_env(Graph *g, JanetFuncEnv *env, int depth);

static int image_expand(Graph *g, ImageStep step) {
    switch (step.kind) {
        case IMAGE_VALUE: return check_value(g, step.value, step.depth);
        case IMAGE_DEF: return check_def(g, step.def, step.depth);
        case IMAGE_ENV: return check_env(g, step.env, step.depth);
    }
    return FATAL;
}

/* Save follows the exact recursive marshal order, bounding native descent.
 * Tables can rehash on decode. For adoption use FIFO instead: first expansion
 * is via a shortest path, no deeper than the one checked on save. Every edge
 * (including function -> env -> value) advances one level. Charge even aliases
 * before enqueueing, so cycles cannot grow the queue beyond NODES. */
static int image_visit(Graph *g, ImageStep step) {
    if (step.depth > DEPTH || !g->nodes) return LIMIT;
    g->nodes--;
    if (!g->queue) return image_expand(g, step);
    g->queue[g->queued++] = step;
    return OK;
}

static int image_value(Graph *g, Janet x, int depth) {
    return image_visit(g, (ImageStep){.kind = IMAGE_VALUE, .depth = depth, .value = x});
}

static int image_def(Graph *g, JanetFuncDef *d, int depth) {
    return image_visit(g, (ImageStep){.kind = IMAGE_DEF, .depth = depth, .def = d});
}

/* Match marshal_one_def's children. Funcdefs cannot be referenced until
 * complete on decode. The pinned marshaler searches defs/envs linearly. */
static int check_def(Graph *g, JanetFuncDef *d, int depth) {
    ImageSlot *slot = image_slot(g, d);
    if (!slot) return LIMIT;
    if (slot->mark == VISITED) return OK;
    if (!g->defs) return LIMIT;
    if (slot->mark == BLOCKED || d->environments_length > 255) return UNSUPPORTED;
    slot->mark = g->queue ? VISITED : BLOCKED;
    g->defs--;
    IMAGE_CHECK(spend(g, 1, sizeof(*d)));
    IMAGE_CHECK(spend(g, d->bytecode_length, sizeof(uint32_t)));
    if (d->sourcemap) IMAGE_CHECK(spend(g, d->bytecode_length, sizeof(JanetSourceMapping)));
    if (d->closure_bitset) IMAGE_CHECK(spend(g, ((size_t)d->slotcount + 31) / 32, sizeof(uint32_t)));
    IMAGE_CHECK(spend(g, d->environments_length, sizeof(int32_t)));
    IMAGE_CHECK(spend(g, d->defs_length, sizeof(JanetFuncDef *)));
    IMAGE_CHECK(spend(g, d->symbolmap_length, sizeof(JanetSymbolMap)));
    if (d->name) IMAGE_CHECK(image_value(g, janet_wrap_string(d->name), depth + 1));
    if (d->source) IMAGE_CHECK(image_value(g, janet_wrap_string(d->source), depth + 1));
    for (int32_t i = 0; i < d->constants_length; i++)
        IMAGE_CHECK(image_value(g, d->constants[i], depth + 1));
    for (int32_t i = 0; i < d->symbolmap_length; i++)
        IMAGE_CHECK(image_value(g, janet_wrap_symbol(d->symbolmap[i].symbol), depth + 1));
    for (int32_t i = 0; i < d->defs_length; i++)
        IMAGE_CHECK(image_def(g, d->defs[i], depth + 1));
    slot->mark = VISITED;
    return OK;
}

static int image_function(Graph *g, JanetFunction *fn, int depth) {
    IMAGE_CHECK(image_def(g, fn->def, depth + 1));
    IMAGE_CHECK(spend(g, 1, sizeof(*fn)));
    /* The pinned decoder reserves sizeof(JanetFuncEnv), not pointer
     * size, per reference in the function's trailing array. */
    IMAGE_CHECK(spend(g, fn->def->environments_length, sizeof(JanetFuncEnv)));
    for (int32_t i = 0; i < fn->def->environments_length; i++) {
        ImageStep step = {.kind = IMAGE_ENV, .depth = depth + 1, .env = fn->envs[i]};
        IMAGE_CHECK(image_visit(g, step));
    }
    return OK;
}

static int check_env(Graph *g, JanetFuncEnv *env, int depth) {
    ImageSlot *slot = image_slot(g, env);
    if (!slot) return LIMIT;
    if (slot->mark == VISITED) return OK;
    if (!g->envs) return LIMIT;
    g->envs--;
    /* The GC preceding this operation detached finished fibers. Never
     * follow an on-stack environment into a fiber or its ambient env. */
    if (env->offset || env->length <= 0) return UNSUPPORTED;
    IMAGE_CHECK(spend(g, 1, sizeof(*env)));
    slot->mark = VISITED;
    for (int32_t j = 0; j < env->length; j++)
        IMAGE_CHECK(image_value(g, env->as.values[j], depth + 1));
    return OK;
}

static int image_dictionary(Graph *g, Janet x, int depth) {
    const JanetKV *data;
    int32_t count, capacity;
    if (!janet_dictionary_view(x, &data, &count, &capacity)) return FATAL;
    if ((size_t)capacity > g->slots || (size_t)count > (size_t)capacity) return LIMIT;
    /* Reserve the larger of physical scan and decoded backing. Pinned
     * janet_table(len) + puts rounds up to a power of two at half load;
     * janet_struct_begin(len) rounds strictly above twice the count. */
    size_t minimum = 2 * (size_t)count + janet_checktype(x, JANET_STRUCT);
    size_t charged = 1;
    while (charged < minimum) charged *= 2;
    if (charged < (size_t)capacity) charged = capacity;
    if (charged > g->slots) return LIMIT;
    g->slots -= charged;
    IMAGE_CHECK(spend(g, charged, sizeof(JanetKV)));
    for (int32_t i = 0; i < capacity; i++) {
        Janet key = data[i].key, value = data[i].value;
        if (janet_checktype(key, JANET_NIL)) continue;
        if (!depth && (!janet_checktype(key, JANET_SYMBOL) || !janet_checktype(value, JANET_TABLE) ||
                       janet_unwrap_symbol(key) == janet_unwrap_symbol(g->vm->inputs_key)))
            return UNSUPPORTED;
        IMAGE_CHECK(image_value(g, key, depth + 1));
        IMAGE_CHECK(image_value(g, value, depth + 1));
    }
    return OK;
}

static int check_value(Graph *g, Janet x, int depth) {
    IMAGE_CHECK(spend(g, 1, sizeof(Janet)));
    Bridge *b = g->vm;
    const void *object;
    switch (janet_type(x)) {
        case JANET_NIL: case JANET_BOOLEAN: return OK;
        case JANET_NUMBER: {
            /* marshal_one would silently change -0.0 to integer zero. */
            double n = janet_unwrap_number(x);
            return isfinite(n) && (n || !signbit(n)) ? OK : UNSUPPORTED;
        }
        case JANET_STRING: case JANET_SYMBOL: case JANET_KEYWORD:
            IMAGE_CHECK(spend(g, 1, sizeof(JanetStringHead) + 1));
            return spend(g, janet_string_length(janet_unwrap_string(x)), 1);
        case JANET_ABSTRACT: {
            void *a = janet_unwrap_abstract(x);
            const JanetAbstractType *t = janet_abstract_type(a);
            if (a == janet_unwrap_abstract(b->null)) return OK;
            IMAGE_CHECK(spend(g, 1, sizeof(JanetAbstractHead) + sizeof(uint64_t)));
            return (t == &janet_s64_type || t == &janet_u64_type) &&
                   janet_abstract_size(a) == sizeof(uint64_t) ? OK : UNSUPPORTED;
        }
        case JANET_FUNCTION: case JANET_CFUNCTION:
            if (janet_checktype(janet_table_rawget(g->reverse, x), JANET_SYMBOL)) return OK;
            if (janet_checktype(x, JANET_CFUNCTION)) return UNSUPPORTED;
            object = janet_unwrap_function(x);
            break;
        case JANET_ARRAY: {
            JanetArray *a = janet_unwrap_array(x);
            if (a == b->input_cell) return OK;
            /* Pinned Janet's low GC byte distinguishes weak containers. */
            if ((a->gc.flags ^ b->input_cell->gc.flags) & 0xff) return UNSUPPORTED;
            object = a;
            break;
        }
        case JANET_TABLE: {
            JanetTable *t = janet_unwrap_table(x);
            if (t->proto || ((t->gc.flags ^ b->env->gc.flags) & 0xff)) return UNSUPPORTED;
            object = t;
            break;
        }
        case JANET_STRUCT:
            object = janet_unwrap_struct(x);
            if (janet_struct_proto(janet_unwrap_struct(x))) return UNSUPPORTED;
            break;
        case JANET_TUPLE: object = janet_unwrap_tuple(x); break;
        case JANET_BUFFER: {
            JanetBuffer *buffer = janet_unwrap_buffer(x);
            if (buffer->gc.flags & JANET_BUFFER_FLAG_NO_REALLOC) return UNSUPPORTED;
            IMAGE_CHECK(spend(g, 1, sizeof(JanetBuffer)));
            /* janet_buffer(len) has a minimum capacity of four. */
            return spend(g, buffer->capacity < 4 ? 4 : buffer->capacity, 1);
        }
        default: return UNSUPPORTED;
    }
    ImageSlot *slot = image_slot(g, object);
    if (!slot) return LIMIT;
    if (slot->mark == VISITED) return OK;
    if (slot->mark == BLOCKED) return UNSUPPORTED;
    /* Janet memoizes tuples/structs only AFTER their children. Bound even
     * a shared immutable DAG by charging every expansion, and refuse an
     * open immutable backedge rather than duplicating it. On adoption the
     * table order may differ; check each decoded object once by identity. */
    int immutable = janet_checktypes(x, JANET_TFLAG_TUPLE | JANET_TFLAG_STRUCT);
    slot->mark = immutable && !g->queue ? BLOCKED : VISITED;
    if (janet_checktype(x, JANET_FUNCTION)) return image_function(g, janet_unwrap_function(x), depth);
    if (janet_checktypes(x, JANET_TFLAG_INDEXED)) {
        const Janet *items;
        int32_t count;
        janet_indexed_view(x, &items, &count);
        IMAGE_CHECK(spend(g, 1, immutable ? sizeof(JanetTupleHead) : sizeof(JanetArray)));
        if (!immutable) IMAGE_CHECK(spend(g, janet_unwrap_array(x)->capacity, sizeof(Janet)));
        for (int32_t i = 0; i < count; i++) IMAGE_CHECK(image_value(g, items[i], depth + 1));
    } else {
        IMAGE_CHECK(spend(g, 1, immutable ? sizeof(JanetStructHead) : sizeof(JanetTable)));
        IMAGE_CHECK(image_dictionary(g, x, depth));
    }
    if (immutable && !g->queue) slot->mark = NEW;
    return OK;
}

static int image_graph(Graph *g, Janet root) {
    Bridge *b = g->vm;
    g->seen = janet_scalloc(NODES, sizeof(ImageSlot));
    IMAGE_CHECK(image_block(g, b->env));
    IMAGE_CHECK(image_block(g, janet_core_env(NULL)));
    IMAGE_CHECK(image_block(g, b->factory));
    IMAGE_CHECK(image_block(g, b->results.values));
    IMAGE_CHECK(image_block_layer(g, b->base));
    if (b->declarations) {
        IMAGE_CHECK(image_block(g, b->declarations));
        IMAGE_CHECK(image_block_layer(g, b->frozen));
    }
    if (b->env->proto != b->frozen) IMAGE_CHECK(image_block_layer(g, b->env->proto));
    IMAGE_CHECK(image_value(g, root, 0));
    for (size_t i = 0; i < g->queued; i++) IMAGE_CHECK(image_expand(g, g->queue[i]));
    return OK;
}

static int transfer_image(Bridge *b, int op, Reader *r, Writer *w) {
    if (b->forms || b->pending || b->submission || !janet_checktype(b->input_cell->data[0], JANET_NIL))
        return FATAL;
    Graph g = {.vm = b, .nodes = NODES, .slots = IMAGE_SLOTS,
               .bytes = 4 << 20, .defs = 1024, .envs = 1024};
    if (!image_registry(&g)) return FATAL;
    if (op == SNAPSHOT) {
        if ((size_t)b->env->capacity > g.slots) return LIMIT;
        /* Clone only the root. Never detach the live parent, even briefly:
         * a failed save must not change bindings or split shared cells. */
        JanetTable *root = janet_table_clone(b->env);
        root->proto = NULL;
        Janet value = janet_wrap_table(root);
        IMAGE_CHECK(image_graph(&g, value));
        /* Pinned buffer_extra panics before writing past the bound. This
         * descriptor is local, never a guest object or a retained pointer. */
        JanetBuffer out = {.gc.flags = JANET_BUFFER_FLAG_NO_REALLOC,
                           .capacity = IMAGE_BYTES, .data = w->buf};
        janet_marshal(&out, value, g.reverse, 0);
        w->len = out.count;
        return OK;
    }
    /* Trusted parent only. Validation after decoding is an adoption check,
     * NOT a way to make the native decoder safe for arbitrary input. */
    if (!r->n || r->n > IMAGE_BYTES) return FATAL;
    g.queue = janet_smalloc(NODES * sizeof(ImageStep));
    const uint8_t *next;
    Janet value = janet_unmarshal(r->p, r->n, 0, g.forward, &next);
    if (next != r->p + r->n || !janet_checktype(value, JANET_TABLE) || image_graph(&g, value) != OK)
        return FATAL;
    JanetTable *root = janet_unwrap_table(value);
    root->proto = b->frozen;
    janet_gcroot(value);
    if (!janet_gcunroot(janet_wrap_table(b->env))) return FATAL;
    b->env = root;
    return OK;
}

#undef IMAGE_CHECK
