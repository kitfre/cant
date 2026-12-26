/* Private to bridge.c. Images are trusted, same-executable Janet bytecode,
 * never a public data format. Keep the graph policy and registry in the ABI
 * digest. All operations here run under the bridge's try frame and GC lock. */
uint32_t cant_janet_config_bits(void) {
    return JANET_CURRENT_CONFIG_BITS;
}

void cant_janet_free_bytes(uint8_t *ptr) {
    free(ptr);
}

enum {
    IMAGE_BYTES_DEFAULT = 64u << 20,
    IMAGE_BYTES_HARD = 256u << 20,
    IMAGE_HEAP_DEFAULT = 128u << 20,
    IMAGE_NODES_MAX = 2000000u,
    IMAGE_SLOTS_MAX = 4000000u,
    IMAGE_DEPTH_MAX = 128,
    IMAGE_DEFS_MAX = 4096,
    IMAGE_ENVS_MAX = 4096,
    IMAGE_DIAG_BINDING_MAX = 64,
    IMAGE_DIAG_DETAIL_MAX = 128,
    IMAGE_TOP_BINDINGS_MAX = 3
};

typedef struct {
    size_t max_image_bytes;
    size_t max_heap_bytes;
    size_t max_nodes;
    size_t max_slots;
    int max_depth;
    size_t max_defs;
    size_t max_envs;
} ImageLimits;

enum Mark { NEW = 0, VISITED = 1, BLOCKED = 2, IMMUTABLE_OPEN = 3 };

enum ImageFailKind {
    FAIL_NONE = 0,
    FAIL_LIMIT_BYTES,
    FAIL_LIMIT_NODES,
    FAIL_LIMIT_SLOTS,
    FAIL_LIMIT_DEPTH,
    FAIL_LIMIT_DEFS,
    FAIL_LIMIT_ENVS,
    FAIL_UNSUPPORTED
};

typedef struct {
    enum { IMAGE_VALUE, IMAGE_DEF, IMAGE_ENV } kind;
    int depth;
    union { Janet value; JanetFuncDef *def; JanetFuncEnv *env; };
} ImageStep;

typedef struct {
    Bridge *vm;
    ImageLimits limits;
    JanetTable *forward, *reverse;
    /* Dynamic open-addressing pointer-identity table (starts at 1024 slots). */
    const void **seen_keys;
    uint8_t *seen_marks;
    size_t seen_cap, seen_count;
    /* Dynamic FIFO queue used only on restore/adoption. */
    int use_queue;
    ImageStep *queue;
    size_t queued, queue_cap;
    size_t nodes, slots, bytes, defs, envs;
    /* Attribution for structured diagnostics. */
    JanetSymbol current_binding;
    enum ImageFailKind fail_kind;
    JanetSymbol fail_binding;
    char fail_detail[IMAGE_DIAG_DETAIL_MAX + 1];
} Graph;

static int limits_valid(const ImageLimits *l) {
    if (!l) return 0;
    if (l->max_image_bytes < 1 || l->max_image_bytes > IMAGE_BYTES_HARD) return 0;
    if (l->max_heap_bytes < l->max_image_bytes || l->max_heap_bytes > (size_t)IMAGE_BYTES_HARD * 2) return 0;
    if (l->max_nodes < 1 || l->max_nodes > IMAGE_NODES_MAX) return 0;
    if (l->max_slots < 1 || l->max_slots > IMAGE_SLOTS_MAX) return 0;
    if (l->max_depth < 1 || l->max_depth > IMAGE_DEPTH_MAX) return 0;
    if (l->max_defs < 1 || l->max_defs > IMAGE_DEFS_MAX) return 0;
    if (l->max_envs < 1 || l->max_envs > IMAGE_ENVS_MAX) return 0;
    return 1;
}

static uint64_t ptr_hash(const void *p) {
    uint64_t x = (uint64_t)(uintptr_t)p;
    x ^= x >> 33;
    x *= UINT64_C(0xff51afd7ed558ccd);
    x ^= x >> 33;
    x *= UINT64_C(0xc4ceb9fe1a85ec53);
    x ^= x >> 33;
    return x;
}

/* Lightweight, cycle-safe, depth-bounded size estimator for user bindings.
 * Charges container backing allocations in O(1) so large arrays/tables/strings
 * rank accurately even when recursive traversal stops at max_nodes. */
typedef struct {
    const void **keys;
    uint32_t *gens;
    uint32_t gen;
    size_t cap, count;
    size_t nodes_left;
    uint64_t bytes;
} Estimator;

static int est_seen(Estimator *e, const void *obj) {
    if (!obj || !e->cap) return 1;
    size_t mask = e->cap - 1;
    size_t idx = (size_t)ptr_hash(obj) & mask;
    for (size_t probes = 0; probes < e->cap; probes++) {
        if (e->gens) {
            if (e->gens[idx] == e->gen) {
                if (e->keys[idx] == obj) return 1;
            } else {
                if ((e->count + 1) * 2 > e->cap) return 0;
                e->keys[idx] = obj;
                e->gens[idx] = e->gen;
                e->count++;
                return 0;
            }
        } else {
            const void *k = e->keys[idx];
            if (k == obj) return 1;
            if (!k) {
                if ((e->count + 1) * 2 > e->cap) return 0;
                e->keys[idx] = obj;
                e->count++;
                return 0;
            }
        }
        idx = (idx + 1) & mask;
    }
    return 1;
}

static void est_add(Estimator *e, uint64_t n) {
    if (UINT64_MAX - e->bytes < n) e->bytes = UINT64_MAX;
    else e->bytes += n;
}

static void est_walk(Estimator *e, Janet x, int depth) {
    if (depth > 64 || !e->nodes_left) return;
    e->nodes_left--;
    est_add(e, sizeof(Janet));
    switch (janet_type(x)) {
        case JANET_NIL: case JANET_BOOLEAN: case JANET_NUMBER: return;
        case JANET_STRING: case JANET_SYMBOL: case JANET_KEYWORD: {
            int32_t len = janet_string_length(janet_unwrap_string(x));
            if (len >= 0) est_add(e, sizeof(JanetStringHead) + 1 + (uint64_t)len);
            return;
        }
        case JANET_BUFFER: {
            JanetBuffer *buf = janet_unwrap_buffer(x);
            if (est_seen(e, buf)) return;
            uint64_t cap = buf->capacity > 4 ? (uint64_t)buf->capacity : 4;
            est_add(e, sizeof(JanetBuffer) + cap);
            return;
        }
        case JANET_ABSTRACT: {
            void *a = janet_unwrap_abstract(x);
            if (est_seen(e, a)) return;
            est_add(e, sizeof(JanetAbstractHead) + (uint64_t)janet_abstract_size(a));
            return;
        }
        case JANET_ARRAY: {
            JanetArray *a = janet_unwrap_array(x);
            if (est_seen(e, a)) return;
            est_add(e, sizeof(JanetArray) + (uint64_t)(a->capacity > 0 ? a->capacity : 0) * sizeof(Janet));
            for (int32_t i = 0; i < a->count && e->nodes_left; i++)
                est_walk(e, a->data[i], depth + 1);
            return;
        }
        case JANET_TUPLE: {
            const Janet *items = janet_unwrap_tuple(x);
            if (est_seen(e, items)) return;
            int32_t count = janet_tuple_length(items);
            est_add(e, sizeof(JanetTupleHead) + (uint64_t)(count > 0 ? count : 0) * sizeof(Janet));
            for (int32_t i = 0; i < count && e->nodes_left; i++)
                est_walk(e, items[i], depth + 1);
            return;
        }
        case JANET_TABLE: case JANET_STRUCT: {
            const void *obj = janet_checktype(x, JANET_TABLE)
                ? (const void *)janet_unwrap_table(x)
                : (const void *)janet_unwrap_struct(x);
            if (est_seen(e, obj)) return;
            const JanetKV *data;
            int32_t count, capacity;
            if (!janet_dictionary_view(x, &data, &count, &capacity) || capacity < 0) return;
            size_t head = janet_checktype(x, JANET_TABLE) ? sizeof(JanetTable) : sizeof(JanetStructHead);
            est_add(e, head + (uint64_t)capacity * sizeof(JanetKV));
            for (int32_t i = 0; i < capacity && e->nodes_left; i++) {
                if (janet_checktype(data[i].key, JANET_NIL)) continue;
                est_walk(e, data[i].key, depth + 1);
                if (e->nodes_left) est_walk(e, data[i].value, depth + 1);
            }
            return;
        }
        case JANET_FUNCTION: {
            JanetFunction *fn = janet_unwrap_function(x);
            if (est_seen(e, fn)) return;
            JanetFuncDef *d = fn->def;
            est_add(e, sizeof(*fn));
            if (d && !est_seen(e, d)) {
                est_add(e, sizeof(*d));
                if (d->bytecode_length > 0) est_add(e, (uint64_t)d->bytecode_length * sizeof(uint32_t));
                if (d->constants_length > 0) {
                    est_add(e, (uint64_t)d->constants_length * sizeof(Janet));
                    for (int32_t i = 0; i < d->constants_length && e->nodes_left; i++)
                        est_walk(e, d->constants[i], depth + 1);
                }
            }
            if (d && d->environments_length > 0) {
                for (int32_t i = 0; i < d->environments_length && e->nodes_left; i++) {
                    JanetFuncEnv *env = fn->envs[i];
                    if (!env || env->offset || env->length <= 0 || est_seen(e, env)) continue;
                    est_add(e, sizeof(*env));
                    for (int32_t j = 0; j < env->length && e->nodes_left; j++)
                        est_walk(e, env->as.values[j], depth + 1);
                }
            }
            return;
        }
        default: return;
    }
}

static Janet entry_bound_value(JanetTable *entry, const Fields *keys) {
    Janet ref = janet_table_rawget(entry, keys->ref);
    if (janet_checktype(ref, JANET_ARRAY) &&
        (!janet_truthy(janet_table_rawget(entry, keys->macro)) ||
         janet_truthy(janet_table_rawget(entry, keys->redef)))) {
        JanetArray *cell = janet_unwrap_array(ref);
        if (cell->count == 1) return cell->data[0];
        return janet_wrap_nil();
    }
    return janet_table_rawget(entry, keys->value);
}

static uint64_t estimate_entry_bytes(JanetTable *entry, const Fields *keys, size_t max_nodes) {
    const void *stack_keys[512];
    memset(stack_keys, 0, sizeof(stack_keys));
    Estimator e = {
        .keys = stack_keys,
        .gens = NULL,
        .gen = 0,
        .cap = 512,
        .count = 0,
        .nodes_left = max_nodes,
        .bytes = 0
    };
    est_walk(&e, entry_bound_value(entry, keys), 0);
    return e.bytes;
}

typedef struct {
    JanetSymbol name;
    uint64_t bytes;
} TopBinding;

static uint64_t collect_top_bindings(Bridge *b, TopBinding *top, size_t max_top, size_t *out_count) {
    *out_count = 0;
    if (!b || !b->env) return 0;
    const Fields keys = {
        janet_ckeywordv("doc"), janet_ckeywordv("ref"), janet_ckeywordv("macro"),
        janet_ckeywordv("redef"), janet_ckeywordv("value"), janet_ckeywordv("serial")
    };
    /* Generation-stamped seen table: O(1) reset between bindings (no per-binding memset). */
    const size_t table_cap = 16384;
    const void **seen_buf = janet_scalloc(table_cap, sizeof(const void *));
    uint32_t *seen_gens = janet_scalloc(table_cap, sizeof(uint32_t));
    uint32_t gen = 0;
    uint64_t total = 0;
    size_t remaining_total = 65536;
    int32_t scan_limit = b->env->capacity;
    if (scan_limit > 262144) scan_limit = 262144;
    for (int32_t i = 0; i < scan_limit; i++) {
        Janet key = b->env->data[i].key;
        Janet val = b->env->data[i].value;
        if (!janet_checktype(key, JANET_SYMBOL) || !janet_checktype(val, JANET_TABLE)) continue;
        JanetSymbol sym = janet_unwrap_symbol(key);
        if (sym == janet_unwrap_symbol(b->inputs_key)) continue;
        /* When the deep-walk budget is exhausted, still perform an O(1) shallow
         * top-level charge (budget = 1) so huge strings/arrays/tables still rank. */
        size_t budget = 1;
        if (remaining_total > 0) {
            budget = remaining_total < 4096 ? remaining_total : 4096;
        }
        if (++gen == 0) {
            memset(seen_gens, 0, table_cap * sizeof(uint32_t));
            gen = 1;
        }
        Estimator e = {
            .keys = seen_buf,
            .gens = seen_gens,
            .gen = gen,
            .cap = table_cap,
            .count = 0,
            .nodes_left = budget,
            .bytes = 0
        };
        est_walk(&e, entry_bound_value(janet_unwrap_table(val), &keys), 0);
        size_t spent_nodes = budget - e.nodes_left;
        if (remaining_total > 0) {
            if (spent_nodes >= remaining_total) remaining_total = 0;
            else remaining_total -= spent_nodes;
        }
        if (UINT64_MAX - total < e.bytes) total = UINT64_MAX;
        else total += e.bytes;
        /* Insert into descending top-K list. */
        size_t pos = *out_count;
        while (pos > 0 && e.bytes > top[pos - 1].bytes) {
            if (pos < max_top) top[pos] = top[pos - 1];
            pos--;
        }
        if (pos < max_top) {
            top[pos].name = sym;
            top[pos].bytes = e.bytes;
            if (*out_count < max_top) (*out_count)++;
        }
    }
    janet_sfree(seen_gens);
    janet_sfree(seen_buf);
    return total;
}

static int record_fail(Graph *g, int status, enum ImageFailKind kind, const char *detail) {
    if (g->fail_kind == FAIL_NONE) {
        g->fail_kind = kind;
        g->fail_binding = g->current_binding;
        if (detail) {
            size_t len = strlen(detail);
            if (len > IMAGE_DIAG_DETAIL_MAX) len = IMAGE_DIAG_DETAIL_MAX;
            memcpy(g->fail_detail, detail, len);
            g->fail_detail[len] = '\0';
        } else {
            g->fail_detail[0] = '\0';
        }
    }
    return status;
}

static int record_unsupported_abstract(Graph *g, const JanetAbstractType *t) {
    char msg[IMAGE_DIAG_DETAIL_MAX + 1];
    if (t && t->name && t->name[0]) {
        snprintf(msg, sizeof(msg), "custom abstract (%s)", t->name);
    } else {
        snprintf(msg, sizeof(msg), "custom abstract value");
    }
    return record_fail(g, UNSUPPORTED, FAIL_UNSUPPORTED, msg);
}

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
    /* Project functions also capture this private resolver, even when
     * the ordered mount set is empty. Never register a live tool wrapper. */
    if (!register_identity(g, janet_csymbolv("#mount/resolve"), janet_wrap_cfunction(mount_resolve)))
        return 0;
    if (b->declarations) {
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

static void image_scratch_free(Graph *g) {
    if (g->seen_keys) { janet_sfree(g->seen_keys); g->seen_keys = NULL; }
    if (g->seen_marks) { janet_sfree(g->seen_marks); g->seen_marks = NULL; }
    g->seen_cap = 0;
    g->seen_count = 0;
    if (g->queue) { janet_sfree(g->queue); g->queue = NULL; }
    g->queued = 0;
    g->queue_cap = 0;
}

static int image_seen_init(Graph *g) {
    g->seen_cap = 1024;
    g->seen_count = 0;
    g->seen_keys = janet_scalloc(g->seen_cap, sizeof(const void *));
    g->seen_marks = janet_scalloc(g->seen_cap, sizeof(uint8_t));
    return OK;
}

static int image_seen_grow(Graph *g) {
    if (g->seen_cap > SIZE_MAX / 2) return FATAL;
    size_t new_cap = g->seen_cap * 2;
    if (new_cap > SIZE_MAX / sizeof(const void *)) return FATAL;
    const void **new_keys = janet_scalloc(new_cap, sizeof(const void *));
    uint8_t *new_marks = janet_scalloc(new_cap, sizeof(uint8_t));
    size_t mask = new_cap - 1;
    for (size_t i = 0; i < g->seen_cap; i++) {
        const void *k = g->seen_keys[i];
        if (!k) continue;
        size_t idx = (size_t)ptr_hash(k) & mask;
        while (new_keys[idx]) idx = (idx + 1) & mask;
        new_keys[idx] = k;
        new_marks[idx] = g->seen_marks[i];
    }
    janet_sfree(g->seen_keys);
    janet_sfree(g->seen_marks);
    g->seen_keys = new_keys;
    g->seen_marks = new_marks;
    g->seen_cap = new_cap;
    return OK;
}

/* Identity only, never guest hashing/equality. Never return a raw slot pointer
 * across recursive calls since seen_keys/seen_marks can grow dynamically. */
static int image_find_or_insert(Graph *g, const void *object, uint8_t *mark_out) {
    if (!object || !g->seen_cap) return FATAL;
    size_t mask = g->seen_cap - 1;
    size_t idx = (size_t)ptr_hash(object) & mask;
    int found_empty = 0;
    for (size_t probes = 0; probes < g->seen_cap; probes++) {
        const void *k = g->seen_keys[idx];
        if (k == object) {
            *mark_out = g->seen_marks[idx];
            return OK;
        }
        if (!k) {
            found_empty = 1;
            break;
        }
        idx = (idx + 1) & mask;
    }
    if (!found_empty) return FATAL;
    if (g->seen_count >= g->limits.max_nodes) {
        return record_fail(g, LIMIT, FAIL_LIMIT_NODES, NULL);
    }
    if ((g->seen_count + 1) > g->seen_cap / 2) {
        int rc = image_seen_grow(g);
        if (rc != OK) return rc;
        mask = g->seen_cap - 1;
        idx = (size_t)ptr_hash(object) & mask;
        found_empty = 0;
        for (size_t probes = 0; probes < g->seen_cap; probes++) {
            if (!g->seen_keys[idx]) {
                found_empty = 1;
                break;
            }
            idx = (idx + 1) & mask;
        }
        if (!found_empty) return FATAL;
    }
    g->seen_keys[idx] = object;
    g->seen_marks[idx] = NEW;
    g->seen_count++;
    *mark_out = NEW;
    return OK;
}

static int image_set_mark(Graph *g, const void *object, uint8_t mark) {
    if (!object || !g->seen_cap) return FATAL;
    size_t mask = g->seen_cap - 1;
    size_t idx = (size_t)ptr_hash(object) & mask;
    for (size_t probes = 0; probes < g->seen_cap; probes++) {
        const void *k = g->seen_keys[idx];
        if (k == object) {
            g->seen_marks[idx] = mark;
            return OK;
        }
        if (!k) return FATAL;
        idx = (idx + 1) & mask;
    }
    return FATAL;
}

#define IMAGE_CHECK(expr) do { int status_ = (expr); if (status_ != OK) return status_; } while (0)

static int image_block(Graph *g, const void *object) {
    if (!g->nodes) return record_fail(g, LIMIT, FAIL_LIMIT_NODES, NULL);
    g->nodes--;
    uint8_t mark = NEW;
    IMAGE_CHECK(image_find_or_insert(g, object, &mark));
    IMAGE_CHECK(image_set_mark(g, object, BLOCKED));
    return OK;
}

static int image_block_layer(Graph *g, JanetTable *layer) {
    IMAGE_CHECK(image_block(g, layer));
    if (layer->capacity < 0) return FATAL;
    if ((size_t)layer->capacity > g->slots) return record_fail(g, LIMIT, FAIL_LIMIT_SLOTS, NULL);
    g->slots -= (size_t)layer->capacity;
    for (int32_t i = 0; i < layer->capacity; i++) {
        Janet x = layer->data[i].value;
        if (janet_checktype(x, JANET_TABLE)) IMAGE_CHECK(image_block(g, janet_unwrap_table(x)));
    }
    return OK;
}

static int spend(Graph *g, size_t count, size_t width) {
    if (!width) return FATAL;
    if (count > g->bytes / width) return record_fail(g, LIMIT, FAIL_LIMIT_BYTES, NULL);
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
 * before enqueueing, so cycles cannot grow the queue beyond max_nodes. */
static int image_visit(Graph *g, ImageStep step) {
    if (step.depth > g->limits.max_depth) return record_fail(g, LIMIT, FAIL_LIMIT_DEPTH, NULL);
    if (!g->nodes) return record_fail(g, LIMIT, FAIL_LIMIT_NODES, NULL);
    g->nodes--;
    if (!g->use_queue) return image_expand(g, step);
    if (g->queued >= g->queue_cap) {
        size_t next = g->queue_cap ? g->queue_cap * 2 : 1024;
        if (next < g->queue_cap || next > SIZE_MAX / sizeof(ImageStep)) return FATAL;
        g->queue = janet_srealloc(g->queue, next * sizeof(ImageStep));
        g->queue_cap = next;
    }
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
    uint8_t mark = NEW;
    IMAGE_CHECK(image_find_or_insert(g, d, &mark));
    if (mark == VISITED) return OK;
    if (!g->defs) return record_fail(g, LIMIT, FAIL_LIMIT_DEFS, NULL);
    if (mark == BLOCKED) return record_fail(g, UNSUPPORTED, FAIL_UNSUPPORTED, "recursive or blocked function definition");
    if (d->environments_length > 255) return record_fail(g, UNSUPPORTED, FAIL_UNSUPPORTED, "too many closure environments (> 255)");
    if (d->bytecode_length < 0 || d->slotcount < 0 || d->environments_length < 0 ||
        d->defs_length < 0 || d->symbolmap_length < 0 || d->constants_length < 0) return FATAL;
    IMAGE_CHECK(image_set_mark(g, d, g->use_queue ? VISITED : BLOCKED));
    g->defs--;
    IMAGE_CHECK(spend(g, 1, sizeof(*d)));
    IMAGE_CHECK(spend(g, (size_t)d->bytecode_length, sizeof(uint32_t)));
    if (d->sourcemap) IMAGE_CHECK(spend(g, (size_t)d->bytecode_length, sizeof(JanetSourceMapping)));
    if (d->closure_bitset) IMAGE_CHECK(spend(g, ((size_t)d->slotcount + 31) / 32, sizeof(uint32_t)));
    IMAGE_CHECK(spend(g, (size_t)d->environments_length, sizeof(int32_t)));
    IMAGE_CHECK(spend(g, (size_t)d->defs_length, sizeof(JanetFuncDef *)));
    IMAGE_CHECK(spend(g, (size_t)d->symbolmap_length, sizeof(JanetSymbolMap)));
    if (d->name) IMAGE_CHECK(image_value(g, janet_wrap_string(d->name), depth + 1));
    if (d->source) IMAGE_CHECK(image_value(g, janet_wrap_string(d->source), depth + 1));
    for (int32_t i = 0; i < d->constants_length; i++)
        IMAGE_CHECK(image_value(g, d->constants[i], depth + 1));
    for (int32_t i = 0; i < d->symbolmap_length; i++)
        IMAGE_CHECK(image_value(g, janet_wrap_symbol(d->symbolmap[i].symbol), depth + 1));
    for (int32_t i = 0; i < d->defs_length; i++)
        IMAGE_CHECK(image_def(g, d->defs[i], depth + 1));
    IMAGE_CHECK(image_set_mark(g, d, VISITED));
    return OK;
}

static int image_function(Graph *g, JanetFunction *fn, int depth) {
    IMAGE_CHECK(image_def(g, fn->def, depth + 1));
    IMAGE_CHECK(spend(g, 1, sizeof(*fn)));
    /* The pinned decoder reserves sizeof(JanetFuncEnv), not pointer
     * size, per reference in the function's trailing array. */
    IMAGE_CHECK(spend(g, (size_t)fn->def->environments_length, sizeof(JanetFuncEnv)));
    for (int32_t i = 0; i < fn->def->environments_length; i++) {
        ImageStep step = {.kind = IMAGE_ENV, .depth = depth + 1, .env = fn->envs[i]};
        IMAGE_CHECK(image_visit(g, step));
    }
    return OK;
}

static int check_env(Graph *g, JanetFuncEnv *env, int depth) {
    uint8_t mark = NEW;
    IMAGE_CHECK(image_find_or_insert(g, env, &mark));
    if (mark == VISITED) return OK;
    if (!g->envs) return record_fail(g, LIMIT, FAIL_LIMIT_ENVS, NULL);
    g->envs--;
    /* The GC preceding this operation detached finished fibers. Never
     * follow an on-stack environment into a fiber or its ambient env. */
    if (env->offset || env->length <= 0)
        return record_fail(g, UNSUPPORTED, FAIL_UNSUPPORTED, "closure captures live fiber stack");
    IMAGE_CHECK(spend(g, 1, sizeof(*env)));
    IMAGE_CHECK(image_set_mark(g, env, VISITED));
    for (int32_t j = 0; j < env->length; j++)
        IMAGE_CHECK(image_value(g, env->as.values[j], depth + 1));
    return OK;
}

static int image_dictionary(Graph *g, Janet x, int depth) {
    const JanetKV *data;
    int32_t count, capacity;
    if (!janet_dictionary_view(x, &data, &count, &capacity)) return FATAL;
    if (count < 0 || capacity < 0) return FATAL;
    if ((size_t)capacity > g->slots || (size_t)count > (size_t)capacity)
        return record_fail(g, LIMIT, FAIL_LIMIT_SLOTS, NULL);
    /* Reserve the larger of physical scan and decoded backing. Pinned
     * janet_table(len) + puts rounds up to a power of two at half load;
     * janet_struct_begin(len) rounds strictly above twice the count. */
    if ((size_t)count > (SIZE_MAX - 1) / 2)
        return record_fail(g, LIMIT, FAIL_LIMIT_SLOTS, NULL);
    size_t minimum = 2 * (size_t)count + (janet_checktype(x, JANET_STRUCT) ? 1 : 0);
    size_t charged = 1;
    while (charged < minimum) {
        if (charged > SIZE_MAX / 2) return record_fail(g, LIMIT, FAIL_LIMIT_SLOTS, NULL);
        charged *= 2;
    }
    if (charged < (size_t)capacity) charged = (size_t)capacity;
    if (charged > g->slots) return record_fail(g, LIMIT, FAIL_LIMIT_SLOTS, NULL);
    g->slots -= charged;
    IMAGE_CHECK(spend(g, charged, sizeof(JanetKV)));
    for (int32_t i = 0; i < capacity; i++) {
        Janet key = data[i].key, value = data[i].value;
        if (janet_checktype(key, JANET_NIL)) continue;
        if (!depth) {
            if (!janet_checktype(key, JANET_SYMBOL))
                return record_fail(g, UNSUPPORTED, FAIL_UNSUPPORTED, "non-symbol key in workspace environment");
            g->current_binding = janet_unwrap_symbol(key);
            if (!janet_checktype(value, JANET_TABLE))
                return record_fail(g, UNSUPPORTED, FAIL_UNSUPPORTED, "non-table binding entry in workspace environment");
            if (g->current_binding == janet_unwrap_symbol(g->vm->inputs_key))
                return record_fail(g, UNSUPPORTED, FAIL_UNSUPPORTED, "binding shadows reserved inputs");
        }
        IMAGE_CHECK(image_value(g, key, depth + 1));
        IMAGE_CHECK(image_value(g, value, depth + 1));
    }
    if (!depth) g->current_binding = NULL;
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
            if (!isfinite(n))
                return record_fail(g, UNSUPPORTED, FAIL_UNSUPPORTED, "non-finite float (NaN or Infinity)");
            if (n == 0.0 && signbit(n))
                return record_fail(g, UNSUPPORTED, FAIL_UNSUPPORTED, "negative zero (-0.0)");
            return OK;
        }
        case JANET_STRING: case JANET_SYMBOL: case JANET_KEYWORD: {
            int32_t slen = janet_string_length(janet_unwrap_string(x));
            if (slen < 0) return FATAL;
            IMAGE_CHECK(spend(g, 1, sizeof(JanetStringHead) + 1));
            return spend(g, (size_t)slen, 1);
        }
        case JANET_ABSTRACT: {
            void *a = janet_unwrap_abstract(x);
            const JanetAbstractType *t = janet_abstract_type(a);
            if (a == janet_unwrap_abstract(b->null)) return OK;
            IMAGE_CHECK(spend(g, 1, sizeof(JanetAbstractHead) + sizeof(uint64_t)));
            if ((t == &janet_s64_type || t == &janet_u64_type) &&
                janet_abstract_size(a) == sizeof(uint64_t)) return OK;
            return record_unsupported_abstract(g, t);
        }
        case JANET_FUNCTION: case JANET_CFUNCTION:
            if (janet_checktype(janet_table_rawget(g->reverse, x), JANET_SYMBOL)) return OK;
            if (janet_checktype(x, JANET_CFUNCTION))
                return record_fail(g, UNSUPPORTED, FAIL_UNSUPPORTED, "unregistered cfunction");
            object = janet_unwrap_function(x);
            break;
        case JANET_ARRAY: {
            JanetArray *a = janet_unwrap_array(x);
            if (a == b->input_cell) return OK;
            /* Pinned Janet's low GC byte distinguishes weak containers. */
            if ((a->gc.flags ^ b->input_cell->gc.flags) & 0xff)
                return record_fail(g, UNSUPPORTED, FAIL_UNSUPPORTED, "weak array");
            object = a;
            break;
        }
        case JANET_TABLE: {
            JanetTable *t = janet_unwrap_table(x);
            if (t->proto)
                return record_fail(g, UNSUPPORTED, FAIL_UNSUPPORTED, "table with prototype");
            if ((t->gc.flags ^ b->env->gc.flags) & 0xff)
                return record_fail(g, UNSUPPORTED, FAIL_UNSUPPORTED, "weak table");
            object = t;
            break;
        }
        case JANET_STRUCT:
            object = janet_unwrap_struct(x);
            if (janet_struct_proto(janet_unwrap_struct(x)))
                return record_fail(g, UNSUPPORTED, FAIL_UNSUPPORTED, "struct with prototype");
            break;
        case JANET_TUPLE: object = janet_unwrap_tuple(x); break;
        case JANET_BUFFER: {
            JanetBuffer *buffer = janet_unwrap_buffer(x);
            if (buffer->gc.flags & JANET_BUFFER_FLAG_NO_REALLOC)
                return record_fail(g, UNSUPPORTED, FAIL_UNSUPPORTED, "non-realloc buffer");
            if (buffer->capacity < 0) return FATAL;
            IMAGE_CHECK(spend(g, 1, sizeof(JanetBuffer)));
            /* janet_buffer(len) has a minimum capacity of four. */
            return spend(g, buffer->capacity < 4 ? 4 : (size_t)buffer->capacity, 1);
        }
        case JANET_FIBER:
            return record_fail(g, UNSUPPORTED, FAIL_UNSUPPORTED, "live fiber");
        case JANET_POINTER:
            return record_fail(g, UNSUPPORTED, FAIL_UNSUPPORTED, "raw C pointer");
        default:
            return record_fail(g, UNSUPPORTED, FAIL_UNSUPPORTED, "unsupported Janet value");
    }
    uint8_t mark = NEW;
    IMAGE_CHECK(image_find_or_insert(g, object, &mark));
    if (mark == VISITED) return OK;
    if (mark == IMMUTABLE_OPEN)
        return record_fail(g, UNSUPPORTED, FAIL_UNSUPPORTED, "cyclic immutable container");
    if (mark == BLOCKED)
        return record_fail(g, UNSUPPORTED, FAIL_UNSUPPORTED, "reference to runtime/internal environment");
    /* Janet memoizes tuples/structs only AFTER their children. Bound even
     * a shared immutable DAG by charging every expansion, and refuse an
     * open immutable backedge rather than duplicating it. On adoption the
     * table order may differ; check each decoded object once by identity. */
    int immutable = janet_checktypes(x, JANET_TFLAG_TUPLE | JANET_TFLAG_STRUCT);
    IMAGE_CHECK(image_set_mark(g, object, (immutable && !g->use_queue) ? IMMUTABLE_OPEN : VISITED));
    if (janet_checktype(x, JANET_FUNCTION)) return image_function(g, janet_unwrap_function(x), depth);
    if (janet_checktypes(x, JANET_TFLAG_INDEXED)) {
        const Janet *items;
        int32_t count;
        janet_indexed_view(x, &items, &count);
        if (count < 0) return FATAL;
        IMAGE_CHECK(spend(g, 1, immutable ? sizeof(JanetTupleHead) : sizeof(JanetArray)));
        if (!immutable) {
            int32_t acap = janet_unwrap_array(x)->capacity;
            if (acap < 0) return FATAL;
            IMAGE_CHECK(spend(g, (size_t)acap, sizeof(Janet)));
        }
        for (int32_t i = 0; i < count; i++) IMAGE_CHECK(image_value(g, items[i], depth + 1));
    } else {
        IMAGE_CHECK(spend(g, 1, immutable ? sizeof(JanetStructHead) : sizeof(JanetTable)));
        IMAGE_CHECK(image_dictionary(g, x, depth));
    }
    if (immutable && !g->use_queue) IMAGE_CHECK(image_set_mark(g, object, NEW));
    return OK;
}

static int image_graph(Graph *g, Janet root) {
    Bridge *b = g->vm;
    IMAGE_CHECK(image_seen_init(g));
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

static void diag_put_bytes(Writer *w, const void *bytes, size_t n) {
    size_t bounded = n > IMAGE_DIAG_DETAIL_MAX ? IMAGE_DIAG_DETAIL_MAX : n;
    number(w, bounded, 4);
    if (bounded) put(w, bytes, bounded);
}

static void diag_put_sym(Writer *w, JanetSymbol sym) {
    if (!sym) {
        number(w, 0, 4);
        return;
    }
    int32_t slen = janet_string_length(sym);
    size_t n = slen > 0 ? (size_t)slen : 0;
    if (n > IMAGE_DIAG_BINDING_MAX) n = IMAGE_DIAG_BINDING_MAX;
    number(w, n, 4);
    if (n) put(w, sym, n);
}

static void diag_put_top(Writer *w, const TopBinding *top, size_t count) {
    number(w, count, 4);
    for (size_t i = 0; i < count; i++) {
        diag_put_sym(w, top[i].name);
        number(w, top[i].bytes, 8);
    }
}

static uint64_t encode_image_diag(Graph *g, Writer *w, uint64_t approx_hint) {
    TopBinding top[IMAGE_TOP_BINDINGS_MAX];
    size_t top_count = 0;
    uint64_t est_total = 0;
    if (g->fail_kind == FAIL_LIMIT_BYTES || g->fail_kind == FAIL_LIMIT_NODES ||
        g->fail_kind == FAIL_LIMIT_SLOTS) {
        est_total = collect_top_bindings(g->vm, top, IMAGE_TOP_BINDINGS_MAX, &top_count);
    }
    uint64_t approx = est_total > approx_hint ? est_total : approx_hint;
    switch (g->fail_kind) {
        case FAIL_LIMIT_BYTES:
            byte(w, 'B');
            number(w, g->limits.max_image_bytes, 8);
            number(w, approx, 8);
            diag_put_top(w, top, top_count);
            break;
        case FAIL_LIMIT_NODES:
            byte(w, 'N');
            number(w, g->limits.max_nodes, 8);
            number(w, approx, 8);
            diag_put_top(w, top, top_count);
            break;
        case FAIL_LIMIT_SLOTS:
            byte(w, 'S');
            number(w, g->limits.max_slots, 8);
            number(w, approx, 8);
            diag_put_top(w, top, top_count);
            break;
        case FAIL_LIMIT_DEPTH:
            byte(w, 'D');
            number(w, (uint64_t)g->limits.max_depth, 8);
            number(w, approx, 8);
            diag_put_sym(w, g->fail_binding);
            break;
        case FAIL_LIMIT_DEFS:
            byte(w, 'F');
            byte(w, 'd');
            number(w, g->limits.max_defs, 8);
            number(w, approx, 8);
            break;
        case FAIL_LIMIT_ENVS:
            byte(w, 'F');
            byte(w, 'e');
            number(w, g->limits.max_envs, 8);
            number(w, approx, 8);
            break;
        case FAIL_UNSUPPORTED:
        default:
            byte(w, 'U');
            number(w, approx, 8);
            diag_put_sym(w, g->fail_binding);
            diag_put_bytes(w, g->fail_detail, strlen(g->fail_detail));
            break;
    }
    return approx;
}

/* Transient marshal attempt using a pinned JanetBuffer of exact cap bytes.
 * Returns OK (writing *out_len), LIMIT on pinned-buffer overflow, or FATAL. */
static int try_marshal_into(Janet value, JanetTable *reverse, uint8_t *buf, size_t cap, size_t *out_len) {
    if (cap == 0 || cap > (size_t)INT32_MAX) return FATAL;
    JanetTryState inner;
    if (janet_try(&inner)) {
        janet_restore(&inner);
        if (janet_checktype(inner.payload, JANET_STRING) &&
            !janet_cstrcmp(janet_unwrap_string(inner.payload), "buffer cannot reallocate pinned memory")) {
            return LIMIT;
        }
        return FATAL;
    }
    JanetBuffer out = {
        .gc.flags = JANET_BUFFER_FLAG_NO_REALLOC,
        .capacity = (int32_t)cap,
        .data = buf
    };
    janet_marshal(&out, value, reverse, 0);
    *out_len = (size_t)out.count;
    janet_restore(&inner);
    return OK;
}

int cant_janet_snapshot(Bridge *b, const ImageLimits *limits,
                        uint8_t **out_bytes, size_t *out_len,
                        uint8_t *diag_buf, size_t diag_cap, size_t *diag_len,
                        uint64_t *approx_out) {
    if (!out_bytes || !out_len || !diag_buf || !diag_len || !approx_out) return FATAL;
    *out_bytes = NULL;
    *out_len = 0;
    *diag_len = 0;
    *approx_out = 0;
    if (b != current || !b->base || b->pending || b->phase == BROKEN || b->pure) return FATAL;
    if (!limits_valid(limits) || diag_cap < CAP) return FATAL;
    if (b->forms || b->submission || !janet_checktype(b->input_cell->data[0], JANET_NIL))
        return FATAL;
    b->phase = SEALED;
    b->printed = 0;

    if (janet_try(&b->trap)) {
        janet_restore(&b->trap);
        janet_collect();
        return FATAL;
    }
    janet_collect();
    int lock = janet_gclock();
    int marshal_panicked = 0;

    Graph g = {
        .vm = b,
        .limits = *limits,
        .nodes = limits->max_nodes,
        .slots = limits->max_slots,
        .bytes = limits->max_heap_bytes,
        .defs = limits->max_defs,
        .envs = limits->max_envs
    };
    int status = OK;
    if (!image_registry(&g)) {
        status = FATAL;
    } else if (b->env->capacity < 0) {
        status = FATAL;
    } else if ((size_t)b->env->capacity > g.slots) {
        status = record_fail(&g, LIMIT, FAIL_LIMIT_SLOTS, NULL);
    } else {
        /* Clone only the root. Never detach the live parent, even briefly:
         * a failed save must not change bindings or split shared cells. */
        JanetTable *root = janet_table_clone(b->env);
        root->proto = NULL;
        Janet value = janet_wrap_table(root);
        status = image_graph(&g, value);
        uint64_t used_heap = (uint64_t)(limits->max_heap_bytes - g.bytes);
        image_scratch_free(&g);
        if (status == OK) {
            /* Size transient marshal buffer to estimated need first (min 64 KiB)
             * so idle and small workspaces never allocate 64 MiB. Retry once at
             * max_image_bytes if needed; free immediately after copy. */
            size_t cap = 64u << 10;
            if (used_heap > (uint64_t)(limits->max_image_bytes / 2)) {
                cap = limits->max_image_bytes;
            } else if ((size_t)(used_heap * 2) > cap) {
                cap = (size_t)(used_heap * 2);
            }
            if (cap > limits->max_image_bytes) cap = limits->max_image_bytes;

            uint8_t *mbuf = janet_smalloc(cap);
            size_t written = 0;
            int mrc = try_marshal_into(value, g.reverse, mbuf, cap, &written);
            if (mrc != OK) marshal_panicked = 1;
            if (mrc == LIMIT && cap < limits->max_image_bytes) {
                janet_sfree(mbuf);
                /* Reclaim janet_marshal's orphaned scratch tables/vectors before retrying. */
                Janet rev_val = janet_wrap_table(g.reverse);
                janet_gcroot(value);
                janet_gcroot(rev_val);
                janet_gcunlock(lock);
                janet_collect();
                lock = janet_gclock();
                janet_gcunroot(rev_val);
                janet_gcunroot(value);
                cap = limits->max_image_bytes;
                mbuf = janet_smalloc(cap);
                written = 0;
                mrc = try_marshal_into(value, g.reverse, mbuf, cap, &written);
                marshal_panicked = (mrc != OK);
            }
            if (mrc == OK && written >= 1 && written <= limits->max_image_bytes) {
                uint8_t *exact = malloc(written);
                if (!exact) {
                    janet_sfree(mbuf);
                    status = FATAL;
                } else {
                    memcpy(exact, mbuf, written);
                    janet_sfree(mbuf);
                    *out_bytes = exact;
                    *out_len = written;
                    *approx_out = used_heap > (uint64_t)written ? used_heap : (uint64_t)written;
                    status = OK;
                }
            } else {
                janet_sfree(mbuf);
                if (mrc == LIMIT) {
                    status = record_fail(&g, LIMIT, FAIL_LIMIT_BYTES, NULL);
                } else {
                    status = FATAL;
                }
            }
        }
        if (status == LIMIT || status == UNSUPPORTED) {
            Writer dw = {diag_buf, 0, 0};
            *approx_out = encode_image_diag(&g, &dw, used_heap);
            *diag_len = dw.len;
        }
    }
    if (status == LIMIT || status == UNSUPPORTED) {
        if (*diag_len == 0) {
            uint64_t used_heap = (uint64_t)(limits->max_heap_bytes - g.bytes);
            Writer dw = {diag_buf, 0, 0};
            *approx_out = encode_image_diag(&g, &dw, used_heap);
            *diag_len = dw.len;
        }
    }
    image_scratch_free(&g);
    janet_restore(&b->trap);
    if (marshal_panicked) {
        janet_collect();
    }
    return status;
}

int cant_janet_restore(Bridge *b, const ImageLimits *limits, const uint8_t *data, size_t n) {
    if (b != current || !b->base || b->pending || b->phase == BROKEN || b->phase == SEALED || b->pure)
        return FATAL;
    if (!limits_valid(limits) || !data || !n || n > limits->max_image_bytes) return FATAL;
    if (b->forms || b->submission || !janet_checktype(b->input_cell->data[0], JANET_NIL))
        return FATAL;
    b->phase = SEALED;
    b->printed = 0;

    if (janet_try(&b->trap)) {
        janet_restore(&b->trap);
        janet_collect();
        return FATAL;
    }
    janet_collect();
    janet_gclock();

    Graph g = {
        .vm = b,
        .limits = *limits,
        .use_queue = 1,
        .nodes = limits->max_nodes,
        .slots = limits->max_slots,
        .bytes = limits->max_heap_bytes,
        .defs = limits->max_defs,
        .envs = limits->max_envs
    };
    int status = OK;
    if (!image_registry(&g)) {
        status = FATAL;
    } else {
        /* Trusted parent only. Validation after decoding is an adoption check,
         * NOT a way to make the native decoder safe for arbitrary input. */
        const uint8_t *next = NULL;
        Janet value = janet_unmarshal(data, n, 0, g.forward, &next);
        if (next != data + n || !janet_checktype(value, JANET_TABLE) || image_graph(&g, value) != OK) {
            status = FATAL;
        } else {
            JanetTable *root = janet_unwrap_table(value);
            root->proto = b->frozen;
            janet_gcroot(value);
            if (!janet_gcunroot(janet_wrap_table(b->env))) {
                status = FATAL;
            } else {
                b->env = root;
                status = OK;
            }
        }
    }
    image_scratch_free(&g);
    janet_restore(&b->trap);
    return status;
}

#undef IMAGE_CHECK
