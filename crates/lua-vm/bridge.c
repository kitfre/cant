/* No Lua allocation, script, or error propagation across a Rust frame.
 * Every operation (including initialization and image I/O) runs under pcall.
 * Only the evaluation coroutine may suspend for a host call. */
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <math.h>

#include "lua.h"
#include "lauxlib.h"
#include "lualib.h"

#if LUA_VERSION_RELEASE_NUM != 50409 || LUA_FLOAT_TYPE != LUA_FLOAT_DOUBLE ||                      \
    LUA_INT_TYPE != LUA_INT_LONGLONG
#error unexpected Lua release/configuration
#endif

typedef struct {
    const char *p;
    size_t n;
} Span;
typedef struct {
    size_t bytes, nodes, slots, depth, defs;
} Limits;
typedef struct {
    Span a, b;
    Limits limits;
    void *scratch;
    int op;
} Request;
typedef struct {
    Span data, info, console;
    int status;
} Report;
enum { INIT, INSTALL, MOUNT, MODULES, BIND, EVAL, EVAL_JSON, RESUME, DENY, COMPUTE, INSPECT, SAVE, RESTORE };
enum { OK, CALL, FAILED, BYTES, NODES, SLOTS, DEPTH, DEFS, UNSUPPORTED, INVALID, PREVIEW };
extern Span cant_lua_json(void *scratch, Span input, int encode);
extern int cant_lua_cancelled(const void *flag);

typedef struct {
    char *p;
    size_t n, cap, limit;
} Buffer;
typedef struct {
    lua_State *main, *thread;
    size_t used, limit;
    const void *cancel;
    const Request *req;
    Report *report;
    Buffer out;
    char console[65536];
    size_t printed;
    lua_Integer generation;
    int strict, calling, pure, attempted, validating;
} Vm;

static void *cant_alloc(void *ud, void *p, size_t old, size_t size) {
    Vm *v = ud;
    if (!p)
        old = 0; /* Lua passes a type tag on new allocations. */
    if (!size) {
        free(p);
        v->used -= old;
        return NULL;
    }
    if (size > v->limit - (v->used - old))
        return NULL;
    void *q = realloc(p, size);
    if (q)
        v->used = v->used - old + size;
    return q;
}
static Vm *vm(lua_State *L) {
    void *ud;
    lua_getallocf(L, &ud);
    return ud;
}
static void interrupt(lua_State *L, lua_Debug *ar) {
    (void)ar;
    Vm *v = vm(L);
    if ((v->validating && --v->validating == 0) || cant_lua_cancelled(v->cancel)) {
        /* A yield escapes even a guest pcall. For non-yieldable frames keep
         * interrupting on every subsequent instruction until unwound. */
        if (L == v->thread && lua_isyieldable(L)) {
            lua_yield(L, 0);
            return;
        }
        if (v->req->op == MOUNT)
            v->validating = 1;
        lua_sethook(L, interrupt, LUA_MASKCOUNT, 1);
        luaL_error(L, "cancelled");
    }
}
static Span span(lua_State *L, int i) {
    Span s = {0};
    if (lua_type(L, i) == LUA_TSTRING)
        s.p = lua_tolstring(L, i, &s.n);
    return s;
}
static void push(lua_State *L, Span s) {
    lua_pushlstring(L, s.p, s.n);
}
static int fail(lua_State *L, int status, const char *why) {
    if (vm(L)->req->op >= SAVE)
        vm(L)->report->status = status;
    return luaL_error(L, "%s", why);
}
static int append(Buffer *b, const void *p, size_t n) {
    if (n > b->limit - b->n)
        return 0;
    if (b->n + n > b->cap) {
        size_t cap = 2 * (b->n + n) + 256;
        if (cap > b->limit)
            cap = b->limit;
        char *q = realloc(b->p, cap);
        if (!q)
            return 0;
        b->p = q;
        b->cap = cap;
    }
    if (n)
        memcpy(b->p + b->n, p, n);
    b->n += n;
    return 1;
}
static void put(lua_State *L, const void *p, size_t n) {
    if (!append(&vm(L)->out, p, n))
        fail(L, BYTES, "output byte limit");
}
static void byte(lua_State *L, char x) {
    put(L, &x, 1);
}
static void word(lua_State *L, uint32_t x) {
    put(L, &x, sizeof x);
}
static void emit(lua_State *L, Span s) {
    if (s.n > UINT32_MAX)
        luaL_error(L, "string too long");
    word(L, (uint32_t)s.n);
    put(L, s.p, s.n);
}
static const char *take(lua_State *L, Span *s, size_t n) {
    if (n > s->n)
        fail(L, INVALID, "truncated data");
    const char *p = s->p;
    s->p += n;
    s->n -= n;
    return p;
}
static char tag(lua_State *L, Span *s) {
    return *take(L, s, 1);
}
static uint32_t count(lua_State *L, Span *s) {
    uint32_t x;
    memcpy(&x, take(L, s, sizeof x), sizeof x);
    return x;
}
static Span field(lua_State *L, Span *s) {
    uint32_t n = count(L, s);
    return (Span){take(L, s, n), n};
}
static void scalar(lua_State *L, int i) {
    switch (lua_type(L, i)) {
    case LUA_TNIL:
        byte(L, 'n');
        break;
    case LUA_TBOOLEAN:
        byte(L, lua_toboolean(L, i) ? 't' : 'f');
        break;
    case LUA_TSTRING:
        byte(L, 's');
        emit(L, span(L, i));
        break;
    case LUA_TNUMBER:
        if (lua_isinteger(L, i)) {
            int64_t x = lua_tointeger(L, i);
            byte(L, 'i');
            put(L, &x, sizeof x);
        } else {
            double x = lua_tonumber(L, i);
            byte(L, 'd');
            put(L, &x, sizeof x);
        }
        break;
    default:
        luaL_error(L, "unsupported value");
    }
}
static void read_scalar(lua_State *L, Span *s, char t) {
    switch (t) {
    case 'n':
        lua_pushnil(L);
        break;
    case 't':
    case 'f':
        lua_pushboolean(L, t == 't');
        break;
    case 's':
        push(L, field(L, s));
        break;
    case 'i': {
        int64_t x;
        memcpy(&x, take(L, s, sizeof x), sizeof x);
        lua_pushinteger(L, x);
        break;
    }
    case 'd': {
        double x;
        memcpy(&x, take(L, s, sizeof x), sizeof x);
        lua_pushnumber(L, x);
        break;
    }
    default:
        fail(L, INVALID, "invalid scalar");
    }
}

/* Private roots, inaccessible even through rawget(_G,...). */
static char BASE, USER, TOOLS, THREAD, NULL_VALUE, ARRAY, NAMES, PERM, REVERSE, PATHS;
static void root(lua_State *L, void *key) {
    lua_rawgetp(L, LUA_REGISTRYINDEX, key);
}
static void store(lua_State *L, void *key) {
    lua_rawsetp(L, LUA_REGISTRYINDEX, key);
}
static int locked(lua_State *L, int i) {
    if (!lua_getmetatable(L, i))
        return 0;
    lua_rawgetp(L, -1, &BASE);
    int yes = lua_toboolean(L, -1);
    lua_pop(L, 2);
    return yes;
}
#include "json.inc"
#include "sandbox.inc"
#include "image.inc"

static void compile(lua_State *L, Span source) {
    lua_pushliteral(L, "return ");
    push(L, source);
    lua_concat(L, 2);
    Span expr = span(L, -1);
    int rc = luaL_loadbufferx(L, expr.p, expr.n, "=repl", "t");
    lua_remove(L, -2);
    if (rc == LUA_ERRSYNTAX) {
        lua_pop(L, 1);
        rc = luaL_loadbufferx(L, source.p, source.n, "=repl", "t");
    }
    if (rc != LUA_OK)
        lua_error(L);
}
static int present(lua_State *L) {
    Vm *v = vm(L);
    Report *r = v->report;
    const char *ty = is_null(L, -1) ? "null" : luaL_typename(L, -1);
    lua_pushcfunction(L, json_encode);
    lua_pushvalue(L, -2);
    if (lua_pcall(L, 1, 1, 0) != LUA_OK) {
        if (v->strict)
            return lua_error(L);
        lua_pop(L, 1);
        /* Large integers and binary strings still deserve a preview. Never
         * run a guest __tostring or turn the preview back into JSON data. */
        if (lua_isstring(L, -1)) {
            (void)lua_tolstring(L, -1, NULL);
            r->data = span(L, -1);
            if (r->data.n > 4097)
                r->data.n = 4097;
            r->status = PREVIEW;
        }
    } else
        r->data = span(L, -1);
    r->info = (Span){ty, strlen(ty)};
    return lua_gettop(L);
}
static int evaluate(lua_State *L) {
    Vm *v = vm(L);
    const Request *q = v->req;
    Report *r = v->report;
    if (cant_lua_cancelled(v->cancel))
        return luaL_error(L, "cancelled");
    int nargs = 0;
    if (q->op == RESUME || q->op == DENY) {
        if (q->op == DENY)
            push(L, q->a);
        else
            decode(L, q->a);
        nargs = 1;
    } else {
        v->strict = q->op != EVAL;
        root(L, &PATHS);
        project(L, span(L, -1));
        lua_pop(L, 1);
        root(L, &BASE);
        decode(L, q->b);
        lua_setfield(L, -2, "inputs");
        lua_pop(L, 1);
        compile(L, q->a);
        lua_State *co = lua_newthread(L);
        store(L, &THREAD);
        v->thread = co;
    }
    lua_State *co = v->thread;
    if (!lua_checkstack(co, 1))
        return luaL_error(L, "Lua stack limit");
    lua_xmove(L, co, 1);
    v->calling = 0;
    int n, rc = lua_resume(co, L, nargs, &n);
    if (cant_lua_cancelled(v->cancel))
        return luaL_error(L, "cancelled");
    if (rc == LUA_YIELD) {
        if (!v->calling || n != 2)
            return luaL_error(L, "unexpected yield");
        lua_xmove(co, L, 2);
        r->data = span(L, -2);
        r->info = span(L, -1);
        r->status = CALL;
        return 2;
    }
    if (rc != LUA_OK) {
        lua_xmove(co, L, 1);
        return lua_error(L);
    }
    if (v->strict && n != 1)
        return luaL_error(L, "expected one JSON result");
    if (!n)
        lua_pushnil(L);
    else if (n == 1)
        lua_xmove(co, L, 1);
    else {
        if (n > 65536)
            return luaL_error(L, "too many results");
        lua_createtable(L, n, 0);
        for (int j = n; j > 0; j--) {
            lua_xmove(co, L, 1);
            if (lua_isnil(L, -1)) {
                lua_pop(L, 1);
                lua_pushlightuserdata(L, &NULL_VALUE);
            }
            lua_rawseti(L, -2, j);
        }
    }
    return present(L);
}
static int run(lua_State *L) {
    Vm *v = vm(L);
    const Request *q = v->req;
    Report *r = v->report;
    switch (q->op) {
    case INIT:
        initialize(L);
        sort_permanents(L);
        break;
    case INSTALL:
        project(L, q->a);
        push(L, q->a);
        store(L, &PATHS);
        break;
    case MOUNT:
        if (q->a.n) {
            v->validating = 100;
            mounts(L, q->a);
            sort_permanents(L);
        }
        break;
    case MODULES: candidates(L,q->a); break;
    case BIND:
        root(L, &USER);
        push(L, q->a);
        check_name(L, 2);
        decode(L, q->b);
        lua_rawset(L, -3);
        break;
    case COMPUTE:
        if (!v->pure)
            return luaL_error(L, "expected pure VM");
        if (cant_lua_cancelled(v->cancel))
            return luaL_error(L, "cancelled");
        compile(L, q->a);
        lua_call(L, 0, 1);
        luaL_checktype(L, 1, LUA_TFUNCTION);
        decode(L, q->b);
        lua_call(L, 1, 1);
        if (v->attempted)
            return luaL_error(L, "tool unavailable");
        v->strict = 1;
        return present(L);
    case SAVE: {
        Graph g = graph(L);
        root(L, &USER);
        save(L, &g, lua_gettop(L), 0);
        r->data = (Span){v->out.p, v->out.n};
        break;
    }
    case RESTORE: {
        Graph g = graph(L);
        Span s = q->a;
        restore(L, &g, &s, 0);
        if (s.n)
            invalid(L);
        store(L, &USER);
        break;
    }
    case INSPECT:
        inspect(L);
        r->data = (Span){v->out.p, v->out.n};
        break;
    default:
        return evaluate(L);
    }
    return 0;
}
Vm *cant_lua_new(size_t limit, const void *cancel, int pure) {
    Vm *v = calloc(1, sizeof *v);
    if (!v)
        return NULL;
    v->limit = limit;
    v->cancel = cancel;
    v->pure = pure;
    v->main = lua_newstate(cant_alloc, v);
    if (!v->main) {
        free(v);
        return NULL;
    }
    return v;
}
void cant_lua_drop(Vm *v) {
    lua_close(v->main);
    free(v->out.p);
    free(v);
}
/* Returned spans are valid until the next call. Keep result strings rooted
 * on the main stack; on error, only read strings (no allocating coercion). */
void cant_lua_run(Vm *v, const Request *q, Report *r) {
    lua_State *L = v->main;
    lua_settop(L, 0);
    v->req = q;
    v->report = r;
    v->printed = 0;
    v->out.n = 0;
    v->out.limit = q->op == SAVE ? q->limits.bytes : 2 << 20;
    lua_sethook(L, interrupt, LUA_MASKCOUNT, 10000);
    int idle = q->op >= INSPECT;
    if (idle)
        lua_gc(L, LUA_GCSTOP);
    lua_pushcfunction(L, run);
    if (lua_pcall(L, 0, LUA_MULTRET, 0) != LUA_OK) {
        if (!r->status)
            r->status = FAILED;
        r->data = span(L, -1);
        if (r->data.n > 65536)
            r->data.n = 65536;
        if (!r->data.p)
            r->data = (Span){"Lua error", 9};
    }
    if (idle)
        lua_gc(L, LUA_GCRESTART);
    r->console = (Span){v->console, v->printed};
    if (r->status != CALL && v->thread) {
        /* Release failed/suspended frames too: otherwise an exhausted
         * coroutine pins its entire heap across the next submission. */
        lua_pushnil(L);
        store(L, &THREAD);
        v->thread = NULL;
    }
    v->req = NULL;
    v->report = NULL;
    v->validating = 0;
}
