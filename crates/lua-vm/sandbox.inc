/* The only globals visible to chunks are an empty, locked _ENV proxy.
 * All writes go to USER; base, inputs, mounts and the current tool tree
 * are separate roots. This also makes the image root unambiguous. */
static int readonly(lua_State *L) {
    return luaL_error(L, "read-only namespace");
}
static void method(lua_State *L, const char *name, lua_CFunction f) {
    lua_pushcfunction(L, f);
    lua_setfield(L, -2, name);
}
/* Replace backing table at the top with a proxy. Never hand the backing
 * table to guest code (not even as the state of a pairs iterator). */
static void freeze(lua_State *L, lua_CFunction index, lua_CFunction write) {
    lua_newtable(L);
    lua_newtable(L);
    if (index)
        method(L, "__index", index);
    else {
        lua_pushvalue(L, -3);
        lua_setfield(L, -2, "__index");
    }
    method(L, "__newindex", write ? write : readonly);
    lua_pushboolean(L, 0);
    lua_setfield(L, -2, "__metatable");
    lua_pushboolean(L, 1);
    lua_rawsetp(L, -2, &BASE);
    lua_setmetatable(L, -2);
    lua_replace(L, -2);
}
static int lookup(lua_State *L, void *key, int i) {
    root(L, key);
    lua_pushvalue(L, i);
    lua_rawget(L, -2);
    lua_remove(L, -2);
    if (!lua_isnil(L, -1))
        return 1;
    lua_pop(L, 1);
    return 0;
}
static int env_index(lua_State *L) {
    return lookup(L, &BASE, 2) || lookup(L, &TOOLS, 2) || lookup(L, &USER, 2);
}
static int valid_name(lua_State *L, int i) {
    Span s = span(L, i);
    return s.n && !memchr(s.p, 0, s.n) && !lookup(L, &BASE, i) && !lookup(L, &TOOLS, i);
}
static void check_name(lua_State *L,int i) {
    if (!valid_name(L,i))
        luaL_error(L, "invalid or reserved global name");
}
static int env_write(lua_State *L) {
    check_name(L, 2);
    root(L, &USER);
    lua_pushvalue(L, 2);
    lua_pushvalue(L, 3);
    lua_rawset(L, -3);
    return 0;
}
static int safe_rawset(lua_State *L) {
    luaL_checktype(L, 1, LUA_TTABLE);
    luaL_checkany(L, 3);
    if (locked(L, 1))
        return readonly(L);
    lua_settop(L, 3);
    lua_rawset(L, 1);
    return 1;
}
static int safe_metatable(lua_State *L) {
    luaL_checktype(L, 1, LUA_TTABLE);
    luaL_checkany(L, 2);
    lua_settop(L, 2);
    if (luaL_getmetafield(L, 1, "__metatable") != LUA_TNIL)
        return readonly(L);
    if (!lua_isnil(L, 2)) {
        luaL_checktype(L, 2, LUA_TTABLE);
        lua_pushliteral(L, "__gc");
        lua_rawget(L, 2);
        if (!lua_isnil(L, -1))
            return luaL_error(L, "finalizers disabled");
        lua_pop(L, 1);
    }
    lua_setmetatable(L, 1);
    return 1;
}
static int text_load(lua_State *L) {
    int n = lua_gettop(L);
    if (!lua_isnoneornil(L, 3) && strcmp(luaL_checkstring(L, 3), "t") != 0)
        return luaL_error(L, "load only supports text mode");
    lua_settop(L, n > 3 ? 4 : 3);
    lua_pushliteral(L, "t");
    lua_replace(L, 3);
    lua_pushvalue(L, lua_upvalueindex(1));
    lua_insert(L, 1);
    lua_call(L, lua_gettop(L) - 1, LUA_MULTRET);
    return lua_gettop(L);
}
static void log_bytes(Vm *v, const char *p, size_t n) {
    if (n > sizeof v->console - v->printed)
        n = sizeof v->console - v->printed;
    if (n) memcpy(v->console + v->printed, p, n);
    v->printed += n;
}
static void log_str(Vm *v, const char *p, size_t n) {
    log_bytes(v, "\"", 1);
    size_t cap = n > 256 ? 256 : n;
    for (size_t i = 0; i < cap && v->printed < sizeof v->console; i++) {
        unsigned char c = (unsigned char)p[i];
        if (c == '"' || c == '\\') {
            char esc[2] = {'\\', (char)c};
            log_bytes(v, esc, 2);
        } else if (c == '\n') {
            log_bytes(v, "\\n", 2);
        } else if (c == '\r') {
            log_bytes(v, "\\r", 2);
        } else if (c == '\t') {
            log_bytes(v, "\\t", 2);
        } else if (c < 0x20 || c == 0x7f) {
            char hex[5];
            int k = snprintf(hex, sizeof hex, "\\x%02x", c);
            if (k > 0) log_bytes(v, hex, (size_t)k);
        } else {
            log_bytes(v, (const char *)&c, 1);
        }
    }
    if (n > cap) log_bytes(v, "...", 3);
    log_bytes(v, "\"", 1);
}
static int is_ident(const char *p, size_t n) {
    if (!n || n > 64) return 0;
    unsigned char c0 = (unsigned char)p[0];
    if (!((c0 >= 'a' && c0 <= 'z') || (c0 >= 'A' && c0 <= 'Z') || c0 == '_')) return 0;
    for (size_t i = 1; i < n; i++) {
        unsigned char c = (unsigned char)p[i];
        if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_'))
            return 0;
    }
    return 1;
}
static void log_val(lua_State *L, Vm *v, int i, int seen, int depth, int *left);
static void log_table(lua_State *L, Vm *v, int i, int seen, int depth, int *left) {
    i = lua_absindex(L, i);
    if (v->printed >= sizeof v->console) return;
    if (depth >= 4 || *left <= 0) {
        log_bytes(v, "{...}", 5);
        return;
    }
    luaL_checkstack(L, 8, NULL);
    lua_pushvalue(L, i);
    lua_rawget(L, seen);
    int cyclic = lua_toboolean(L, -1);
    lua_pop(L, 1);
    if (cyclic) {
        log_bytes(v, "<cycle>", 7);
        return;
    }
    lua_pushvalue(L, i);
    lua_pushboolean(L, 1);
    lua_rawset(L, seen);
    log_bytes(v, "{", 1);
    int entries = 0;
    lua_pushnil(L);
    while (lua_next(L, i)) {
        if (entries > 0) log_bytes(v, ", ", 2);
        if (entries >= 32 || *left <= 0 || v->printed >= sizeof v->console) {
            log_bytes(v, "...", 3);
            lua_pop(L, 2);
            break;
        }
        entries++;
        (*left)--;
        int k = lua_gettop(L) - 1;
        if (lua_type(L, k) == LUA_TSTRING) {
            size_t kn;
            const char *kp = lua_tolstring(L, k, &kn);
            if (is_ident(kp, kn)) {
                log_bytes(v, kp, kn);
            } else {
                log_bytes(v, "[", 1);
                log_str(v, kp, kn);
                log_bytes(v, "]", 1);
            }
        } else {
            log_bytes(v, "[", 1);
            log_val(L, v, k, seen, depth + 1, left);
            log_bytes(v, "]", 1);
        }
        log_bytes(v, " = ", 3);
        log_val(L, v, lua_gettop(L), seen, depth + 1, left);
        lua_pop(L, 1);
    }
    log_bytes(v, "}", 1);
    lua_pushvalue(L, i);
    lua_pushnil(L);
    lua_rawset(L, seen);
}
static void log_val(lua_State *L, Vm *v, int i, int seen, int depth, int *left) {
    i = lua_absindex(L, i);
    if (v->printed >= sizeof v->console) return;
    if (is_null(L, i)) {
        log_bytes(v, "null", 4);
        return;
    }
    switch (lua_type(L, i)) {
    case LUA_TNIL:
        log_bytes(v, "nil", 3);
        break;
    case LUA_TBOOLEAN: {
        const char *b = lua_toboolean(L, i) ? "true" : "false";
        log_bytes(v, b, strlen(b));
        break;
    }
    case LUA_TNUMBER: {
        char buf[64];
        int k = lua_isinteger(L, i)
            ? snprintf(buf, sizeof buf, "%lld", (long long)lua_tointeger(L, i))
            : snprintf(buf, sizeof buf, "%.14g", (double)lua_tonumber(L, i));
        if (k > 0) log_bytes(v, buf, (size_t)k);
        break;
    }
    case LUA_TSTRING: {
        size_t n;
        const char *p = lua_tolstring(L, i, &n);
        log_str(v, p, n);
        break;
    }
    case LUA_TTABLE:
        log_table(L, v, i, seen, depth, left);
        break;
    default: {
        const char *tn = luaL_typename(L, i);
        log_bytes(v, "<", 1);
        log_bytes(v, tn, strlen(tn));
        log_bytes(v, ">", 1);
        break;
    }
    }
}
static int capture(lua_State *L) {
    Vm *v = vm(L);
    if (v->pure || v->validating)
        return luaL_error(L, "print unavailable");
    int argc = lua_gettop(L);
    for (int i = 1; i <= argc && v->printed < sizeof v->console; i++) {
        if (i > 1)
            log_bytes(v, "\t", 1);
        if (is_null(L, i)) {
            log_bytes(v, "null", 4);
            continue;
        }
        if (lua_type(L, i) == LUA_TTABLE) {
            if (luaL_getmetafield(L, i, "__tostring") != LUA_TNIL) {
                lua_pop(L, 1);
            } else {
                lua_pushcfunction(L, json_encode);
                lua_pushvalue(L, i);
                if (lua_pcall(L, 1, 1, 0) == LUA_OK) {
                    Span s = span(L, -1);
                    log_bytes(v, s.p, s.n);
                    lua_pop(L, 1);
                } else {
                    lua_pop(L, 1);
                    lua_newtable(L);
                    int seen = lua_gettop(L);
                    int left = 128;
                    log_table(L, v, i, seen, 0, &left);
                    lua_pop(L, 1);
                }
                continue;
            }
        }
        size_t n;
        const char *p = luaL_tolstring(L, i, &n);
        log_bytes(v, p, n);
        lua_pop(L, 1);
    }
    log_bytes(v, "\n", 1);
    return 0;
}

/* IDs must not depend on hash iteration, pointers, or the process locale.
 * Traverse sorted names backwards so aliases encode under the first name. */
static void permanent(lua_State *L, int i, const char *name) {
    i = lua_absindex(L, i);
    root(L, &NAMES);
    lua_pushvalue(L, i);
    lua_setfield(L, -2, name);
    lua_pop(L, 1);
}
static int before(lua_State *L) {
    lua_pushboolean(L, strcmp(lua_tostring(L, 1), lua_tostring(L, 2)) < 0);
    return 1;
}
static void sort_permanents(lua_State *L) {
    root(L, &NAMES);
    int names = lua_gettop(L);
    lua_newtable(L);
    int ids = lua_gettop(L), n = 0;
    lua_pushnil(L);
    while (lua_next(L, names)) {
        lua_pop(L, 1);
        lua_pushvalue(L, -1);
        lua_rawseti(L, ids, ++n);
    }
    root(L, &BASE);
    lua_getfield(L, -1, "table");
    lua_getfield(L, -1, "sort");
    lua_pushvalue(L, ids);
    lua_pushcfunction(L, before);
    lua_call(L, 2, 0);
    lua_pop(L, 2);
    lua_newtable(L);
    int reverse = lua_gettop(L);
    for (int i = n; i > 0; i--) {
        lua_rawgeti(L, ids, i);
        lua_rawget(L, names);
        lua_pushvalue(L, -1);
        lua_rawseti(L, ids, i);
        lua_pushinteger(L, i);
        lua_rawset(L, reverse);
    }
    store(L, &REVERSE);
    store(L, &PERM);
    lua_pop(L, 1);
}
static void functions(lua_State *L, const char *name) {
    lua_pushnil(L);
    while (lua_next(L, -2)) {
        if (lua_isfunction(L, -1)) {
            const char *id = lua_pushfstring(L, "%s.%s", name, lua_tostring(L, -2));
            permanent(L, -2, id);
            lua_pop(L, 1);
        }
        lua_pop(L, 1);
    }
}
static void library(lua_State *L, const char *name, lua_CFunction open) {
    luaL_requiref(L, name, open, 0);
    if (vm(L)->pure && !strcmp(name, "math")) {
        lua_pushnil(L);
        lua_setfield(L, -2, "random");
        lua_pushnil(L);
        lua_setfield(L, -2, "randomseed");
    }
    functions(L, name);
    freeze(L, NULL, NULL);
    permanent(L, -1, name);
    lua_setfield(L, -2, name);
}
static int json_lib(lua_State *L) {
    lua_newtable(L);
    method(L, "encode", json_encode);
    method(L, "decode", json_decode);
    method(L, "array", json_array);
    lua_pushlightuserdata(L, &NULL_VALUE);
    lua_setfield(L, -2, "null");
    return 1;
}
#include "modules.inc"
static int cant_lib(lua_State *L) {
    lua_newtable(L);
    lua_pushboolean(L,0); lua_pushcclosure(L,import_module,1); lua_setfield(L,-2,"import");
    lua_pushboolean(L,1); lua_pushcclosure(L,import_module,1); lua_setfield(L,-2,"reload");
    lua_pushlightuserdata(L, &NULL_VALUE);
    lua_setfield(L, -2, "null");
    return 1;
}
static int resolve(lua_State *L);
static void initialize(lua_State *L) {
    lua_newtable(L);
    store(L, &USER);
    lua_newtable(L);
    store(L, &TOOLS);
    lua_newtable(L);
    store(L, &NAMES);
    candidates(L,(Span){0});
    lua_pushlightuserdata(L,&MODULE); permanent(L,-1,"#module/info"); lua_pop(L,1);
    lua_pushlightuserdata(L,&BASE); permanent(L,-1,"#locked"); lua_pop(L,1);
    lua_pushcfunction(L,readonly); permanent(L,-1,"#readonly"); lua_pop(L,1);
    lua_pushliteral(L, "");
    store(L, &PATHS);
    lua_pushlightuserdata(L, &NULL_VALUE);
    permanent(L, -1, "json.null");
    lua_pop(L, 1);
    lua_newtable(L);
    lua_pushboolean(L, 0);
    lua_setfield(L, -2, "__metatable");
    permanent(L, -1, "#array");
    store(L, &ARRAY);
    lua_pushcfunction(L, resolve);
    permanent(L, -1, "#mount/resolve");
    lua_pop(L, 1);
    luaopen_base(L);
    const char *remove[] = {"dofile", "loadfile", "collectgarbage", "warn", NULL};
    for (int i = 0; remove[i]; i++) {
        lua_pushnil(L);
        lua_setfield(L, -2, remove[i]);
    }
    method(L, "rawset", safe_rawset);
    method(L, "setmetatable", safe_metatable);
    method(L, "print", capture);
    lua_getfield(L, -1, "load");
    lua_pushcclosure(L, text_load, 1);
    lua_setfield(L, -2, "load");
    functions(L, "base");
    library(L, "string", luaopen_string);
    library(L, "table", luaopen_table);
    library(L, "math", luaopen_math);
    library(L, "utf8", luaopen_utf8);
    library(L, "coroutine", luaopen_coroutine);
    library(L, "json", json_lib);
    library(L, "cant", cant_lib);
    lua_pushliteral(L, "");
    lua_getmetatable(L, -1);
    lua_pushboolean(L, 0);
    lua_setfield(L, -2, "__metatable");
    lua_pop(L, 2);
    lua_newtable(L);
    lua_setfield(L, -2, "inputs");
    lua_newtable(L);
    freeze(L, env_index, env_write);
    permanent(L, -1, "_ENV");
    lua_pushvalue(L, -1);
    lua_rawseti(L, LUA_REGISTRYINDEX, LUA_RIDX_GLOBALS);
    lua_setfield(L, -2, "_G");
    store(L, &BASE);
}

static int continued(lua_State *L, int status, lua_KContext ctx) {
    (void)status;
    (void)ctx;
    if (vm(L)->req->op == DENY)
        return lua_error(L);
    return 1;
}
static int retired(lua_State *L) {
    return luaL_error(L, "retired-tool");
}
static int tool(lua_State *L) {
    Vm *v = vm(L);
    if (v->generation != lua_tointeger(L, lua_upvalueindex(1)))
        return retired(L);
    if (L != v->thread || !lua_isyieldable(L))
        return luaL_error(L, "tool requires evaluation thread");
    if (!lua_gettop(L))
        lua_newtable(L);
    if (lua_gettop(L) != 1)
        return luaL_error(L, "expected one JSON argument");
    json_encode(L);
    lua_pushvalue(L, lua_upvalueindex(2));
    v->calling = 1;
    return lua_yieldk(L, 2, 0, continued);
}
static void freeze_tree(lua_State *L) {
    luaL_checkstack(L, 8, NULL);
    lua_pushnil(L);
    while (lua_next(L, -2)) {
        if (lua_istable(L, -1)) {
            freeze_tree(L);
            freeze(L, NULL, NULL);
            lua_pushvalue(L, -2);
            lua_pushvalue(L, -2);
            lua_rawset(L, -5);
        }
        lua_pop(L, 1);
    }
}
static Span component(Span *s) {
    const char *dot = memchr(s->p, '.', s->n);
    Span part = {s->p, dot ? (size_t)(dot - s->p) : s->n};
    size_t n = part.n + (dot != NULL);
    s->p += n;
    s->n -= n;
    return part;
}
static void project(lua_State *L, Span paths) {
    Vm *v = vm(L);
    if (v->generation == LUA_MAXINTEGER)
        luaL_error(L, "generation limit");
    v->generation++;
    lua_newtable(L);
    int tree = lua_gettop(L);
    while (paths.n) {
        Span name = field(L, &paths), path = field(L, &paths);
        lua_pushvalue(L, tree);
        int first = 1;
        while (name.n) {
            push(L, component(&name));
            int k = lua_gettop(L);
            if (first && lookup(L, &BASE, k))
                luaL_error(L, "reserved capability");
            /* A new adapter or reply can collide with a persistent global or
             * imported module. Leave that entire root out of TOOLS until the
             * turn after the user clears it. Never shadow or evict USER. */
            if (first && lookup(L, &USER, k)) {
                lua_pop(L, 2);  /* existing value and key */
                break;
            }
            first = 0;
            lua_pushvalue(L, k);
            lua_rawget(L, k - 1);
            if (!name.n) {
                if (!lua_isnil(L, -1))
                    luaL_error(L, "duplicate capability");
                lua_pop(L, 1);
                lua_pushinteger(L, v->generation);
                push(L, path);
                lua_pushcclosure(L, tool, 2);
                lua_rawset(L, -3);
            } else {
                if (lua_isnil(L, -1)) {
                    lua_pop(L, 1);
                    lua_newtable(L);
                    lua_pushvalue(L, k);
                    lua_pushvalue(L, -2);
                    lua_rawset(L, k - 1);
                }
                if (!lua_istable(L, -1))
                    luaL_error(L, "capability prefix collision");
                lua_replace(L, k - 1);
                lua_pop(L, 1);
            }
        }
        lua_pop(L, 1);
    }
    freeze_tree(L);
    store(L, &TOOLS);
}
static int resolve(lua_State *L) {
    Vm *v = vm(L);
    if (v->pure || v->validating) {
        v->attempted = 1;
        return luaL_error(L, "tool unavailable");
    }
    Span name = span(L, 1);
    if (name.n && name.p[name.n-1]=='.') return luaL_error(L,"tool unavailable");
    root(L, &TOOLS);
    while (name.n && lua_istable(L, -1)) {
        push(L, component(&name));
        lua_gettable(L, -2);
        lua_remove(L, -2);
    }
    if (name.n || !lua_isfunction(L, -1))
        return luaL_error(L, "tool unavailable");
    return 1;
}

/* A prelude chunk receives the resolver as ... and returns exactly the
 * declared functions. No user globals or tool bindings during validation. */
static int mount_index(lua_State *L) {
    const char *key = lua_type(L, 2) == LUA_TSTRING ? lua_tostring(L, 2) : "";
    if (!strcmp(key, "_G") || !strcmp(key, "load") || !strcmp(key, "inputs") ||
        !strcmp(key, "print"))
        return 0;
    return lookup(L, &BASE, 2);
}
static void mounts(lua_State *L, Span data) {
    int serial = 0;
    lua_newtable(L);
    freeze(L, mount_index, NULL);
    permanent(L, -1, "#mount/env");
    int env = lua_gettop(L);
    while (data.n) {
        Span name = field(L, &data), source = field(L, &data);
        push(L, name);
        int key = lua_gettop(L);
        check_name(L, key);
        if (luaL_loadbufferx(L, source.p, source.n, "=prelude", "t"))
            lua_error(L);
        lua_pushvalue(L, env);
        lua_setupvalue(L, -2, 1);
        lua_pushcfunction(L, resolve);
        lua_call(L, 1, 1);
        int exports = lua_gettop(L);
        if (!lua_istable(L, exports) || lua_getmetatable(L, exports) || vm(L)->attempted)
            luaL_error(L, "expected plain prelude exports");
        uint32_t n = count(L, &data);
        lua_newtable(L);
        int copy = lua_gettop(L);
        for (uint32_t j = 0; j < n; j++) {
            push(L, field(L, &data));
            lua_pushvalue(L, -1);
            lua_rawget(L, exports);
            if (!lua_isfunction(L, -1) || lua_iscfunction(L, -1))
                luaL_error(L, "missing prelude function");
            const char *id = lua_pushfstring(L, "#mount/%d", serial++);
            permanent(L, -2, id);
            lua_pop(L, 1);
            lua_rawset(L, copy);
        }
        lua_pushnil(L);
        while (lua_next(L, exports)) {
            lua_pop(L, 1);
            if (!n--)
                luaL_error(L, "unexpected prelude export");
        }
        if (n)
            luaL_error(L, "invalid prelude exports");
        freeze(L, NULL, NULL);
        const char *id = lua_pushfstring(L, "#mount/%d", serial++);
        permanent(L, copy, id);
        lua_pop(L, 1);
        root(L, &BASE);
        lua_pushvalue(L, key);
        lua_pushvalue(L, copy);
        lua_rawset(L, -3);
        lua_settop(L, env);
    }
}
