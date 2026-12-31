/* Idle graph codec. Tables and Lua closures receive consecutive IDs before
 * descending. Cells have a separate ID space: recording just their values
 * would silently split mutable lexical state after a restart. GC is paused
 * throughout, including while reconstructing weak keys and metatables. */
typedef struct {
    Limits left;
    int objects, cells;
    uint32_t next, cell;
} Graph;
static Graph graph(lua_State *L) {
    lua_newtable(L);
    lua_newtable(L);
    return (Graph){vm(L)->req->limits, lua_gettop(L) - 1, lua_gettop(L), 0, 0};
}
static void visit(lua_State *L, Graph *g, size_t depth) {
    if (depth > g->left.depth)
        fail(L, DEPTH, "image depth limit");
    if (!g->left.nodes--)
        fail(L, NODES, "image node limit");
    luaL_checkstack(L, 12, NULL);
}
static void slots(lua_State *L, Graph *g, size_t n) {
    if (n > g->left.slots)
        fail(L, SLOTS, "image slot limit");
    g->left.slots -= n;
}
static int dump_bytes(lua_State *L, const void *p, size_t n, void *ud) {
    (void)L;
    return !append(ud, p, n);
}
static void patch(lua_State *L, size_t pos, uint32_t n) {
    memcpy(vm(L)->out.p + pos, &n, sizeof n);
}
static void save(lua_State *L, Graph *g, int i, size_t depth) {
    visit(L, g, depth);
    int t = lua_type(L, i);
    if (t == LUA_TNIL || t == LUA_TBOOLEAN || t == LUA_TNUMBER || t == LUA_TSTRING) {
        scalar(L, i);
        return;
    }
    if (lookup(L, &REVERSE, i)) {
        byte(L, 'P');
        word(L, (uint32_t)lua_tointeger(L, -1));
        lua_pop(L, 1);
        return;
    }
    lua_pushvalue(L, i);
    lua_rawget(L, g->objects);
    uint32_t id = (uint32_t)lua_tointeger(L, -1);
    lua_pop(L, 1);
    if (id) {
        byte(L, 'R');
        word(L, id);
        return;
    }
    lua_pushvalue(L, i);
    lua_pushinteger(L, ++g->next);
    lua_rawset(L, g->objects);
    Buffer *b = &vm(L)->out;
    if (t == LUA_TTABLE) {
        if (locked(L, i) && !module_info(L,i).p) {
            byte(L, 'X');
            return;
        } /* old tool namespace */
        byte(L, 'T');
        size_t pos = b->n;
        word(L, 0);
        uint32_t n = 0;
        lua_pushnil(L);
        while (lua_next(L, i)) {
            if (!depth)
                vm(L)->report->info = span(L, -2);
            slots(L, g, 2);
            n++;
            save(L, g, lua_gettop(L) - 1, depth + 1);
            save(L, g, lua_gettop(L), depth + 1);
            lua_pop(L, 1);
        }
        patch(L, pos, n);
        if (lua_getmetatable(L, i)) {
            lua_pushliteral(L, "__gc");
            lua_rawget(L, -2);
            if (!lua_isnil(L, -1))
                fail(L, UNSUPPORTED, "finalizer");
            lua_pop(L, 1);
            slots(L, g, 1);
            byte(L, 1);
            save(L, g, lua_gettop(L), depth + 1);
            lua_pop(L, 1);
        } else
            byte(L, 0);
    } else if (t == LUA_TFUNCTION && !lua_iscfunction(L, i)) {
        if (!g->left.defs--)
            fail(L, DEFS, "image definition limit");
        byte(L, 'F');
        size_t pos = b->n;
        word(L, 0);
        lua_pushvalue(L, i);
        if (lua_dump(L, dump_bytes, b, 0))
            fail(L, BYTES, "image byte limit");
        lua_pop(L, 1);
        patch(L, pos, (uint32_t)(b->n - pos - 4));
        for (int j = 1; lua_getupvalue(L, i, j); j++) {
            slots(L, g, 1);
            void *cell = lua_upvalueid(L, i, j);
            lua_rawgetp(L, g->cells, cell);
            uint32_t prior = (uint32_t)lua_tointeger(L, -1);
            lua_pop(L, 1);
            word(L, prior);
            if (!prior) {
                lua_pushinteger(L, ++g->cell);
                lua_rawsetp(L, g->cells, cell);
                save(L, g, lua_gettop(L), depth + 1);
            }
            lua_pop(L, 1);
        }
    } else if (lua_tocfunction(L, i) == tool || lua_tocfunction(L, i) == retired) {
        byte(L, 'Y');
    } else
        fail(L, UNSUPPORTED, lua_typename(L, t));
}
static void invalid(lua_State *L) {
    fail(L, INVALID, "invalid Lua image");
}
static void restore(lua_State *L, Graph *g, Span *s, size_t depth) {
    visit(L, g, depth);
    char t = tag(L, s);
    if (!depth && t != 'T')
        invalid(L);
    if (t == 'P') {
        root(L, &PERM);
        lua_rawgeti(L, -1, count(L, s));
        lua_remove(L, -2);
        if (lua_isnil(L, -1))
            invalid(L);
        return;
    }
    if (t == 'R') {
        lua_rawgeti(L, g->objects, count(L, s));
        if (lua_isnil(L, -1))
            invalid(L);
        return;
    }
    if (t == 'F') {
        if (!g->left.defs--)
            fail(L, DEFS, "image definition limit");
        Span code = field(L, s);
        /* Native bytecode: only after the Rust caller established provenance. */
        if (luaL_loadbufferx(L, code.p, code.n, "=image", "b"))
            invalid(L);
    } else if (t == 'T')
        lua_newtable(L);
    else if (t == 'X') {
        lua_newtable(L);
        freeze(L, retired, NULL);
    } else if (t == 'Y') {
        lua_pushnil(L);
        lua_pushcclosure(L, retired, 1);
    } else {
        read_scalar(L, s, t);
        return;
    }
    int i = lua_gettop(L);
    lua_pushvalue(L, i);
    lua_rawseti(L, g->objects, ++g->next);
    if (t == 'T') {
        uint32_t n = count(L, s);
        for (uint32_t j = 0; j < n; j++) {
            slots(L, g, 2);
            restore(L, g, s, depth + 1);
            if (lua_isnil(L,-1) || (lua_type(L,-1)==LUA_TNUMBER && isnan(lua_tonumber(L,-1))) || (!depth && !valid_name(L,lua_gettop(L)))) invalid(L);
            lua_pushvalue(L, -1);
            lua_rawget(L, i);
            if (!lua_isnil(L, -1))
                invalid(L);
            lua_pop(L, 1);
            restore(L, g, s, depth + 1);
            if (lua_isnil(L, -1))
                invalid(L);
            lua_rawset(L, i);
        }
        char mt = tag(L, s);
        if (mt) {
            if (!depth || mt != 1)
                invalid(L);
            slots(L, g, 1);
            restore(L, g, s, depth + 1);
            if (!lua_istable(L, -1))
                invalid(L);
            lua_pushliteral(L, "__gc");
            lua_rawget(L, -2);
            if (!lua_isnil(L, -1))
                invalid(L);
            lua_pop(L, 1);
            lua_setmetatable(L, i);
        }
    } else if (t == 'F') {
        for (int j = 1; lua_getupvalue(L, i, j); j++) {
            lua_pop(L, 1);
            slots(L, g, 1);
            uint32_t prior = count(L, s);
            if (prior) {
                if (prior > g->cell)
                    invalid(L);
                lua_rawgeti(L, g->cells, 2 * prior);
                lua_rawgeti(L, g->cells, 2 * prior + 1);
                lua_upvaluejoin(L, i, j, -2, (int)lua_tointeger(L, -1));
                lua_pop(L, 2);
            } else {
                uint32_t id = ++g->cell;
                lua_pushvalue(L, i);
                lua_rawseti(L, g->cells, 2 * id);
                lua_pushinteger(L, j);
                lua_rawseti(L, g->cells, 2 * id + 1);
                restore(L, g, s, depth + 1);
                lua_setupvalue(L, i, j);
            }
        }
    }
}

/* Bounded diagnostic walk. Charge an object once per binding, cutting off
 * expensive subgraphs rather than making a broken workspace uninspectable. */
static int measure(lua_State *L, const void *p, size_t n, void *ud) {
    (void)L;
    (void)p;
    size_t *size = ud;
    *size += n;
    return 0;
}
static size_t estimate(lua_State *L, int seen, int i, int depth, int *left) {
    if (!*left || depth > 128)
        return 0;
    --*left;
    luaL_checkstack(L, 10, NULL);
    if (lua_type(L, i) == LUA_TSTRING)
        return 5 + lua_rawlen(L, i);
    if (!lua_istable(L, i) && !lua_isfunction(L, i))
        return 9;
    if (lookup(L, &REVERSE, i)) {
        lua_pop(L, 1);
        return 8;
    }
    lua_pushvalue(L, i);
    lua_rawget(L, seen);
    int prior = lua_toboolean(L, -1);
    lua_pop(L, 1);
    if (prior)
        return 5;
    lua_pushvalue(L, i);
    lua_pushboolean(L, 1);
    lua_rawset(L, seen);
    int top = lua_gettop(L);
    size_t n = 16;
    if (lua_istable(L, i)) {
        lua_pushnil(L);
        while (*left && lua_next(L, i)) {
            n += estimate(L, seen, lua_gettop(L) - 1, depth + 1, left);
            n += estimate(L, seen, lua_gettop(L), depth + 1, left);
            lua_pop(L, 1);
        }
        lua_settop(L, top);
        if (lua_getmetatable(L, i)) {
            n += estimate(L, seen, top + 1, depth + 1, left);
            lua_pop(L, 1);
        }
    } else if (!lua_iscfunction(L, i)) {
        lua_pushvalue(L, i);
        lua_dump(L, measure, &n, 0);
        lua_pop(L, 1);
        size_t cost = n / 128;
        *left = cost < (size_t)*left ? *left - (int)cost : 0;
        for (int j = 1; *left && lua_getupvalue(L, i, j); j++) {
            n += estimate(L, seen, lua_gettop(L), depth + 1, left);
            lua_pop(L, 1);
        }
    }
    return n;
}
static void inspect(lua_State *L) {
    int total = 500000;
    root(L, &USER);
    lua_pushnil(L);
    while (lua_next(L, -2)) {
        emit(L, span(L, -2));
        const char *ty = is_null(L,-1)?"null":luaL_typename(L, -1);
        emit(L, (Span){ty, strlen(ty)});
        emit(L, bound_module_info(L, -2));
        int budget = total > 65536 ? 65536 : total, left = budget;
        lua_newtable(L);
        int seen = lua_gettop(L);
        uint64_t n = estimate(L, seen, seen - 1, 0, &left);
        total -= budget - left;
        put(L, &n, sizeof n);
        lua_pop(L, 2);
    }
}
