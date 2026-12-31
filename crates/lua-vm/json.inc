/* JSON tape (src/json.rs). Raw iteration only: a guest cannot synthesize
 * keys or values with __pairs, __len or __index at the host boundary. */
static int is_null(lua_State *L, int i) {
    return lua_islightuserdata(L, i) && lua_touserdata(L, i) == &NULL_VALUE;
}
static int marked(lua_State *L, int i) {
    if (!lua_getmetatable(L, i))
        return 0;
    root(L, &ARRAY);
    int yes = lua_rawequal(L, -1, -2);
    lua_pop(L, 2);
    return yes;
}
static int json_array(lua_State *L) {
    if (lua_isnone(L, 1))
        lua_newtable(L);
    luaL_checktype(L, 1, LUA_TTABLE);
    lua_settop(L, 1);
    if (marked(L, 1))
        return 1;
    if (lua_getmetatable(L, 1))
        return luaL_error(L, "array already has a metatable");
    root(L, &ARRAY);
    lua_setmetatable(L, 1);
    return 1;
}
static void unroll(lua_State *L, Span *s) {
    luaL_checkstack(L, 6, NULL);
    char t = tag(L, s);
    if (t == 'n')
        lua_pushlightuserdata(L, &NULL_VALUE);
    else if (t == 'a' || t == 'o') {
        uint32_t n = count(L, s);
        lua_createtable(L, t == 'a' ? n : 0, t == 'o' ? n : 0);
        if (t == 'a') {
            root(L, &ARRAY);
            lua_setmetatable(L, -2);
        }
        for (uint32_t j = 1; j <= n; j++) {
            if (t == 'a')
                lua_pushinteger(L, j);
            else
                push(L, field(L, s));
            unroll(L, s);
            lua_rawset(L, -3);
        }
    } else
        read_scalar(L, s, t);
}
static void decode(lua_State *L, Span text) {
    Span s = cant_lua_json(vm(L)->req->scratch, text, 0);
    if (!s.p)
        luaL_error(L, "invalid or oversized JSON");
    unroll(L, &s);
}
static int json_decode(lua_State *L) {
    luaL_checktype(L, 1, LUA_TSTRING);
    decode(L, span(L, 1));
    return 1;
}
static void roll(lua_State *L, int i, int depth, int *left) {
    if (depth > 64 || --*left < 0)
        luaL_error(L, "JSON nesting or node limit");
    luaL_checkstack(L, 8, NULL);
    if (is_null(L, i)) {
        byte(L, 'n');
        return;
    }
    if (!lua_istable(L, i)) {
        scalar(L, i);
        return;
    }
    if (locked(L, i))
        luaL_error(L, "cannot encode namespace");
    uint32_t n = 0, strings = 0;
    lua_Integer max = 0;
    lua_pushnil(L);
    while (lua_next(L, i)) {
        if (++n > (uint32_t)*left)
            luaL_error(L, "JSON node limit");
        if (lua_type(L, -2) == LUA_TSTRING)
            strings++;
        else if (lua_isinteger(L, -2) && lua_tointeger(L, -2) > 0) {
            if (lua_tointeger(L, -2) > max)
                max = lua_tointeger(L, -2);
        } else
            luaL_error(L, "invalid JSON table key");
        lua_pop(L, 1);
    }
    if (max || marked(L, i)) {
        if (strings || max != n)
            luaL_error(L, "mixed or sparse JSON array");
        byte(L, 'a');
        word(L, n);
        for (uint32_t j = 1; j <= n; j++) {
            lua_rawgeti(L, i, j);
            roll(L, lua_gettop(L), depth + 1, left);
            lua_pop(L, 1);
        }
    } else {
        byte(L, 'o');
        word(L, n);
        lua_pushnil(L);
        while (lua_next(L, i)) {
            emit(L, span(L, -2));
            roll(L, lua_gettop(L), depth + 1, left);
            lua_pop(L, 1);
        }
    }
}
static int json_encode(lua_State *L) {
    luaL_checkany(L, 1);
    Vm *v = vm(L);
    int left = 65536;
    v->out.n = 0;
    v->out.limit = 2 << 20;
    roll(L, 1, 0, &left);
    Span text = cant_lua_json(v->req->scratch, (Span){v->out.p, v->out.n}, 1);
    if (!text.p)
        return luaL_error(L, "invalid or oversized JSON value");
    push(L, text);
    return 1;
}
