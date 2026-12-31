/* Candidates are ephemeral. Only the fully validated export table and its
 * provenance enter USER, in a single raw assignment. An initializer sees
 * no globals; its functions resolve the live environment only after import. */
static char CANDIDATES, MODULE;
static void candidates(lua_State *L, Span data) {
    lua_newtable(L);
    while (data.n) {
        push(L, field(L, &data));
        lua_newtable(L);
        push(L, field(L, &data));
        lua_rawseti(L, -2, 1);
        push(L, field(L, &data));
        lua_rawseti(L, -2, 2);
        lua_rawset(L, -3);
    }
    store(L, &CANDIDATES);
}
static Span module_info(lua_State *L, int i) {
    if (!lua_getmetatable(L, i))
        return (Span){0};
    lua_rawgetp(L, -1, &MODULE);
    Span info = span(L, -1);
    lua_pop(L, 2);
    return info;
}
/* An alias of a module is an ordinary user binding, not a second import.
 * Only expose provenance (or allow reload) under its original global name. */
static Span bound_module_info(lua_State *L, int key) {
    Span name = span(L, key), info = module_info(L, -1);
    if (info.n <= name.n || memchr(info.p, '\n', info.n) != info.p + name.n ||
        memcmp(info.p, name.p, name.n))
        return (Span){0};
    return (Span){info.p + name.n + 1, info.n - name.n - 1};
}
static int import_module(lua_State *L) {
    luaL_checktype(L, 1, LUA_TSTRING);
    if (vm(L)->pure || vm(L)->validating)
        return luaL_error(L, "modules unavailable");
    check_name(L, 1);
    if (lookup(L, &USER, 1)) {
        if (!bound_module_info(L, 1).p)
            return luaL_error(L, "occupied module name");
        if (!lua_toboolean(L, lua_upvalueindex(1)))
            return 1;
        lua_pop(L, 1);
    }
    if (!lookup(L, &CANDIDATES, 1))
        return luaL_error(L, "module unavailable");
    int row = lua_gettop(L);
    lua_rawgeti(L, row, 1);
    Span src = span(L, -1);
    if (luaL_loadbufferx(L, src.p, src.n, "=module", "t"))
        return lua_error(L);
    int chunk = lua_gettop(L);
    lua_newtable(L);
    int env = lua_gettop(L);
    lua_pushvalue(L, env);
    lua_setupvalue(L, chunk, 1);
    lua_pushvalue(L, chunk);
    lua_call(L, 0, 1);
    if (lua_isnil(L, -1))
        lua_pop(L, 1);
    int exports = lua_gettop(L);
    if (!lua_istable(L, exports) || lua_getmetatable(L, exports))
        return luaL_error(L, "expected module export table");
    lua_newtable(L);
    int copy = lua_gettop(L);
    lua_pushvalue(L, 1);
    lua_pushliteral(L, "\n");
    lua_rawgeti(L, row, 2);
    lua_concat(L, 3);
    int info = lua_gettop(L);
    int n = 0;
    lua_pushnil(L);
    while (lua_next(L, exports)) {
        Span name = span(L, -2);
        if (++n > 128 || !name.n || name.n > 128 || !lua_isfunction(L, -1) ||
            lua_iscfunction(L, -1))
            return luaL_error(L, "invalid module export");
        for (size_t j = 0; j < name.n; j++) {
            char c = name.p[j];
            if (!(c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
                  (j && c >= '0' && c <= '9')))
                return luaL_error(L, "invalid export name");
        }
        lua_pushvalue(L, -2);
        lua_pushvalue(L, -2);
        lua_rawset(L, copy);
        lua_pushvalue(L, info);
        lua_pushliteral(L, "\n");
        push(L, name);
        lua_concat(L, 3);
        lua_replace(L, info);
        lua_pop(L, 1);
    }
    if (!n)
        return luaL_error(L, "empty module");
    lua_pushglobaltable(L);
    lua_setupvalue(L, chunk, 1);
    lua_pushvalue(L, copy);
    freeze(L, NULL, NULL);
    lua_getmetatable(L, -1);
    lua_pushvalue(L, info);
    lua_rawsetp(L, -2, &MODULE);
    lua_pop(L, 1);
    root(L, &USER);
    lua_pushvalue(L, 1);
    lua_pushvalue(L, -3);
    lua_rawset(L, -3);
    lua_pop(L, 1);
    return 1;
}
