use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, env, fs, path::Path};

fn main() {
    let upstream = Path::new("../../third-party/lua");
    println!(
        "cargo:rerun-if-changed={}",
        upstream.join("README.md").display()
    );
    let manifest = fs::read_to_string(upstream.join("README.md")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(&manifest)),
        "0cfee861b018a664995737a5e1b86bc6c98bb70ea134e279b54b7a70ce26eb6a",
        "unexpected Lua manifest"
    );
    let mut files: BTreeSet<_> = fs::read_dir(upstream)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    files.remove("README.md");
    let mut image = Sha256::new();
    image.update(b"cant-lua-image-v1\0");
    let mut build = cc::Build::new();
    // Lua otherwise selects GCC's computed-goto extension on Clang too.
    build
        .include(upstream)
        .std("c99")
        .define("LUA_USE_JUMPTABLE", "0");
    for (expected, name) in manifest.lines().filter_map(|s| s.split_once("  ")) {
        assert!(files.remove(name), "missing Lua {name}");
        let path = upstream.join(name);
        println!("cargo:rerun-if-changed={}", path.display());
        let digest = Sha256::digest(fs::read(&path).unwrap());
        assert_eq!(format!("{digest:x}"), expected, "unexpected Lua {name}");
        if name != "LICENSE" {
            image.update(digest);
        }
        // No luaL_openlibs, package, debug, OS or I/O. Do not set LUA_USE_LINUX
        // or LUA_USE_MACOSX: both would enable platform extensions.
        if name.ends_with(".c")
            && !matches!(
                name,
                "linit.c" | "ldblib.c" | "loadlib.c" | "loslib.c" | "liolib.c"
            )
        {
            build.file(path);
        }
    }
    assert!(files.is_empty(), "unverified Lua files: {files:?}");
    for path in fs::read_dir(".")
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect::<BTreeSet<_>>()
    {
        if matches!(
            path.extension().and_then(|e| e.to_str()),
            Some("c" | "h" | "inc")
        ) {
            println!("cargo:rerun-if-changed={}", path.display());
            image.update(Sha256::digest(fs::read(path).unwrap()));
        }
    }
    for key in [
        "TARGET",
        "CARGO_CFG_TARGET_ENDIAN",
        "CARGO_CFG_TARGET_POINTER_WIDTH",
    ] {
        image.update(env::var(key).unwrap());
        image.update([0]);
    }
    fs::write(
        Path::new(&env::var_os("OUT_DIR").unwrap()).join("image-abi"),
        image.finalize(),
    )
    .unwrap();
    cc::Build::new()
        .include(upstream)
        .std("c99")
        .file("bridge.c")
        .compile("cant_lua_bridge");
    build.compile("cant_lua");
    if env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("linux") {
        println!("cargo:rustc-link-lib=m");
    }
}
