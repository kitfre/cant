use sha2::{Digest, Sha256};
use std::{env, fs, path::Path};

fn main() {
    let upstream = Path::new("../../third-party/janet");
    // A compatibility stamp, not authentication. Include the registry and
    // validation policy as well as the pinned release and target ABI.
    let mut image = Sha256::new();
    image.update(b"cant-janet-image-v1\0");
    for (name, expected) in [
        (
            "janet.c",
            "3c463fbd642bc4c670167dd95625da32eec348fb564bb5f83be33a23cb49e9e2",
        ),
        (
            "janet.h",
            "406a4b7be7a517028a7ad6097f1271ccaf8c2d8f77e9be0dd169f8280ea68851",
        ),
    ] {
        let path = upstream.join(name);
        println!("cargo:rerun-if-changed={}", path.display());
        let digest = Sha256::digest(fs::read(&path).expect("read vendored Janet"));
        assert_eq!(
            format!("{digest:x}"),
            expected,
            "unexpected Janet {name} (see third-party/janet)"
        );
        image.update(digest);
    }
    for path in ["bridge.c", "mounts.inc", "modules.inc", "image.inc"] {
        println!("cargo:rerun-if-changed={path}");
        image.update(Sha256::digest(fs::read(path).expect("read Janet bridge")));
    }
    for key in [
        "TARGET",
        "CARGO_CFG_TARGET_ENDIAN",
        "CARGO_CFG_TARGET_POINTER_WIDTH",
    ] {
        image.update(env::var(key).expect("Cargo target ABI"));
        image.update([0]);
    }
    let out = env::var_os("OUT_DIR").expect("Cargo output directory");
    fs::write(Path::new(&out).join("image-abi"), image.finalize()).expect("write image ABI");
    // One include path and the release's default features in both TUs. In
    // particular, never toggle features under the precompiled boot image.
    let mut build = cc::Build::new();
    build.include(upstream);
    build.clone().file("bridge.c").compile("cant_janet_bridge");
    build
        .file(upstream.join("janet.c"))
        .warnings(false)
        .compile("janet");
    if env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("linux") {
        for name in ["m", "dl", "pthread"] {
            println!("cargo:rustc-link-lib={name}");
        }
    }
}
