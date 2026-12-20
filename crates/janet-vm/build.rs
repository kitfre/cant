use sha2::{Digest, Sha256};
use std::{env, fs, path::Path};

fn main() {
    let upstream = Path::new("../../third-party/janet");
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
    }
    println!("cargo:rerun-if-changed=bridge.c");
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
