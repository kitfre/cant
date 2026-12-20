# Janet 1.43.1

`janet.c` and `janet.h` are unmodified assets from the [upstream release](https://github.com/janet-lang/janet/releases/tag/v1.43.1), commit `b80a5a9d941028f20b87d22905c2bc8276f6b634`. `LICENSE` is the [MIT notice at that commit](https://github.com/janet-lang/janet/blob/b80a5a9d941028f20b87d22905c2bc8276f6b634/LICENSE). Retain the notices in the sources and distribute the license with binaries containing Janet.

SHA-256:

```
3c463fbd642bc4c670167dd95625da32eec348fb564bb5f83be33a23cb49e9e2  janet.c
406a4b7be7a517028a7ad6097f1271ccaf8c2d8f77e9be0dd169f8280ea68851  janet.h
16e31703a3ab5c4d3e35aa8bd607551911a9d981fbf0b5fbd832fe6eed4b70ca  LICENSE
```

Only the opt-in worker builds `crates/janet-vm`. Its build script verifies the pair before compiling with a target C compiler; it does not fetch sources or use a system Janet. The amalgamation embeds a boot image. The worker restricts exposed bindings and applies runtime sandbox flags, not a custom stripped-down build.

To update, resolve the release tag to its commit, download **both** named assets, and compare their SHA-256 values against the GitHub release API digests. Copy the license from the same commit. Review license, runtime, header, boot image and ABI changes together. Update these hashes, the pins in `crates/janet-vm/build.rs` and the version/build checks in `bridge.c`. Run the standalone VM tests and the feature-enabled worker integration tests before shipping the pair.
