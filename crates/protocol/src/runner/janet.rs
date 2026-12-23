//! Backwards-compatible re-exports of the shared checkpoint wire protocol.
pub use super::checkpoint::{
    Accepted, Admission, Frontier, Issue, MountId, Offer, Outcome, Report, Start, Transfer,
    LEGACY_JANET_FD_ARG, MAX_BODY, MAX_BODY_HARD, MAX_HEADER, MAX_MOUNTS, VERSION,
};

/// Legacy Janet-specific flag spelling; `cant-janet-runner` accepts both
/// `--checkpoint-fd=` and `--janet-image-fd=`.
pub const FD_ARG: &str = LEGACY_JANET_FD_ARG;
