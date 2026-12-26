//! Bounded TTL + LRU idempotency cache for Protocol v2 RPC commands.
//!
//! Protects mobile/remote retries on `POST /v2/rpc` (`Idempotency-Key` header) and
//! `/v2/ws` `request` frames (`idempotency_key` field) from duplicating side effects.

use cant_protocol::daemon::DaemonResponse;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub const MAX_IDEMPOTENCY_ENTRIES: usize = 2048;
pub const IDEMPOTENCY_TTL: Duration = Duration::from_secs(10 * 60);
pub const MAX_KEY_BYTES: usize = 128;

pub fn validate_key(key: &str) -> Result<(), &'static str> {
    if key.is_empty() || key.len() > MAX_KEY_BYTES {
        return Err("Idempotency-Key must be 1..=128 ASCII characters");
    }
    if !key.bytes().all(|b| b.is_ascii_graphic()) {
        return Err("Idempotency-Key must contain printable ASCII with no whitespace");
    }
    Ok(())
}

pub fn request_digest(bytes: &[u8]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hasher.finalize().into()
}

enum Slot {
    InFlight {
        generation: u64,
        digest: [u8; 32],
        started_at: Instant,
    },
    Completed {
        generation: u64,
        digest: [u8; 32],
        response: Box<DaemonResponse>,
        completed_at: Instant,
    },
}

impl Slot {
    fn generation(&self) -> u64 {
        match self {
            Slot::InFlight { generation, .. } | Slot::Completed { generation, .. } => *generation,
        }
    }
}

struct Inner {
    entries: HashMap<String, Slot>,
    order: VecDeque<(u64, String)>,
    next_generation: u64,
    capacity: usize,
    ttl: Duration,
}

impl Inner {
    fn prune_expired(&mut self, now: Instant) {
        let ttl = self.ttl;
        while let Some((entry_gen, front)) = self.order.front() {
            match self.entries.get(front) {
                None => {
                    self.order.pop_front();
                }
                Some(slot) if slot.generation() != *entry_gen => {
                    // Stale order entry from an aborted or overwritten earlier generation.
                    self.order.pop_front();
                }
                Some(Slot::Completed { completed_at, .. })
                    if now.saturating_duration_since(*completed_at) >= ttl =>
                {
                    if let Some((_, k)) = self.order.pop_front() {
                        self.entries.remove(&k);
                    }
                }
                Some(Slot::InFlight { started_at, .. })
                    if now.saturating_duration_since(*started_at) >= ttl =>
                {
                    if let Some((_, k)) = self.order.pop_front() {
                        self.entries.remove(&k);
                    }
                }
                Some(_) => break,
            }
        }
    }

    fn evict_if_full(&mut self) {
        while self.entries.len() >= self.capacity {
            let Some((entry_gen, oldest)) = self.order.pop_front() else {
                break;
            };
            if self
                .entries
                .get(&oldest)
                .is_some_and(|slot| slot.generation() == entry_gen)
            {
                self.entries.remove(&oldest);
            }
        }
    }

    fn compact_order_if_needed(&mut self) {
        let limit = self.capacity.saturating_mul(2);
        if self.order.len() > limit {
            self.order.retain(|(entry_gen, key)| {
                self.entries
                    .get(key)
                    .is_some_and(|slot| slot.generation() == *entry_gen)
            });
        }
    }
}

pub enum BeginOutcome {
    Proceed(IdempotencyGuard),
    Cached(Box<DaemonResponse>),
    Conflict(&'static str),
}

pub struct IdempotencyGuard {
    store: Arc<IdempotencyStore>,
    key: String,
    generation: u64,
    digest: [u8; 32],
    committed: bool,
}

impl IdempotencyGuard {
    /// Persist a successful response for replay. Domain errors are not cached so
    /// transient failures remain retryable.
    pub fn finish(mut self, response: &DaemonResponse) {
        self.committed = true;
        if matches!(response, DaemonResponse::Error { .. }) {
            self.store.abort(&self.key, self.generation, self.digest);
            return;
        }
        let mut inner = self.store.inner.lock().unwrap();
        if let Some(Slot::InFlight {
            generation, digest, ..
        }) = inner.entries.get(&self.key)
        {
            if *generation == self.generation && *digest == self.digest {
                inner.entries.insert(
                    self.key.clone(),
                    Slot::Completed {
                        generation: self.generation,
                        digest: self.digest,
                        response: Box::new(response.clone()),
                        completed_at: Instant::now(),
                    },
                );
            }
        }
    }
}

impl Drop for IdempotencyGuard {
    fn drop(&mut self) {
        if !self.committed {
            self.store.abort(&self.key, self.generation, self.digest);
        }
    }
}

pub struct IdempotencyStore {
    inner: Mutex<Inner>,
}

impl Default for IdempotencyStore {
    fn default() -> Self {
        Self::new()
    }
}

impl IdempotencyStore {
    pub fn new() -> Self {
        Self::with_limits(MAX_IDEMPOTENCY_ENTRIES, IDEMPOTENCY_TTL)
    }

    pub fn with_limits(capacity: usize, ttl: Duration) -> Self {
        Self {
            inner: Mutex::new(Inner {
                entries: HashMap::new(),
                order: VecDeque::new(),
                next_generation: 0,
                capacity: capacity.max(1),
                ttl,
            }),
        }
    }

    pub fn begin(
        self: &Arc<Self>,
        key: &str,
        request_bytes: &[u8],
    ) -> Result<BeginOutcome, &'static str> {
        validate_key(key)?;
        let digest = request_digest(request_bytes);
        let now = Instant::now();
        let mut inner = self.inner.lock().unwrap();
        inner.prune_expired(now);

        if let Some(slot) = inner.entries.get(key) {
            match slot {
                Slot::InFlight {
                    digest: existing, ..
                } => {
                    return Ok(if *existing == digest {
                        BeginOutcome::Conflict("Idempotency-Key request is already in flight")
                    } else {
                        BeginOutcome::Conflict("Idempotency-Key reused with a different request")
                    });
                }
                Slot::Completed {
                    digest: existing,
                    response,
                    completed_at,
                    ..
                } => {
                    if now.saturating_duration_since(*completed_at) < inner.ttl {
                        return Ok(if *existing == digest {
                            BeginOutcome::Cached(response.clone())
                        } else {
                            BeginOutcome::Conflict(
                                "Idempotency-Key reused with a different request",
                            )
                        });
                    }
                    inner.entries.remove(key);
                }
            }
        }

        inner.evict_if_full();
        inner.compact_order_if_needed();
        inner.next_generation = inner.next_generation.wrapping_add(1);
        let generation = inner.next_generation;
        inner.entries.insert(
            key.to_string(),
            Slot::InFlight {
                generation,
                digest,
                started_at: now,
            },
        );
        inner.order.push_back((generation, key.to_string()));
        Ok(BeginOutcome::Proceed(IdempotencyGuard {
            store: Arc::clone(self),
            key: key.to_string(),
            generation,
            digest,
            committed: false,
        }))
    }

    fn abort(&self, key: &str, generation: u64, digest: [u8; 32]) {
        let mut inner = self.inner.lock().unwrap();
        let matches = matches!(
            inner.entries.get(key),
            Some(Slot::InFlight {
                generation: g,
                digest: d,
                ..
            }) if *g == generation && *d == digest
        );
        if matches {
            inner.entries.remove(key);
            inner.compact_order_if_needed();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn caches_success_rejects_mismatch_and_clears_errors() {
        let store = Arc::new(IdempotencyStore::with_limits(8, Duration::from_secs(60)));
        let body = br#"{"type":"ping"}"#;
        let other = br#"{"type":"status"}"#;

        let BeginOutcome::Proceed(guard) = store.begin("req-1", body).unwrap() else {
            panic!("expected proceed");
        };
        // Concurrent in-flight request conflicts.
        assert!(matches!(
            store.begin("req-1", body).unwrap(),
            BeginOutcome::Conflict(_)
        ));
        guard.finish(&DaemonResponse::Ok);

        // Same key + same body returns cached Ok.
        assert!(matches!(
            store.begin("req-1", body).unwrap(),
            BeginOutcome::Cached(ref resp) if matches!(resp.as_ref(), DaemonResponse::Ok)
        ));
        // Same key + different body conflicts.
        assert!(matches!(
            store.begin("req-1", other).unwrap(),
            BeginOutcome::Conflict(_)
        ));

        // Error responses are not cached (retryable).
        let BeginOutcome::Proceed(err_guard) = store.begin("req-2", body).unwrap() else {
            panic!("expected proceed");
        };
        err_guard.finish(&DaemonResponse::Error {
            message: "transient".into(),
        });
        assert!(matches!(
            store.begin("req-2", body).unwrap(),
            BeginOutcome::Proceed(_)
        ));
    }

    #[test]
    fn aborted_retries_never_evict_live_generation_or_grow_order_unboundedly() {
        let store = Arc::new(IdempotencyStore::with_limits(2, Duration::from_secs(60)));
        let body = br#"{"type":"ping"}"#;

        // Abort "k1" many times to populate stale order entries and exercise compaction.
        for _ in 0..20 {
            let BeginOutcome::Proceed(g) = store.begin("k1", body).unwrap() else {
                panic!("expected proceed");
            };
            drop(g);
        }
        assert!(store.inner.lock().unwrap().order.len() <= 4);

        // Insert k2 (gen A) and k1 (gen B). Fill capacity = 2.
        let BeginOutcome::Proceed(g2) = store.begin("k2", body).unwrap() else {
            panic!("expected proceed k2");
        };
        g2.finish(&DaemonResponse::Ok);

        let BeginOutcome::Proceed(g1_live) = store.begin("k1", body).unwrap() else {
            panic!("expected proceed k1");
        };

        // Inserting k3 must evict oldest live entry (k2), NOT the newer in-flight k1!
        let BeginOutcome::Proceed(g3) = store.begin("k3", body).unwrap() else {
            panic!("expected proceed k3");
        };
        g3.finish(&DaemonResponse::Ok);

        // k1 must still be in flight (Conflict), not evicted by stale order entries.
        assert!(matches!(
            store.begin("k1", body).unwrap(),
            BeginOutcome::Conflict(_)
        ));
        g1_live.finish(&DaemonResponse::Ok);
        assert!(matches!(
            store.begin("k1", body).unwrap(),
            BeginOutcome::Cached(_)
        ));
    }

    #[test]
    fn rejects_invalid_keys() {
        assert!(validate_key("").is_err());
        assert!(validate_key("has space").is_err());
        assert!(validate_key("has\nnewline").is_err());
        assert!(validate_key(&"a".repeat(129)).is_err());
        assert!(validate_key("ok-key_123.abc").is_ok());
    }
}
