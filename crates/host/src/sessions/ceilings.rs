//! Observed compaction-ceiling probing, peak tracking, and context-usage enrichment.

use super::*;

impl SessionManager {
    /// Resolve once at runtime launch, before taking the lifecycle fence. A new process
    /// at the same path may be a different version, so never reuse another launch's probe.
    pub(super) async fn resolve_driver_version(
        &self,
        driver: InteractiveDriver,
        init_version: Option<String>,
        stop: &CancellationToken,
    ) -> Option<String> {
        if let Some(v) = init_version
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(v.to_string());
        }
        let (program, prefix) = match driver {
            InteractiveDriver::Agy => (&self.launch.agy.program, &self.launch.agy.prefix_args),
            InteractiveDriver::Pi => (&self.launch.pi.program, &self.launch.pi.prefix_args),
            InteractiveDriver::Codex => {
                (&self.launch.codex.program, &self.launch.codex.prefix_args)
            }
        };
        if !prefix.is_empty() {
            return Some(compaction::UNKNOWN_DRIVER_VERSION.to_string());
        }
        let probed = tokio::select! {
            biased;
            _ = stop.cancelled() => return None,
            probed = compaction::probe_cli_version(program) => probed,
        };
        Some(probed.unwrap_or_else(|| compaction::UNKNOWN_DRIVER_VERSION.to_string()))
    }

    /// Ownership check, observation enqueue and publication are one lifecycle operation.
    /// Only short, synchronous mutations and nonblocking sends belong in `commit`.
    pub(super) fn with_active_turn(
        &self,
        id: &str,
        stamp: TurnStamp,
        commit: impl FnOnce(&mut SessionEntry),
    ) {
        let _gate = self.gate();
        let mut inner = self.inner.lock().unwrap();
        if let Some(entry) = inner.sessions.get_mut(id).filter(|e| {
            e.runtime.owns(stamp)
                && e.runtime.active()
                && e.summary.status != SessionStatus::Stopped
        }) {
            commit(entry);
        }
    }

    pub(super) fn lookup_observed_ceiling(
        &self,
        driver: &str,
        driver_version: &str,
        model: &str,
        context_window: u64,
    ) -> Option<std::num::NonZeroU64> {
        let model = model.trim();
        let driver_version = driver_version.trim();
        if model.is_empty()
            || driver_version.is_empty()
            || context_window == 0
            || i64::try_from(context_window).is_err()
        {
            return None;
        }
        let key = CompactionCeilingKey {
            driver: driver.trim().to_ascii_lowercase(),
            driver_version: driver_version.to_string(),
            model: model.to_string(),
            context_window,
        };
        self.compaction_ceilings
            .lock()
            .unwrap()
            .persisted
            .get(&key)
            .filter(|row| row.source == CompactionCeilingSource::Observed)
            .and_then(|row| std::num::NonZeroU64::new(row.ceiling_tokens.min(context_window)))
    }

    /// Only an accepted calibration warrants a post-compaction checkpoint.
    pub(super) fn apply_peak_action(
        &self,
        driver: &str,
        version: &str,
        action: compaction::PeakSampleAction,
    ) -> bool {
        use compaction::PeakSampleAction;
        match action {
            PeakSampleAction::CalibrateObserved {
                model,
                context_window,
                ceiling_tokens,
            } => self.record_observed_ceiling(
                driver,
                version,
                &model,
                context_window,
                ceiling_tokens,
                false,
            ),
            PeakSampleAction::MaybeBumpObserved {
                model,
                context_window,
                used_tokens,
            } => {
                self.maybe_bump_observed_ceiling(
                    driver,
                    version,
                    &model,
                    context_window,
                    used_tokens,
                );
                false
            }
            PeakSampleAction::None => false,
        }
    }

    /// Record an observed compaction ceiling with strict bounds pre-validation, ordered persistence,
    /// and single-drop regression protection for heuristic drops below an existing proven ceiling.
    pub(super) fn record_observed_ceiling(
        &self,
        driver: &str,
        driver_version: &str,
        model: &str,
        context_window: u64,
        ceiling_tokens: u64,
        explicit_harness_signal: bool,
    ) -> bool {
        let driver = driver.trim().to_ascii_lowercase();
        let driver_version = driver_version.trim().to_string();
        let model = model.trim().to_string();
        let clamped = ceiling_tokens.min(context_window);
        let probe_row = CompactionCeilingRow {
            driver: driver.clone(),
            driver_version: driver_version.clone(),
            model: model.clone(),
            context_window,
            ceiling_tokens: clamped,
            source: CompactionCeilingSource::Observed,
            observed_at_ms: now_ms(),
        };
        if crate::store::validate_compaction_ceiling_row(&probe_row).is_err() {
            return false;
        }
        let key = probe_row.key();
        let mut state = self.compaction_ceilings.lock().unwrap();
        let existing = state.persisted.get(&key).cloned();

        let (next_ceiling, prev_ts) = match existing {
            Some(ref prev)
                if prev.source == CompactionCeilingSource::Observed
                    && clamped < prev.ceiling_tokens
                    && !explicit_harness_signal =>
            {
                // Protect against single noisy lower drops overwriting a higher proven ceiling:
                // require a second confirming drop before lowering the persisted observed value.
                match state.pending_lower.get(&key).copied() {
                    None => {
                        state.pending_lower.insert(key, clamped);
                        return false;
                    }
                    Some(prev_cand) => {
                        state.pending_lower.remove(&key);
                        (
                            prev_cand.max(clamped).min(prev.ceiling_tokens),
                            prev.observed_at_ms,
                        )
                    }
                }
            }
            Some(ref prev) => {
                state.pending_lower.remove(&key);
                (clamped, prev.observed_at_ms)
            }
            None => {
                state.pending_lower.remove(&key);
                (clamped, 0)
            }
        };

        let ts = now_ms().max(prev_ts.saturating_add(1));
        let row = CompactionCeilingRow {
            driver,
            driver_version,
            model,
            context_window,
            ceiling_tokens: next_ceiling,
            source: CompactionCeilingSource::Observed,
            observed_at_ms: ts,
        };
        if crate::store::validate_compaction_ceiling_row(&row).is_err() {
            return false;
        }
        state.persisted.insert(row.key(), row.clone());
        // Enqueue non-blocking StoreOp while holding the per-key state lock so SQLite receives
        // updates in the exact same order as the in-memory map.
        if let Some(ref store) = self.store {
            store.send(StoreOp::UpsertCompactionCeiling(row));
        }
        true
    }

    pub(super) fn maybe_bump_observed_ceiling(
        &self,
        driver: &str,
        driver_version: &str,
        model: &str,
        context_window: u64,
        used_tokens: u64,
    ) {
        let driver = driver.trim().to_ascii_lowercase();
        let driver_version = driver_version.trim().to_string();
        let model = model.trim().to_string();
        let probe_row = CompactionCeilingRow {
            driver: driver.clone(),
            driver_version: driver_version.clone(),
            model: model.clone(),
            context_window,
            ceiling_tokens: used_tokens,
            source: CompactionCeilingSource::Observed,
            observed_at_ms: now_ms(),
        };
        if crate::store::validate_compaction_ceiling_row(&probe_row).is_err() {
            return;
        }
        let key = probe_row.key();
        let mut state = self.compaction_ceilings.lock().unwrap();
        // A second lower peak can exceed the first candidate. Only reaching the
        // proven ceiling refutes the lower range before another drop confirms it.
        if state
            .persisted
            .get(&key)
            .is_some_and(|row| used_tokens >= row.ceiling_tokens)
        {
            state.pending_lower.remove(&key);
        }
        if let Some(row) = state.persisted.get_mut(&key) {
            if row.source == CompactionCeilingSource::Observed && used_tokens > row.ceiling_tokens {
                let ts = now_ms().max(row.observed_at_ms.saturating_add(1));
                if i64::try_from(ts).is_err() {
                    return;
                }
                row.ceiling_tokens = used_tokens;
                row.observed_at_ms = ts;
                let updated = row.clone();
                if let Some(ref store) = self.store {
                    store.send(StoreOp::UpsertCompactionCeiling(updated));
                }
            }
        }
    }

    pub(super) fn enrich_context_usage(
        &self,
        usage: &mut ContextUsage,
        driver: &str,
        driver_version: &str,
        config: &compaction::DriverCompactionConfig,
    ) {
        let observed = usage.model.as_deref().and_then(|m| {
            self.lookup_observed_ceiling(driver, driver_version, m, usage.context_window.get())
        });
        let resolved = compaction::resolve_effective_ceiling(usage, config, observed);
        usage.set_compaction_ceiling(resolved);
    }
}
