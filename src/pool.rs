//! Multi-account scheduling engine (`manual` | `failover` | `round_robin` | `least_recently_used`)
//! with prompt-cache `sticky_session` affinity and failover deduplication.

use std::collections::{HashMap, VecDeque};

use hya_bundle_sdk::provider_account_pool_exhausted;
use hya_bundle_sdk::wire::bundle::{
    AccountCandidate, ProviderAccountSelectInput, ProviderAccountSelectOutcome,
    ProviderAttemptObservation,
};

use crate::config::{EffectivePolicy, PoolMode, SwitchConfig};
use crate::health::{PendingOp, PersistedPoolState};

const MAX_STICKY_ENTRIES: usize = 1024;
const MAX_RECORDED_FAILURE_ATTEMPTS: usize = 65_536;
const MAX_COMPLETED_FAILURE_ATTEMPTS: usize = 4_096;
const ATTEMPT_DEDUP_TTL_MS: u64 = 3_600_000;

/// Origin of a failure notification for an `attempt_id`.
///
/// Each failed provider attempt produces at most two notifications:
/// - `SelectLastError`: synchronous retry hook `provider.select_account(last_error)`
/// - `AttemptConduit`: asynchronous `provider.attempt` observe conduit
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FailureSource {
    SelectLastError,
    AttemptConduit,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RecordedFailureAttempt {
    recorded_at_ms: u64,
    source: FailureSource,
}

/// Core in-memory pool engine combining persisted health/overrides with ephemeral
/// session stickiness, LRU dispatch reservation, and round-robin cursors.
#[derive(Debug, Default)]
pub struct PoolEngine {
    pub state: PersistedPoolState,
    pub state_version: u64,
    pub loaded_from_storage: bool,
    pub config: SwitchConfig,
    pub config_error: Option<String>,
    /// Monotonic generation incremented on every persisted state mutation.
    pub mutation_gen: u64,
    /// Highest `mutation_gen` confirmed persisted to `host.BundleStorage`.
    pub flushed_gen: u64,
    /// Ordered log of un-flushed mutations `(gen, op)` replayed onto fresh remote state on CAS conflict.
    pending_ops: VecDeque<(u64, PendingOp)>,
    /// Bounded `(session_key, provider) -> account_id` affinity map.
    sticky: HashMap<(String, String), String>,
    sticky_order: VecDeque<(String, String)>,
    /// Round-robin cursor per provider.
    rr_cursor: HashMap<String, usize>,
    /// In-memory dispatch reservation timestamps `(last_selected_ms, select_seq)` per
    /// `(provider, account_id)`, kept separate from completion `last_used_ms` so concurrent
    /// `least_recently_used` dispatches spread across idle accounts instead of clustering.
    last_selected: HashMap<(String, String), (u64, u64)>,
    select_seq: u64,
    /// Active unpaired failure attempts (`attempt_id -> (recorded_at_ms, first_source)`).
    ///
    /// Once both distinct sources (`SelectLastError` and `AttemptConduit`) have observed an
    /// `attempt_id`, the entry is removed immediately so paired retries consume zero long-term
    /// slots. Unpaired single-sided failures (terminal errors, `mid_stream_error`) expire after
    /// `ATTEMPT_DEDUP_TTL_MS` and are capped at `MAX_RECORDED_FAILURE_ATTEMPTS`.
    recorded_failure_attempts: HashMap<String, RecordedFailureAttempt>,
    /// Insertion-ordered queues per first-seen source for O(1) amortized TTL expiry and
    /// capacity eviction (preferring unpaired conduit entries over active retry hooks).
    recorded_select_order: VecDeque<String>,
    recorded_conduit_order: VecDeque<String>,
    /// Small bounded guard for recently paired `attempt_id`s to absorb stray duplicate
    /// deliveries without consuming capacity in `recorded_failure_attempts`.
    completed_failure_attempts: HashMap<String, u64>,
    completed_failure_order: VecDeque<String>,
    /// High-water timestamp of the newest entry ever evicted strictly due to capacity pressure
    /// (above `MAX_RECORDED_FAILURE_ATTEMPTS` live unpaired attempts within `ATTEMPT_DEDUP_TTL_MS`),
    /// guarding against stale out-of-order observations from before the eviction horizon.
    oldest_tracked_failure_ms: Option<u64>,
}

impl PoolEngine {
    /// Whether there are un-flushed local mutations waiting to be persisted.
    pub fn is_dirty(&self) -> bool {
        self.mutation_gen > self.flushed_gen
    }

    /// Number of pending un-flushed operations (useful for tests/diagnostics).
    #[cfg(test)]
    pub fn pending_ops_len(&self) -> usize {
        self.pending_ops.len()
    }

    /// Number of currently tracked unpaired failure `attempt_id`s (useful for tests/diagnostics).
    #[cfg(test)]
    pub fn active_failure_dedup_len(&self) -> usize {
        self.recorded_failure_attempts.len()
    }

    /// High-water eviction timestamp set only when capacity overflow evicts a live entry.
    #[cfg(test)]
    pub fn oldest_tracked_failure_ms(&self) -> Option<u64> {
        self.oldest_tracked_failure_ms
    }

    /// Apply a mutation immediately to the in-memory state and append it to the pending op log.
    pub fn record_op(&mut self, op: PendingOp) {
        op.apply(&mut self.state);
        self.mutation_gen = self.mutation_gen.saturating_add(1);
        self.pending_ops.push_back((self.mutation_gen, op));
    }

    /// Rebase all un-flushed pending operations onto a fresh remote snapshot from `BundleStorage`.
    pub fn rebase_on_remote(&mut self, mut remote: PersistedPoolState, remote_version: u64) {
        for (_, op) in &self.pending_ops {
            op.apply(&mut remote);
        }
        self.state = remote;
        self.state_version = remote_version;
    }

    /// Record that all mutations up through `committed_gen` were committed at `new_version`.
    ///
    /// Any newer mutations appended while `PutState` was in flight remain queued and keep
    /// `is_dirty() == true` so the caller flushes them on the next iteration.
    pub fn mark_flushed(&mut self, committed_gen: u64, new_version: u64) {
        self.state_version = new_version;
        if committed_gen > self.flushed_gen {
            self.flushed_gen = committed_gen;
        }
        while self
            .pending_ops
            .front()
            .is_some_and(|(g, _)| *g <= self.flushed_gen)
        {
            self.pending_ops.pop_front();
        }
    }

    /// Atomically claim a failure `attempt_id` from `source` for recording at `now_ms`.
    ///
    /// Returns `true` if this failure has not been recorded yet (and tracks it), or `false` if
    /// this exact `attempt_id` was already applied (or is stale past a capacity-eviction horizon).
    ///
    /// Two-layer bounded deduplication:
    /// 1. Active unpaired attempts (`recorded_failure_attempts`) hold up to
    ///    `MAX_RECORDED_FAILURE_ATTEMPTS` (65,536) entries and expire entries only once older
    ///    than `ATTEMPT_DEDUP_TTL_MS` (1 hour). When the second distinct source arrives for an
    ///    `attempt_id`, the pair completes and its entry is immediately removed from the active
    ///    table (moved to the small bounded `completed_failure_attempts` guard for stray
    ///    duplicate deliveries).
    /// 2. If capacity-based eviction ever occurs (more than 65,536 live unpaired failures within
    ///    1 hour), unpaired `AttemptConduit` entries are evicted before active `SelectLastError`
    ///    retries, and `oldest_tracked_failure_ms` advances to guard against stale observations.
    fn claim_failure_attempt(
        &mut self,
        attempt_id: &str,
        source: FailureSource,
        now_ms: u64,
    ) -> bool {
        if attempt_id.is_empty() {
            return true;
        }

        self.prune_expired_failure_attempts(now_ms);

        if self.completed_failure_attempts.contains_key(attempt_id) {
            return false;
        }

        if let Some(&existing) = self.recorded_failure_attempts.get(attempt_id) {
            if existing.source != source {
                // Both distinct sources have now observed this attempt: remove from the active
                // dedup table immediately so paired retries consume zero long-term capacity.
                self.recorded_failure_attempts.remove(attempt_id);
                self.record_completed_failure_attempt(attempt_id, now_ms);
            }
            return false;
        }

        if self
            .oldest_tracked_failure_ms
            .is_some_and(|watermark| now_ms < watermark)
        {
            return false;
        }

        while self.recorded_failure_attempts.len() >= MAX_RECORDED_FAILURE_ATTEMPTS {
            let evicted_ts = Self::evict_oldest_from_queue(
                &mut self.recorded_conduit_order,
                &mut self.recorded_failure_attempts,
                FailureSource::AttemptConduit,
            )
            .or_else(|| {
                Self::evict_oldest_from_queue(
                    &mut self.recorded_select_order,
                    &mut self.recorded_failure_attempts,
                    FailureSource::SelectLastError,
                )
            });
            if let Some(ts) = evicted_ts {
                self.oldest_tracked_failure_ms = Some(
                    self.oldest_tracked_failure_ms
                        .map_or(ts, |prev| prev.max(ts)),
                );
            } else {
                // Defensive fallback: unreachable as long as every live key is queued.
                self.recorded_failure_attempts.clear();
                break;
            }
        }

        let owned = attempt_id.to_owned();
        self.recorded_failure_attempts.insert(
            owned.clone(),
            RecordedFailureAttempt {
                recorded_at_ms: now_ms,
                source,
            },
        );
        match source {
            FailureSource::SelectLastError => {
                self.recorded_select_order.push_back(owned);
                Self::compact_order_queue(
                    &mut self.recorded_select_order,
                    &self.recorded_failure_attempts,
                    FailureSource::SelectLastError,
                );
            }
            FailureSource::AttemptConduit => {
                self.recorded_conduit_order.push_back(owned);
                Self::compact_order_queue(
                    &mut self.recorded_conduit_order,
                    &self.recorded_failure_attempts,
                    FailureSource::AttemptConduit,
                );
            }
        }
        true
    }

    fn prune_expired_failure_attempts(&mut self, now_ms: u64) {
        Self::prune_expired_queue(
            &mut self.recorded_select_order,
            &mut self.recorded_failure_attempts,
            FailureSource::SelectLastError,
            now_ms,
        );
        Self::prune_expired_queue(
            &mut self.recorded_conduit_order,
            &mut self.recorded_failure_attempts,
            FailureSource::AttemptConduit,
            now_ms,
        );
        while let Some(front) = self.completed_failure_order.front() {
            match self.completed_failure_attempts.get(front) {
                Some(&completed_at_ms)
                    if now_ms.saturating_sub(completed_at_ms) < ATTEMPT_DEDUP_TTL_MS =>
                {
                    break;
                }
                _ => {
                    if let Some(id) = self.completed_failure_order.pop_front() {
                        self.completed_failure_attempts.remove(&id);
                    }
                }
            }
        }
    }

    fn prune_expired_queue(
        queue: &mut VecDeque<String>,
        live: &mut HashMap<String, RecordedFailureAttempt>,
        source: FailureSource,
        now_ms: u64,
    ) {
        while let Some(front) = queue.front() {
            match live.get(front) {
                Some(entry) if entry.source == source => {
                    if now_ms.saturating_sub(entry.recorded_at_ms) >= ATTEMPT_DEDUP_TTL_MS {
                        if let Some(id) = queue.pop_front() {
                            live.remove(&id);
                        }
                    } else {
                        break;
                    }
                }
                _ => {
                    // Already paired and removed early; skip lazily.
                    queue.pop_front();
                }
            }
        }
    }

    fn evict_oldest_from_queue(
        queue: &mut VecDeque<String>,
        live: &mut HashMap<String, RecordedFailureAttempt>,
        source: FailureSource,
    ) -> Option<u64> {
        while let Some(id) = queue.pop_front() {
            if live.get(&id).is_some_and(|entry| entry.source == source)
                && let Some(removed) = live.remove(&id)
            {
                return Some(removed.recorded_at_ms);
            }
        }
        None
    }

    fn compact_order_queue(
        queue: &mut VecDeque<String>,
        live: &HashMap<String, RecordedFailureAttempt>,
        source: FailureSource,
    ) {
        let limit = live.len().saturating_mul(2).max(1024);
        if queue.len() > limit {
            queue.retain(|id| live.get(id).is_some_and(|entry| entry.source == source));
        }
    }

    fn record_completed_failure_attempt(&mut self, attempt_id: &str, now_ms: u64) {
        if self.completed_failure_attempts.contains_key(attempt_id) {
            return;
        }
        while self.completed_failure_order.len() >= MAX_COMPLETED_FAILURE_ATTEMPTS {
            if let Some(evicted) = self.completed_failure_order.pop_front() {
                self.completed_failure_attempts.remove(&evicted);
            }
        }
        let owned = attempt_id.to_owned();
        self.completed_failure_attempts
            .insert(owned.clone(), now_ms);
        self.completed_failure_order.push_back(owned);
    }

    /// Whether `candidate` matches a user-supplied reference (by `account_id` or `label`).
    pub fn matches_ref(candidate: &AccountCandidate, reference: &str) -> bool {
        candidate.account_id == reference
            || candidate
                .label
                .as_deref()
                .is_some_and(|label| label == reference)
    }

    /// Resolve a user-supplied account reference (ID or label) against host candidates.
    pub fn resolve_candidate<'a>(
        candidates: &'a [AccountCandidate],
        reference: &str,
    ) -> Option<&'a AccountCandidate> {
        candidates
            .iter()
            .find(|c| c.account_id == reference)
            .or_else(|| {
                candidates
                    .iter()
                    .find(|c| c.label.as_deref() == Some(reference))
            })
    }

    /// Check whether `candidate` is disabled under `policy`.
    pub fn is_disabled(candidate: &AccountCandidate, policy: &EffectivePolicy) -> bool {
        policy
            .disabled
            .iter()
            .any(|d| Self::matches_ref(candidate, d))
    }

    /// Compute the effective policy for `provider`.
    pub fn effective_policy(&self, provider: &str) -> EffectivePolicy {
        self.config
            .effective_policy(provider, self.state.overrides.get(provider))
    }

    /// Order host candidates according to `policy.order` plus any unlisted accounts.
    ///
    /// When `policy.order` is empty, `preferred_account` (if any) and the host's `active`
    /// account are placed first so default failover naturally starts on the active account.
    pub fn ordered_candidates<'a>(
        candidates: &'a [AccountCandidate],
        policy: &EffectivePolicy,
    ) -> Vec<&'a AccountCandidate> {
        let mut out: Vec<&'a AccountCandidate> = Vec::with_capacity(candidates.len());
        let included = |cand: &AccountCandidate, list: &[&AccountCandidate]| -> bool {
            list.iter().any(|c| c.account_id == cand.account_id)
        };

        if !policy.order.is_empty() {
            for entry in &policy.order {
                if let Some(cand) = Self::resolve_candidate(candidates, entry)
                    && !included(cand, &out)
                {
                    out.push(cand);
                }
            }
        } else {
            if let Some(pref) = &policy.preferred_account
                && let Some(cand) = Self::resolve_candidate(candidates, pref)
                && !included(cand, &out)
            {
                out.push(cand);
            }
            for cand in candidates {
                if cand.active && !included(cand, &out) {
                    out.push(cand);
                }
            }
        }

        for cand in candidates {
            if !included(cand, &out) {
                out.push(cand);
            }
        }
        out
    }

    /// Select an account for a `provider.select_account` intercept hook.
    ///
    /// Returns `(outcome, state_changed)`.
    pub fn select_account(
        &mut self,
        session_id: Option<&str>,
        input: &ProviderAccountSelectInput,
        now_ms: u64,
    ) -> (Option<ProviderAccountSelectOutcome>, bool) {
        let policy = self.effective_policy(&input.provider);
        let session_key = session_id
            .filter(|s| !s.is_empty())
            .unwrap_or(&input.root_session)
            .to_owned();
        let mut changed = false;

        // If this is a retry attempt (`attempt > 0`), ensure the failure on the previously
        // tried account is recorded before picking the next candidate, deduplicated strictly
        // by host-generated `attempt_id` so intercept-first and conduit-first orderings never
        // double-count a single attempt and concurrent sessions never suppress each other.
        if input.attempt > 0
            && let (Some(prev_acct), Some(err)) =
                (input.tried_accounts.last(), input.last_error.as_ref())
        {
            if self.claim_failure_attempt(&err.attempt_id, FailureSource::SelectLastError, now_ms) {
                self.record_op(PendingOp::RecordFailure {
                    provider: input.provider.clone(),
                    account_id: prev_acct.clone(),
                    now_ms,
                    http_status: err.http_status,
                    error_class: (!err.error_class.is_empty()).then(|| err.error_class.clone()),
                    retry_after_secs: err.retry_after_secs,
                    latency_ms: None,
                    policy: policy.clone(),
                });
                changed = true;
            }
            self.clear_sticky_if_matches(&session_key, &input.provider, prev_acct);
        }

        if input.candidates.is_empty() {
            return (None, changed);
        }

        if input.attempt >= policy.max_account_attempts {
            return (None, changed);
        }

        // In manual mode, do not auto-failover across accounts on attempt > 0.
        if policy.mode == PoolMode::Manual && input.attempt > 0 {
            return (None, changed);
        }

        let ordered = Self::ordered_candidates(&input.candidates, &policy);
        let eligible: Vec<&AccountCandidate> = ordered
            .into_iter()
            .filter(|c| c.signed_in)
            .filter(|c| !Self::is_disabled(c, &policy))
            .filter(|c| !input.tried_accounts.iter().any(|t| t == &c.account_id))
            .filter(|c| {
                self.state
                    .account(&input.provider, &c.account_id)
                    .is_none_or(|h| !h.is_cooling(now_ms))
            })
            .collect();

        if eligible.is_empty() {
            // Non-empty pool with zero eligible candidates (all disabled, cooling,
            // circuit-broken, signed out, or already tried): explicitly report
            // `pool_exhausted: true` so the host does NOT fall back to a disabled or
            // circuit-broken active account on attempt 0 and enters Tier-2 fallback.
            return (Some(provider_account_pool_exhausted()), changed);
        }

        let chosen: &AccountCandidate = match policy.mode {
            PoolMode::Manual => {
                // Honor the explicit preferred or host-active target account. If that target
                // exists in `candidates` but is currently ineligible (disabled, cooling,
                // circuit-broken, or signed out), report `pool_exhausted` rather than
                // silently using a disabled account or auto-failing over.
                let manual_target = policy
                    .preferred_account
                    .as_deref()
                    .and_then(|pref| Self::resolve_candidate(&input.candidates, pref))
                    .or_else(|| input.candidates.iter().find(|c| c.active));
                if let Some(target) = manual_target {
                    let Some(c) = eligible
                        .iter()
                        .copied()
                        .find(|c| c.account_id == target.account_id)
                    else {
                        return (Some(provider_account_pool_exhausted()), changed);
                    };
                    c
                } else {
                    eligible[0]
                }
            }
            PoolMode::Failover => self
                .sticky_candidate(&session_key, &input.provider, &policy, &eligible)
                .unwrap_or(eligible[0]),
            PoolMode::RoundRobin => {
                if let Some(c) =
                    self.sticky_candidate(&session_key, &input.provider, &policy, &eligible)
                {
                    c
                } else {
                    let cursor = self.rr_cursor.entry(input.provider.clone()).or_insert(0);
                    let idx = *cursor % eligible.len();
                    *cursor = cursor.wrapping_add(1);
                    eligible[idx]
                }
            }
            PoolMode::LeastRecentlyUsed => {
                if let Some(c) =
                    self.sticky_candidate(&session_key, &input.provider, &policy, &eligible)
                {
                    c
                } else {
                    eligible
                        .iter()
                        .copied()
                        .min_by_key(|c| self.lru_sort_key(&input.provider, &c.account_id))
                        .unwrap_or(eligible[0])
                }
            }
        };

        // Record in-memory dispatch reservation immediately (distinct from completion `last_used_ms`)
        // so concurrent `least_recently_used` selections distribute cleanly across idle accounts.
        self.record_dispatch(&input.provider, &chosen.account_id, now_ms);

        if policy.sticky_session && !session_key.is_empty() {
            self.set_sticky(
                session_key,
                input.provider.clone(),
                chosen.account_id.clone(),
            );
        }

        // Skip same-account transient retries when automatic failover is enabled and there is
        // at least one backup eligible account ready to take over immediately on 429/401/5xx.
        let skip_same_account_retry = policy.mode != PoolMode::Manual
            && eligible.len() > 1
            && input.attempt.saturating_add(1) < policy.max_account_attempts;

        (
            Some(ProviderAccountSelectOutcome {
                select_account: Some(chosen.account_id.clone()),
                skip_same_account_retry,
                pool_exhausted: false,
            }),
            changed,
        )
    }

    /// Apply an asynchronous `provider.attempt` observation from the host observe conduit.
    ///
    /// Returns `true` if persisted health state changed.
    pub fn observe_attempt(&mut self, obs: &ProviderAttemptObservation, now_ms: u64) -> bool {
        if obs.provider.is_empty() || obs.account_id.is_empty() {
            return false;
        }
        let policy = self.effective_policy(&obs.provider);
        match obs.outcome.as_str() {
            "ok" => {
                self.record_op(PendingOp::RecordSuccess {
                    provider: obs.provider.clone(),
                    account_id: obs.account_id.clone(),
                    now_ms,
                    http_status: obs.http_status,
                    latency_ms: obs.latency_ms,
                    input_tokens: obs.input_tokens,
                    output_tokens: obs.output_tokens,
                });
                true
            }
            "error" => {
                if !obs.root_session.is_empty() {
                    self.clear_sticky_if_matches(&obs.root_session, &obs.provider, &obs.account_id);
                }
                if !self.claim_failure_attempt(
                    &obs.attempt_id,
                    FailureSource::AttemptConduit,
                    now_ms,
                ) {
                    // Already recorded synchronously in `select_account(attempt > 0)`.
                    // Still fill in latency_ms if we didn't have it yet.
                    let needs_latency = obs.latency_ms > 0
                        && self
                            .state
                            .account(&obs.provider, &obs.account_id)
                            .is_some_and(|h| h.last_latency_ms.is_none());
                    if needs_latency {
                        self.record_op(PendingOp::BackfillLatency {
                            provider: obs.provider.clone(),
                            account_id: obs.account_id.clone(),
                            latency_ms: obs.latency_ms,
                        });
                        return true;
                    }
                    return false;
                }
                self.record_op(PendingOp::RecordFailure {
                    provider: obs.provider.clone(),
                    account_id: obs.account_id.clone(),
                    now_ms,
                    http_status: obs.http_status,
                    error_class: obs.error_class.clone(),
                    retry_after_secs: obs.retry_after_secs,
                    latency_ms: Some(obs.latency_ms),
                    policy,
                });
                true
            }
            "mid_stream_error" => {
                // Mid-stream failures are never replayed automatically, but we record them
                // once per `attempt_id` so subsequent turns can route around failing accounts.
                if !obs.root_session.is_empty() {
                    self.clear_sticky_if_matches(&obs.root_session, &obs.provider, &obs.account_id);
                }
                if !self.claim_failure_attempt(
                    &obs.attempt_id,
                    FailureSource::AttemptConduit,
                    now_ms,
                ) {
                    return false;
                }
                self.record_op(PendingOp::RecordFailure {
                    provider: obs.provider.clone(),
                    account_id: obs.account_id.clone(),
                    now_ms,
                    http_status: obs.http_status,
                    error_class: obs.error_class.clone(),
                    retry_after_secs: obs.retry_after_secs,
                    latency_ms: Some(obs.latency_ms),
                    policy,
                });
                true
            }
            _ => false,
        }
    }

    /// Record a host probe result via the pending op log.
    #[allow(clippy::too_many_arguments)]
    pub fn record_probe(
        &mut self,
        provider: &str,
        account_id: &str,
        now_ms: u64,
        ok: bool,
        http_status: Option<u32>,
        latency_ms: u64,
        error: Option<String>,
        policy: EffectivePolicy,
    ) {
        self.record_op(PendingOp::RecordProbe {
            provider: provider.to_owned(),
            account_id: account_id.to_owned(),
            now_ms,
            ok,
            http_status,
            latency_ms,
            error,
            policy,
        });
    }

    /// Pin a session (or update preferred account globally) after `use`.
    pub fn apply_use(
        &mut self,
        provider: &str,
        account_id: &str,
        label: Option<&str>,
        session_id: Option<&str>,
    ) {
        if let Some(sid) = session_id.filter(|s| !s.is_empty()) {
            self.set_sticky(sid.to_owned(), provider.to_owned(), account_id.to_owned());
        } else {
            // Update global sticky entries for this provider to the newly activated account.
            let keys: Vec<_> = self
                .sticky
                .keys()
                .filter(|(_, p)| p == provider)
                .cloned()
                .collect();
            for k in keys {
                self.sticky.insert(k, account_id.to_owned());
            }
            self.record_op(PendingOp::SetPreferred {
                provider: provider.to_owned(),
                account_id: account_id.to_owned(),
                label: label.map(str::to_owned),
            });
        }
    }

    /// Remove all sticky entries for a session when `session.end` is observed.
    pub fn clear_session(&mut self, session_id: &str) {
        self.sticky.retain(|(s, _), _| s != session_id);
        self.sticky_order.retain(|(s, _)| s != session_id);
    }

    /// Update provider mode override.
    pub fn set_mode(&mut self, provider: &str, mode: PoolMode) {
        self.record_op(PendingOp::SetMode {
            provider: provider.to_owned(),
            mode,
        });
    }

    /// Update provider policy override fields (`mode`, `sticky_session`, `disabled`).
    pub fn update_policy(
        &mut self,
        provider: &str,
        mode: Option<PoolMode>,
        sticky_session: Option<bool>,
        disabled: Option<Vec<String>>,
    ) {
        if let Some(m) = mode {
            self.record_op(PendingOp::SetMode {
                provider: provider.to_owned(),
                mode: m,
            });
        }
        if let Some(s) = sticky_session {
            self.record_op(PendingOp::SetSticky {
                provider: provider.to_owned(),
                sticky_session: s,
            });
        }
        if let Some(d) = disabled {
            self.record_op(PendingOp::SetDisabledList {
                provider: provider.to_owned(),
                disabled: d,
            });
        }
    }

    /// Enable or disable a specific account in a provider's pool.
    pub fn set_account_enabled(
        &mut self,
        provider: &str,
        account_id: &str,
        label: Option<&str>,
        enabled: bool,
    ) {
        let fallback_disabled = self
            .config
            .providers
            .get(provider)
            .map(|p| p.disabled.clone())
            .unwrap_or_default();
        self.record_op(PendingOp::SetAccountDisabled {
            provider: provider.to_owned(),
            account_id: account_id.to_owned(),
            label: label.map(str::to_owned),
            disabled: !enabled,
            fallback_disabled,
        });
    }

    /// Reset cooldown for one account or all accounts of a provider.
    pub fn reset_cooldown(&mut self, provider: &str, account_id: Option<&str>) -> usize {
        let count = self
            .state
            .accounts
            .get(provider)
            .map_or(0, |map| match account_id {
                Some(id) => usize::from(map.contains_key(id)),
                None => map.len(),
            });
        self.record_op(PendingOp::ResetCooldown {
            provider: provider.to_owned(),
            account_id: account_id.map(str::to_owned),
        });
        count
    }

    fn lru_sort_key(&self, provider: &str, account_id: &str) -> (u64, u64) {
        let last_used = self
            .state
            .account(provider, account_id)
            .and_then(|h| h.last_used_ms)
            .unwrap_or(0);
        let (last_selected_ms, last_selected_seq) = self
            .last_selected
            .get(&(provider.to_owned(), account_id.to_owned()))
            .copied()
            .unwrap_or((0, 0));
        (last_used.max(last_selected_ms), last_selected_seq)
    }

    fn record_dispatch(&mut self, provider: &str, account_id: &str, now_ms: u64) {
        self.select_seq = self.select_seq.saturating_add(1);
        let seq = self.select_seq;
        self.last_selected
            .insert((provider.to_owned(), account_id.to_owned()), (now_ms, seq));
    }

    fn sticky_candidate<'a>(
        &self,
        session_key: &str,
        provider: &str,
        policy: &EffectivePolicy,
        eligible: &[&'a AccountCandidate],
    ) -> Option<&'a AccountCandidate> {
        if !policy.sticky_session || session_key.is_empty() {
            return None;
        }
        let pinned = self
            .sticky
            .get(&(session_key.to_owned(), provider.to_owned()))?;
        eligible.iter().copied().find(|c| c.account_id == *pinned)
    }

    fn set_sticky(&mut self, session_key: String, provider: String, account_id: String) {
        let key = (session_key, provider);
        if !self.sticky.contains_key(&key) {
            while self.sticky.len() >= MAX_STICKY_ENTRIES {
                if let Some(oldest) = self.sticky_order.pop_front() {
                    self.sticky.remove(&oldest);
                } else {
                    break;
                }
            }
            self.sticky_order.push_back(key.clone());
        }
        self.sticky.insert(key, account_id);
    }

    fn clear_sticky_if_matches(&mut self, session_key: &str, provider: &str, account_id: &str) {
        let key = (session_key.to_owned(), provider.to_owned());
        if self.sticky.get(&key).is_some_and(|v| v == account_id) {
            self.sticky.remove(&key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hya_bundle_sdk::wire::bundle::ProviderAttemptError;
    use serde_json::json;

    fn cand(id: &str, label: Option<&str>, active: bool) -> AccountCandidate {
        AccountCandidate {
            account_id: id.into(),
            label: label.map(str::to_owned),
            auth_kind: "api".into(),
            email: None,
            base_url_host: Some("api.example.com".into()),
            active,
            signed_in: true,
            expired: false,
        }
    }

    fn select_input(
        session: &str,
        provider: &str,
        candidates: Vec<AccountCandidate>,
        attempt: u32,
        tried: Vec<&str>,
        last_error: Option<ProviderAttemptError>,
    ) -> ProviderAccountSelectInput {
        ProviderAccountSelectInput {
            root_session: session.into(),
            agent: Some("main".into()),
            provider: provider.into(),
            model: format!("{provider}/test"),
            attempt,
            candidates,
            tried_accounts: tried.into_iter().map(str::to_owned).collect(),
            last_error,
        }
    }

    #[test]
    fn failover_mode_switches_on_429_and_dedups_async_observation() {
        let mut engine = PoolEngine::default();
        let candidates = vec![
            cand("1", Some("primary"), true),
            cand("2", Some("backup"), false),
        ];

        // Attempt 0 chooses active account `1` with skip_same_account_retry=true
        let (out0, _) = engine.select_account(
            Some("sess_1"),
            &select_input("sess_1", "mock", candidates.clone(), 0, vec![], None),
            1_000,
        );
        let out0 = out0.unwrap();
        assert_eq!(out0.select_account.as_deref(), Some("1"));
        assert!(out0.skip_same_account_retry);

        // Attempt 1 after 429 on `1` immediately cools `1` and picks `2`
        let err_429 = ProviderAttemptError {
            error_class: "rate_limited".into(),
            http_status: Some(429),
            retry_after_secs: Some(60),
            message: "rate limited".into(),
            attempt_id: "att-1".into(),
        };
        let (out1, changed) = engine.select_account(
            Some("sess_1"),
            &select_input(
                "sess_1",
                "mock",
                candidates.clone(),
                1,
                vec!["1"],
                Some(err_429),
            ),
            1_500,
        );
        assert!(changed);
        let out1 = out1.unwrap();
        assert_eq!(out1.select_account.as_deref(), Some("2"));
        assert!(!out1.skip_same_account_retry);
        assert!(!out1.pool_exhausted);

        // Primary is in cooldown for 60s
        let h1 = engine.state.account("mock", "1").unwrap();
        assert!(h1.is_cooling(2_000));
        assert_eq!(h1.consecutive_429, 1);
        assert_eq!(h1.total_errors, 1);

        // Delayed async provider.attempt for the same `attempt_id` does NOT double-increment counters
        engine.observe_attempt(
            &ProviderAttemptObservation {
                root_session: "sess_1".into(),
                agent: Some("main".into()),
                provider: "mock".into(),
                model: "mock/test".into(),
                account_id: "1".into(),
                outcome: "error".into(),
                http_status: Some(429),
                retry_after_secs: Some(60),
                latency_ms: 42,
                input_tokens: None,
                output_tokens: None,
                error_class: Some("rate_limited".into()),
                attempt_id: "att-1".into(),
            },
            1_600,
        );
        let h1 = engine.state.account("mock", "1").unwrap();
        assert_eq!(h1.consecutive_429, 1);
        assert_eq!(h1.total_errors, 1);
        assert_eq!(h1.last_latency_ms, Some(42));

        // Backup succeeds
        engine.observe_attempt(
            &ProviderAttemptObservation {
                root_session: "sess_1".into(),
                agent: Some("main".into()),
                provider: "mock".into(),
                model: "mock/test".into(),
                account_id: "2".into(),
                outcome: "ok".into(),
                http_status: Some(200),
                retry_after_secs: None,
                latency_ms: 88,
                input_tokens: Some(12),
                output_tokens: Some(7),
                error_class: None,
                attempt_id: "att-2".into(),
            },
            2_000,
        );
        let h2 = engine.state.account("mock", "2").unwrap();
        assert_eq!(h2.total_requests, 1);
        assert_eq!(h2.tokens_in, 12);
        assert_eq!(h2.tokens_out, 7);
    }

    #[test]
    fn round_robin_and_sticky_session_balance_across_sessions() {
        let mut engine = PoolEngine {
            config: SwitchConfig::parse(json!({
                "providers": {
                    "openai": {
                        "mode": "round_robin",
                        "sticky_session": true,
                        "order": ["a", "b", "c"]
                    }
                }
            }))
            .unwrap(),
            ..Default::default()
        };
        let cands = vec![
            cand("1", Some("a"), true),
            cand("2", Some("b"), false),
            cand("3", Some("c"), false),
        ];

        // Session 1 gets `1` and stays pinned to `1`
        let s1_a = engine
            .select_account(
                Some("s1"),
                &select_input("s1", "openai", cands.clone(), 0, vec![], None),
                1_000,
            )
            .0
            .unwrap()
            .select_account
            .unwrap();
        let s1_b = engine
            .select_account(
                Some("s1"),
                &select_input("s1", "openai", cands.clone(), 0, vec![], None),
                2_000,
            )
            .0
            .unwrap()
            .select_account
            .unwrap();
        assert_eq!(s1_a, "1");
        assert_eq!(s1_b, "1");

        // Session 2 rotates to `2`, Session 3 rotates to `3`
        let s2 = engine
            .select_account(
                Some("s2"),
                &select_input("s2", "openai", cands.clone(), 0, vec![], None),
                3_000,
            )
            .0
            .unwrap()
            .select_account
            .unwrap();
        let s3 = engine
            .select_account(
                Some("s3"),
                &select_input("s3", "openai", cands.clone(), 0, vec![], None),
                4_000,
            )
            .0
            .unwrap()
            .select_account
            .unwrap();
        assert_eq!(s2, "2");
        assert_eq!(s3, "3");

        // Ending s1 clears its sticky mapping
        engine.clear_session("s1");
        let s1_after = engine
            .select_account(
                Some("s1"),
                &select_input("s1", "openai", cands, 0, vec![], None),
                5_000,
            )
            .0
            .unwrap()
            .select_account
            .unwrap();
        assert_eq!(s1_after, "1");
    }

    #[test]
    fn least_recently_used_picks_oldest_or_never_used_account() {
        let mut engine = PoolEngine {
            config: SwitchConfig::parse(json!({
                "providers": {
                    "anthropic": { "mode": "lru", "sticky_session": false }
                }
            }))
            .unwrap(),
            ..Default::default()
        };
        engine.state.account_mut("anthropic", "1").last_used_ms = Some(5_000);
        engine.state.account_mut("anthropic", "2").last_used_ms = Some(2_000);
        // Account "3" has never been used (last_used_ms = None -> 0)

        let cands = vec![
            cand("1", Some("a"), true),
            cand("2", Some("b"), false),
            cand("3", Some("c"), false),
        ];

        let pick1 = engine
            .select_account(
                Some("s1"),
                &select_input("s1", "anthropic", cands.clone(), 0, vec![], None),
                6_000,
            )
            .0
            .unwrap()
            .select_account
            .unwrap();
        assert_eq!(pick1, "3");

        engine.state.account_mut("anthropic", "3").last_used_ms = Some(6_000);
        let pick2 = engine
            .select_account(
                Some("s1"),
                &select_input("s1", "anthropic", cands, 0, vec![], None),
                7_000,
            )
            .0
            .unwrap()
            .select_account
            .unwrap();
        assert_eq!(pick2, "2");
    }

    #[test]
    fn manual_mode_does_not_auto_failover_on_retry_attempt() {
        let mut engine = PoolEngine {
            config: SwitchConfig::parse(json!({
                "providers": { "anthropic": { "mode": "manual" } }
            }))
            .unwrap(),
            ..Default::default()
        };
        let cands = vec![cand("1", Some("a"), true), cand("2", Some("b"), false)];

        let out0 = engine
            .select_account(
                Some("s1"),
                &select_input("s1", "anthropic", cands.clone(), 0, vec![], None),
                1_000,
            )
            .0
            .unwrap();
        assert_eq!(out0.select_account.as_deref(), Some("1"));
        assert!(!out0.skip_same_account_retry);

        let out1 = engine
            .select_account(
                Some("s1"),
                &select_input("s1", "anthropic", cands, 1, vec!["1"], None),
                1_500,
            )
            .0;
        assert!(out1.is_none());
    }

    #[test]
    fn order_precedence_disabled_and_auto_inclusion_of_unlisted_accounts() {
        let mut engine = PoolEngine {
            config: SwitchConfig::parse(json!({
                "providers": {
                    "anthropic": {
                        "mode": "failover",
                        "sticky_session": false,
                        "order": ["relay", "primary"],
                        "disabled": ["relay"]
                    }
                }
            }))
            .unwrap(),
            ..Default::default()
        };
        let cands = vec![
            cand("1", Some("primary"), true),
            cand("2", Some("relay"), false),
            cand("3", Some("unlisted"), false),
        ];

        // "relay" is disabled, so attempt 0 picks "primary"
        let out0 = engine
            .select_account(
                Some("s1"),
                &select_input("s1", "anthropic", cands.clone(), 0, vec![], None),
                1_000,
            )
            .0
            .unwrap();
        assert_eq!(out0.select_account.as_deref(), Some("1"));

        // Attempt 1 auto-includes unlisted account "3"
        let out1 = engine
            .select_account(
                Some("s1"),
                &select_input("s1", "anthropic", cands, 1, vec!["1"], None),
                2_000,
            )
            .0
            .unwrap();
        assert_eq!(out1.select_account.as_deref(), Some("3"));
    }

    #[test]
    fn conduit_first_observation_is_not_double_counted_by_retry_select() {
        let mut engine = PoolEngine::default();
        let candidates = vec![
            cand("1", Some("primary"), true),
            cand("2", Some("backup"), false),
        ];

        // Observe conduit delivers 429 BEFORE attempt=1 select_account runs
        engine.observe_attempt(
            &ProviderAttemptObservation {
                root_session: "sess_1".into(),
                agent: Some("main".into()),
                provider: "mock".into(),
                model: "mock/test".into(),
                account_id: "1".into(),
                outcome: "error".into(),
                http_status: Some(429),
                retry_after_secs: Some(60),
                latency_ms: 21,
                input_tokens: None,
                output_tokens: None,
                error_class: Some("rate_limited".into()),
                attempt_id: "att-conduit-first".into(),
            },
            1_400,
        );

        let err_429 = ProviderAttemptError {
            error_class: "rate_limited".into(),
            http_status: Some(429),
            retry_after_secs: Some(60),
            message: "rate limited".into(),
            attempt_id: "att-conduit-first".into(),
        };
        let (out1, changed) = engine.select_account(
            Some("sess_1"),
            &select_input("sess_1", "mock", candidates, 1, vec!["1"], Some(err_429)),
            1_500,
        );
        assert!(!changed);
        assert_eq!(out1.unwrap().select_account.as_deref(), Some("2"));

        let h1 = engine.state.account("mock", "1").unwrap();
        assert_eq!(h1.consecutive_429, 1);
        assert_eq!(h1.total_errors, 1);
        assert_eq!(h1.total_requests, 1);
    }

    #[test]
    fn concurrent_sessions_with_distinct_attempt_ids_both_record_429() {
        let mut engine = PoolEngine::default();
        let candidates = vec![
            cand("1", Some("primary"), true),
            cand("2", Some("backup"), false),
        ];

        // Session A fails with 429 on account `1` (`att-sess-a`)
        let err_a = ProviderAttemptError {
            error_class: "rate_limited".into(),
            http_status: Some(429),
            retry_after_secs: None,
            message: "rate limited".into(),
            attempt_id: "att-sess-a".into(),
        };
        let (out_a, changed_a) = engine.select_account(
            Some("sess_a"),
            &select_input(
                "sess_a",
                "mock",
                candidates.clone(),
                1,
                vec!["1"],
                Some(err_a),
            ),
            1_000,
        );
        assert!(changed_a);
        assert_eq!(out_a.unwrap().select_account.as_deref(), Some("2"));

        // Session B independently fails with 429 on account `1` (`att-sess-b`) 10ms later
        let err_b = ProviderAttemptError {
            error_class: "rate_limited".into(),
            http_status: Some(429),
            retry_after_secs: None,
            message: "rate limited".into(),
            attempt_id: "att-sess-b".into(),
        };
        let (out_b, changed_b) = engine.select_account(
            Some("sess_b"),
            &select_input("sess_b", "mock", candidates, 1, vec!["1"], Some(err_b)),
            1_010,
        );
        assert!(changed_b);
        assert_eq!(out_b.unwrap().select_account.as_deref(), Some("2"));

        // Both distinct attempts were recorded (not suppressed by any time-window heuristic)
        let h1 = engine.state.account("mock", "1").unwrap();
        assert_eq!(h1.consecutive_429, 2);
        assert_eq!(h1.total_errors, 2);
        assert_eq!(h1.total_requests, 2);

        // Delayed conduit observations for BOTH attempt IDs do NOT double-count either one
        for (sess, att_id) in [("sess_a", "att-sess-a"), ("sess_b", "att-sess-b")] {
            engine.observe_attempt(
                &ProviderAttemptObservation {
                    root_session: sess.into(),
                    agent: Some("main".into()),
                    provider: "mock".into(),
                    model: "mock/test".into(),
                    account_id: "1".into(),
                    outcome: "error".into(),
                    http_status: Some(429),
                    retry_after_secs: None,
                    latency_ms: 15,
                    input_tokens: None,
                    output_tokens: None,
                    error_class: Some("rate_limited".into()),
                    attempt_id: att_id.into(),
                },
                1_050,
            );
        }
        let h1 = engine.state.account("mock", "1").unwrap();
        assert_eq!(h1.consecutive_429, 2);
        assert_eq!(h1.total_errors, 2);
        assert_eq!(h1.total_requests, 2);
    }

    #[test]
    fn exhausted_pool_returns_explicit_pool_exhausted_instead_of_abstaining() {
        let mut engine = PoolEngine::default();
        let candidates = vec![
            cand("1", Some("primary"), true),
            cand("2", Some("backup"), false),
        ];

        // Empty candidates -> abstention (None)
        let (empty_out, _) = engine.select_account(
            Some("s0"),
            &select_input("s0", "anthropic", vec![], 0, vec![], None),
            1_000,
        );
        assert!(empty_out.is_none());

        // Disable all accounts -> pool_exhausted: true on attempt 0
        engine.set_account_enabled("anthropic", "1", Some("primary"), false);
        engine.set_account_enabled("anthropic", "2", Some("backup"), false);
        let (disabled_out, _) = engine.select_account(
            Some("s1"),
            &select_input("s1", "anthropic", candidates.clone(), 0, vec![], None),
            1_000,
        );
        let disabled_out = disabled_out.expect("expected explicit pool_exhausted outcome");
        assert!(disabled_out.pool_exhausted);
        assert!(disabled_out.select_account.is_none());
        assert!(!disabled_out.skip_same_account_retry);

        // Re-enable both, then cool/circuit-break both -> pool_exhausted: true on attempt 0
        engine.set_account_enabled("anthropic", "1", Some("primary"), true);
        engine.set_account_enabled("anthropic", "2", Some("backup"), true);
        engine.observe_attempt(
            &ProviderAttemptObservation {
                root_session: "s1".into(),
                agent: Some("main".into()),
                provider: "anthropic".into(),
                model: "anthropic/claude".into(),
                account_id: "1".into(),
                outcome: "error".into(),
                http_status: Some(401),
                retry_after_secs: None,
                latency_ms: 10,
                input_tokens: None,
                output_tokens: None,
                error_class: Some("auth".into()),
                attempt_id: "att-auth-1".into(),
            },
            1_000,
        );
        engine.observe_attempt(
            &ProviderAttemptObservation {
                root_session: "s1".into(),
                agent: Some("main".into()),
                provider: "anthropic".into(),
                model: "anthropic/claude".into(),
                account_id: "2".into(),
                outcome: "error".into(),
                http_status: Some(429),
                retry_after_secs: Some(60),
                latency_ms: 10,
                input_tokens: None,
                output_tokens: None,
                error_class: Some("rate_limited".into()),
                attempt_id: "att-429-2".into(),
            },
            1_000,
        );
        let (cooling_out, _) = engine.select_account(
            Some("s2"),
            &select_input("s2", "anthropic", candidates.clone(), 0, vec![], None),
            2_000,
        );
        let cooling_out = cooling_out.expect("expected explicit pool_exhausted outcome");
        assert!(cooling_out.pool_exhausted);
        assert!(cooling_out.select_account.is_none());

        // Manual mode when active account is disabled -> pool_exhausted: true (never silently reuse)
        engine.reset_cooldown("anthropic", None);
        engine.set_mode("anthropic", PoolMode::Manual);
        engine.set_account_enabled("anthropic", "1", Some("primary"), false);
        let (manual_out, _) = engine.select_account(
            Some("s3"),
            &select_input("s3", "anthropic", candidates, 0, vec![], None),
            3_000,
        );
        let manual_out = manual_out.expect("manual mode with disabled active must exhaust");
        assert!(manual_out.pool_exhausted);
        assert!(manual_out.select_account.is_none());
    }

    #[test]
    fn concurrent_lru_selections_distribute_across_idle_accounts() {
        let mut engine = PoolEngine {
            config: SwitchConfig::parse(json!({
                "providers": {
                    "anthropic": { "mode": "lru", "sticky_session": true }
                }
            }))
            .unwrap(),
            ..Default::default()
        };
        let cands = vec![
            cand("1", Some("a"), true),
            cand("2", Some("b"), false),
            cand("3", Some("c"), false),
        ];

        // 3 simultaneous new sessions at the exact same millisecond before any attempt completes
        let p1 = engine
            .select_account(
                Some("s1"),
                &select_input("s1", "anthropic", cands.clone(), 0, vec![], None),
                5_000,
            )
            .0
            .unwrap()
            .select_account
            .unwrap();
        let p2 = engine
            .select_account(
                Some("s2"),
                &select_input("s2", "anthropic", cands.clone(), 0, vec![], None),
                5_000,
            )
            .0
            .unwrap()
            .select_account
            .unwrap();
        let p3 = engine
            .select_account(
                Some("s3"),
                &select_input("s3", "anthropic", cands, 0, vec![], None),
                5_000,
            )
            .0
            .unwrap()
            .select_account
            .unwrap();

        assert_eq!(vec![p1, p2, p3], vec!["1", "2", "3"]);
        // Persisted completion timestamps remain untouched until attempt observations arrive
        assert!(engine.state.account("anthropic", "1").is_none());
        assert!(engine.state.account("anthropic", "2").is_none());
        assert!(engine.state.account("anthropic", "3").is_none());
    }

    #[test]
    fn delayed_attempt_observation_deduplicates_after_over_3000_intervening_failures() {
        let mut engine = PoolEngine::default();
        let candidates = vec![
            cand("1", Some("primary"), true),
            cand("2", Some("backup"), false),
        ];

        // Attempt #1 fails on account `1` and is first reported synchronously via select_account.
        let err_1 = ProviderAttemptError {
            error_class: "rate_limited".into(),
            http_status: Some(429),
            retry_after_secs: Some(60),
            message: "rate limited".into(),
            attempt_id: "att-1".into(),
        };
        let (_, changed) = engine.select_account(
            Some("sess_1"),
            &select_input(
                "sess_1",
                "mock",
                candidates.clone(),
                1,
                vec!["1"],
                Some(err_1),
            ),
            1_000,
        );
        assert!(changed);
        assert_eq!(engine.active_failure_dedup_len(), 1);
        assert_eq!(engine.state.account("mock", "1").unwrap().total_errors, 1);

        // Interleave 3,500 distinct failures on account `2` before `att-1`'s conduit arrives:
        // - 1,000 paired retries (must self-clean immediately from the active dedup table)
        // - 2,500 unpaired terminal failures (exceeds old 2,048 cap on unpaired entries alone)
        for i in 0..1_000u64 {
            let att_id = format!("att-paired-{i}");
            let ts = 1_001 + i;
            let err = ProviderAttemptError {
                error_class: "rate_limited".into(),
                http_status: Some(429),
                retry_after_secs: Some(5),
                message: "rate limited".into(),
                attempt_id: att_id.clone(),
            };
            let (_, ch) = engine.select_account(
                Some("sess_other"),
                &select_input(
                    "sess_other",
                    "mock",
                    candidates.clone(),
                    1,
                    vec!["2"],
                    Some(err),
                ),
                ts,
            );
            assert!(ch);
            engine.observe_attempt(
                &ProviderAttemptObservation {
                    root_session: "sess_other".into(),
                    agent: Some("main".into()),
                    provider: "mock".into(),
                    model: "mock/test".into(),
                    account_id: "2".into(),
                    outcome: "error".into(),
                    http_status: Some(429),
                    retry_after_secs: Some(5),
                    latency_ms: 10,
                    input_tokens: None,
                    output_tokens: None,
                    error_class: Some("rate_limited".into()),
                    attempt_id: att_id,
                },
                ts,
            );
        }
        // All 1,000 paired retries self-cleaned; only `att-1` remains active.
        assert_eq!(engine.active_failure_dedup_len(), 1);

        for i in 0..2_500u64 {
            let outcome = if i % 2 == 0 {
                "error"
            } else {
                "mid_stream_error"
            };
            engine.observe_attempt(
                &ProviderAttemptObservation {
                    root_session: "sess_burst".into(),
                    agent: Some("main".into()),
                    provider: "mock".into(),
                    model: "mock/test".into(),
                    account_id: "2".into(),
                    outcome: outcome.into(),
                    http_status: Some(503),
                    retry_after_secs: None,
                    latency_ms: 15,
                    input_tokens: None,
                    output_tokens: None,
                    error_class: Some("server_error".into()),
                    attempt_id: format!("att-unpaired-{i}"),
                },
                3_000 + i,
            );
        }
        assert_eq!(engine.active_failure_dedup_len(), 2_501);
        assert_eq!(engine.oldest_tracked_failure_ms(), None);

        // Now deliver the delayed `provider.attempt` conduit observation for `att-1`.
        let latency_backfilled = engine.observe_attempt(
            &ProviderAttemptObservation {
                root_session: "sess_1".into(),
                agent: Some("main".into()),
                provider: "mock".into(),
                model: "mock/test".into(),
                account_id: "1".into(),
                outcome: "error".into(),
                http_status: Some(429),
                retry_after_secs: Some(60),
                latency_ms: 77,
                input_tokens: None,
                output_tokens: None,
                error_class: Some("rate_limited".into()),
                attempt_id: "att-1".into(),
            },
            10_000,
        );
        // Latency was backfilled, but the failure itself was NOT double-counted.
        assert!(latency_backfilled);
        let h1 = engine.state.account("mock", "1").unwrap();
        assert_eq!(h1.consecutive_429, 1);
        assert_eq!(h1.total_errors, 1);
        assert_eq!(h1.total_requests, 1);
        assert_eq!(h1.last_latency_ms, Some(77));
        // `att-1` completed pairing and was removed from the active dedup table.
        assert_eq!(engine.active_failure_dedup_len(), 2_500);

        // Even a stray 3rd duplicate conduit delivery for `att-1` is still suppressed.
        let dup_changed = engine.observe_attempt(
            &ProviderAttemptObservation {
                root_session: "sess_1".into(),
                agent: Some("main".into()),
                provider: "mock".into(),
                model: "mock/test".into(),
                account_id: "1".into(),
                outcome: "error".into(),
                http_status: Some(429),
                retry_after_secs: Some(60),
                latency_ms: 77,
                input_tokens: None,
                output_tokens: None,
                error_class: Some("rate_limited".into()),
                attempt_id: "att-1".into(),
            },
            10_001,
        );
        assert!(!dup_changed);
        let h1 = engine.state.account("mock", "1").unwrap();
        assert_eq!(h1.consecutive_429, 1);
        assert_eq!(h1.total_errors, 1);
        assert_eq!(h1.total_requests, 1);
    }

    #[test]
    fn paired_retries_self_clean_and_unpaired_failures_expire_only_after_ttl() {
        let mut engine = PoolEngine::default();
        let candidates = vec![
            cand("1", Some("primary"), true),
            cand("2", Some("backup"), false),
        ];

        // Duplicate from the same source before the partner arrives must NOT remove the entry.
        let err = ProviderAttemptError {
            error_class: "rate_limited".into(),
            http_status: Some(429),
            retry_after_secs: Some(30),
            message: "rate limited".into(),
            attempt_id: "att-same-src".into(),
        };
        assert!(
            engine
                .select_account(
                    Some("s1"),
                    &select_input(
                        "s1",
                        "mock",
                        candidates.clone(),
                        1,
                        vec!["1"],
                        Some(err.clone())
                    ),
                    1_000,
                )
                .1
        );
        assert!(
            !engine
                .select_account(
                    Some("s1"),
                    &select_input("s1", "mock", candidates.clone(), 1, vec!["1"], Some(err)),
                    1_010,
                )
                .1
        );
        assert_eq!(engine.active_failure_dedup_len(), 1);

        // Partner conduit arrives -> deduplicated and removed from active table.
        engine.observe_attempt(
            &ProviderAttemptObservation {
                root_session: "s1".into(),
                agent: Some("main".into()),
                provider: "mock".into(),
                model: "mock/test".into(),
                account_id: "1".into(),
                outcome: "error".into(),
                http_status: Some(429),
                retry_after_secs: Some(30),
                latency_ms: 25,
                input_tokens: None,
                output_tokens: None,
                error_class: Some("rate_limited".into()),
                attempt_id: "att-same-src".into(),
            },
            1_020,
        );
        assert_eq!(engine.active_failure_dedup_len(), 0);
        assert_eq!(engine.state.account("mock", "1").unwrap().total_errors, 1);

        // Unpaired terminal failure stays tracked until ATTEMPT_DEDUP_TTL_MS elapses.
        assert!(engine.observe_attempt(
            &ProviderAttemptObservation {
                root_session: "s2".into(),
                agent: Some("main".into()),
                provider: "mock".into(),
                model: "mock/test".into(),
                account_id: "2".into(),
                outcome: "mid_stream_error".into(),
                http_status: Some(502),
                retry_after_secs: None,
                latency_ms: 30,
                input_tokens: None,
                output_tokens: None,
                error_class: Some("server_error".into()),
                attempt_id: "att-terminal".into(),
            },
            5_000,
        ));
        assert_eq!(engine.active_failure_dedup_len(), 1);

        // 1ms before TTL expiry: duplicate is still deduplicated.
        assert!(!engine.observe_attempt(
            &ProviderAttemptObservation {
                root_session: "s2".into(),
                agent: Some("main".into()),
                provider: "mock".into(),
                model: "mock/test".into(),
                account_id: "2".into(),
                outcome: "mid_stream_error".into(),
                http_status: Some(502),
                retry_after_secs: None,
                latency_ms: 30,
                input_tokens: None,
                output_tokens: None,
                error_class: Some("server_error".into()),
                attempt_id: "att-terminal".into(),
            },
            5_000 + ATTEMPT_DEDUP_TTL_MS - 1,
        ));
        assert_eq!(engine.active_failure_dedup_len(), 1);

        // Once ATTEMPT_DEDUP_TTL_MS has elapsed, pruning cleans up the expired unpaired entry.
        assert!(engine.observe_attempt(
            &ProviderAttemptObservation {
                root_session: "s3".into(),
                agent: Some("main".into()),
                provider: "mock".into(),
                model: "mock/test".into(),
                account_id: "2".into(),
                outcome: "mid_stream_error".into(),
                http_status: Some(502),
                retry_after_secs: None,
                latency_ms: 30,
                input_tokens: None,
                output_tokens: None,
                error_class: Some("server_error".into()),
                attempt_id: "att-fresh".into(),
            },
            5_000 + ATTEMPT_DEDUP_TTL_MS,
        ));
        assert_eq!(engine.active_failure_dedup_len(), 1);
    }

    #[test]
    fn capacity_overflow_protects_active_retries_and_tracks_eviction_watermark() {
        let mut engine = PoolEngine::default();
        let candidates = vec![
            cand("1", Some("primary"), true),
            cand("2", Some("backup"), false),
        ];

        // Active retry starts via select_account(last_error) at t = 10_000.
        let err = ProviderAttemptError {
            error_class: "rate_limited".into(),
            http_status: Some(429),
            retry_after_secs: Some(60),
            message: "rate limited".into(),
            attempt_id: "att-active-retry".into(),
        };
        assert!(
            engine
                .select_account(
                    Some("s_retry"),
                    &select_input("s_retry", "mock", candidates, 1, vec!["1"], Some(err)),
                    10_000,
                )
                .1
        );

        // Flood more than MAX_RECORDED_FAILURE_ATTEMPTS unpaired terminal failures within 1 hour.
        let flood_count = (MAX_RECORDED_FAILURE_ATTEMPTS as u64) + 100;
        for i in 0..flood_count {
            let att_id = format!("att-flood-{i}");
            assert!(engine.claim_failure_attempt(
                &att_id,
                FailureSource::AttemptConduit,
                10_001 + i,
            ));
        }

        // Table stays strictly bounded and tracks the capacity-eviction watermark.
        assert_eq!(
            engine.active_failure_dedup_len(),
            MAX_RECORDED_FAILURE_ATTEMPTS
        );
        let watermark = engine
            .oldest_tracked_failure_ms()
            .expect("capacity eviction must set oldest_tracked_failure_ms");
        assert!(watermark >= 10_001);

        // A stale backdated observation predating the eviction horizon is rejected.
        assert!(!engine.claim_failure_attempt(
            "att-stale-before-watermark",
            FailureSource::AttemptConduit,
            watermark - 1,
        ));

        // Unpaired conduit evictions NEVER evicted the active SelectLastError retry!
        engine.observe_attempt(
            &ProviderAttemptObservation {
                root_session: "s_retry".into(),
                agent: Some("main".into()),
                provider: "mock".into(),
                model: "mock/test".into(),
                account_id: "1".into(),
                outcome: "error".into(),
                http_status: Some(429),
                retry_after_secs: Some(60),
                latency_ms: 55,
                input_tokens: None,
                output_tokens: None,
                error_class: Some("rate_limited".into()),
                attempt_id: "att-active-retry".into(),
            },
            10_001 + flood_count + 10,
        );
        let h1 = engine.state.account("mock", "1").unwrap();
        assert_eq!(h1.consecutive_429, 1);
        assert_eq!(h1.total_errors, 1);
        assert_eq!(h1.total_requests, 1);
        assert_eq!(h1.last_latency_ms, Some(55));
    }
}
