//! Multi-account scheduling engine (`manual` | `failover` | `round_robin` | `least_recently_used`)
//! with prompt-cache `sticky_session` affinity and failover deduplication.

use std::collections::{HashMap, VecDeque};

use hya_bundle_sdk::wire::bundle::{
    AccountCandidate, ProviderAccountSelectInput, ProviderAccountSelectOutcome,
    ProviderAttemptObservation,
};

use crate::config::{EffectivePolicy, PoolMode, SwitchConfig};
use crate::health::PersistedPoolState;

const MAX_STICKY_ENTRIES: usize = 1024;
const FAILOVER_DEDUP_WINDOW_MS: u64 = 10_000;

/// Dedup entry linking a failure observed synchronously in `provider.select_account(attempt > 0)`
/// to the matching async `provider.attempt` conduit record so counters aren't double-incremented.
#[derive(Clone, Debug)]
struct PendingFailureDedup {
    provider: String,
    account_id: String,
    http_status: Option<u32>,
    recorded_at_ms: u64,
}

/// Core in-memory pool engine combining persisted health/overrides with ephemeral
/// session stickiness and round-robin cursors.
#[derive(Debug, Default)]
pub struct PoolEngine {
    pub state: PersistedPoolState,
    pub state_version: u64,
    pub loaded_from_storage: bool,
    pub dirty: bool,
    pub config: SwitchConfig,
    pub config_error: Option<String>,
    /// Bounded `(session_key, provider) -> account_id` affinity map.
    sticky: HashMap<(String, String), String>,
    sticky_order: VecDeque<(String, String)>,
    /// Round-robin cursor per provider.
    rr_cursor: HashMap<String, usize>,
    /// Pending failover error dedup queues (bidirectional so conduit-first and
    /// intercept-first orderings both avoid double-counting a single failed attempt).
    selected_dedup: VecDeque<PendingFailureDedup>,
    observed_dedup: VecDeque<PendingFailureDedup>,
}

impl PoolEngine {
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
        // tried account is recorded before picking the next candidate, without double-counting
        // if the async observe conduit already delivered the matching `provider.attempt`.
        if input.attempt > 0
            && let (Some(prev_acct), Some(err)) =
                (input.tried_accounts.last(), input.last_error.as_ref())
        {
            if !consume_dedup(
                &mut self.observed_dedup,
                &input.provider,
                prev_acct,
                err.http_status,
                now_ms,
            ) {
                self.state
                    .account_mut(&input.provider, prev_acct)
                    .record_failure(
                        now_ms,
                        err.http_status,
                        (!err.error_class.is_empty()).then_some(err.error_class.as_str()),
                        err.retry_after_secs,
                        None,
                        &policy,
                    );
                push_dedup(
                    &mut self.selected_dedup,
                    &input.provider,
                    prev_acct,
                    err.http_status,
                    now_ms,
                );
                self.dirty = true;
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
            // In manual mode on attempt 0, if the user's chosen account was cooling we still
            // let the host decide or fall through; returning None hands control to Tier-2 fallback.
            return (None, changed);
        }

        let chosen: &AccountCandidate = match policy.mode {
            PoolMode::Manual => {
                if let Some(pref) = &policy.preferred_account
                    && let Some(c) = eligible.iter().find(|c| Self::matches_ref(c, pref))
                {
                    c
                } else if let Some(c) = eligible.iter().find(|c| c.active) {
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
                        .min_by_key(|c| {
                            self.state
                                .account(&input.provider, &c.account_id)
                                .and_then(|h| h.last_used_ms)
                                .unwrap_or(0)
                        })
                        .unwrap_or(eligible[0])
                }
            }
        };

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
                self.state
                    .account_mut(&obs.provider, &obs.account_id)
                    .record_success(
                        now_ms,
                        obs.http_status,
                        obs.latency_ms,
                        obs.input_tokens,
                        obs.output_tokens,
                    );
                self.dirty = true;
                true
            }
            "error" => {
                if consume_dedup(
                    &mut self.selected_dedup,
                    &obs.provider,
                    &obs.account_id,
                    obs.http_status,
                    now_ms,
                ) {
                    // Already recorded synchronously in `select_account(attempt > 0)`.
                    // Still fill in latency_ms if we didn't have it yet.
                    let health = self.state.account_mut(&obs.provider, &obs.account_id);
                    if health.last_latency_ms.is_none() && obs.latency_ms > 0 {
                        health.last_latency_ms = Some(obs.latency_ms);
                        self.dirty = true;
                        return true;
                    }
                    return false;
                }
                self.state
                    .account_mut(&obs.provider, &obs.account_id)
                    .record_failure(
                        now_ms,
                        obs.http_status,
                        obs.error_class.as_deref(),
                        obs.retry_after_secs,
                        Some(obs.latency_ms),
                        &policy,
                    );
                push_dedup(
                    &mut self.observed_dedup,
                    &obs.provider,
                    &obs.account_id,
                    obs.http_status,
                    now_ms,
                );
                if !obs.root_session.is_empty() {
                    self.clear_sticky_if_matches(&obs.root_session, &obs.provider, &obs.account_id);
                }
                self.dirty = true;
                true
            }
            "mid_stream_error" => {
                // Mid-stream failures are never replayed automatically, but we record them
                // so subsequent turns can route around failing accounts.
                self.state
                    .account_mut(&obs.provider, &obs.account_id)
                    .record_failure(
                        now_ms,
                        obs.http_status,
                        obs.error_class.as_deref(),
                        obs.retry_after_secs,
                        Some(obs.latency_ms),
                        &policy,
                    );
                if !obs.root_session.is_empty() {
                    self.clear_sticky_if_matches(&obs.root_session, &obs.provider, &obs.account_id);
                }
                self.dirty = true;
                true
            }
            _ => false,
        }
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
            let ov = self.state.overrides.entry(provider.to_owned()).or_default();
            ov.preferred_account = Some(account_id.to_owned());
            // Remove from disabled list if previously disabled.
            if let Some(disabled) = &mut ov.disabled {
                disabled.retain(|d| d != account_id && label.is_none_or(|l| d != l));
            }
        }
        self.dirty = true;
    }

    /// Remove all sticky entries for a session when `session.end` is observed.
    pub fn clear_session(&mut self, session_id: &str) {
        self.sticky.retain(|(s, _), _| s != session_id);
        self.sticky_order.retain(|(s, _)| s != session_id);
    }

    /// Update provider mode override.
    pub fn set_mode(&mut self, provider: &str, mode: PoolMode) {
        self.state
            .overrides
            .entry(provider.to_owned())
            .or_default()
            .mode = Some(mode);
        self.dirty = true;
    }

    /// Update provider policy override fields (`mode`, `sticky_session`, `disabled`).
    pub fn update_policy(
        &mut self,
        provider: &str,
        mode: Option<PoolMode>,
        sticky_session: Option<bool>,
        disabled: Option<Vec<String>>,
    ) {
        let ov = self.state.overrides.entry(provider.to_owned()).or_default();
        if let Some(m) = mode {
            ov.mode = Some(m);
        }
        if let Some(s) = sticky_session {
            ov.sticky_session = Some(s);
        }
        if let Some(d) = disabled {
            ov.disabled = Some(d);
        }
        self.dirty = true;
    }

    /// Enable or disable a specific account in a provider's pool.
    pub fn set_account_enabled(
        &mut self,
        provider: &str,
        account_id: &str,
        label: Option<&str>,
        enabled: bool,
    ) {
        let base_disabled = self.effective_policy(provider).disabled;
        let ov = self.state.overrides.entry(provider.to_owned()).or_default();
        let list = ov.disabled.get_or_insert(base_disabled);
        list.retain(|d| d != account_id && label.is_none_or(|l| d != l));
        if !enabled {
            list.push(label.unwrap_or(account_id).to_owned());
        }
        self.dirty = true;
    }

    /// Reset cooldown for one account or all accounts of a provider.
    pub fn reset_cooldown(&mut self, provider: &str, account_id: Option<&str>) -> usize {
        let mut count = 0;
        if let Some(map) = self.state.accounts.get_mut(provider) {
            match account_id {
                Some(id) => {
                    if let Some(h) = map.get_mut(id) {
                        h.reset_cooldown();
                        count = 1;
                    }
                }
                None => {
                    for h in map.values_mut() {
                        h.reset_cooldown();
                        count += 1;
                    }
                }
            }
        }
        self.dirty = true;
        count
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

fn push_dedup(
    queue: &mut VecDeque<PendingFailureDedup>,
    provider: &str,
    account_id: &str,
    http_status: Option<u32>,
    now_ms: u64,
) {
    prune_dedup(queue, now_ms);
    queue.push_back(PendingFailureDedup {
        provider: provider.to_owned(),
        account_id: account_id.to_owned(),
        http_status,
        recorded_at_ms: now_ms,
    });
    while queue.len() > 256 {
        queue.pop_front();
    }
}

fn consume_dedup(
    queue: &mut VecDeque<PendingFailureDedup>,
    provider: &str,
    account_id: &str,
    http_status: Option<u32>,
    now_ms: u64,
) -> bool {
    prune_dedup(queue, now_ms);
    if let Some(idx) = queue.iter().position(|d| {
        d.provider == provider
            && d.account_id == account_id
            && (d.http_status == http_status || d.http_status.is_none() || http_status.is_none())
    }) {
        queue.remove(idx);
        true
    } else {
        false
    }
}

fn prune_dedup(queue: &mut VecDeque<PendingFailureDedup>, now_ms: u64) {
    while let Some(front) = queue.front() {
        if now_ms.saturating_sub(front.recorded_at_ms) > FAILOVER_DEDUP_WINDOW_MS {
            queue.pop_front();
        } else {
            break;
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

        // Primary is in cooldown for 60s
        let h1 = engine.state.account("mock", "1").unwrap();
        assert!(h1.is_cooling(2_000));
        assert_eq!(h1.consecutive_429, 1);
        assert_eq!(h1.total_errors, 1);

        // Delayed async provider.attempt for the same 429 does NOT double-increment counters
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
            },
            1_400,
        );

        let err_429 = ProviderAttemptError {
            error_class: "rate_limited".into(),
            http_status: Some(429),
            retry_after_secs: Some(60),
            message: "rate limited".into(),
        };
        let (out1, _) = engine.select_account(
            Some("sess_1"),
            &select_input("sess_1", "mock", candidates, 1, vec!["1"], Some(err_429)),
            1_500,
        );
        assert_eq!(out1.unwrap().select_account.as_deref(), Some("2"));

        let h1 = engine.state.account("mock", "1").unwrap();
        assert_eq!(h1.consecutive_429, 1);
        assert_eq!(h1.total_errors, 1);
        assert_eq!(h1.total_requests, 1);
    }
}
