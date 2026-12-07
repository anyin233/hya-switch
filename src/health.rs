//! Account health, cooldown, circuit breaker and persisted state (zero secrets).

use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::config::{EffectivePolicy, PoolMode, ProviderOverride};

pub const STATE_SCHEMA_VERSION: u32 = 1;
pub const STORAGE_SCOPE: &str = "global";
pub const STORAGE_KEY: &str = "pool_state_v1";

/// Current health status of an account in the pool.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AccountStatus {
    #[default]
    Healthy,
    Cooldown,
    AuthError,
}

impl AccountStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Healthy => "healthy",
            Self::Cooldown => "cooldown",
            Self::AuthError => "auth_error",
        }
    }
}

/// Last host-side probe result for an account (no secret data).
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct ProbeRecord {
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http_status: Option<u32>,
    pub latency_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub checked_at_ms: u64,
}

/// Per-account health, cooldown and usage telemetry persisted in `host.BundleStorage`.
///
/// Strictly contains zero credentials, keys, tokens, or authorization headers.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct AccountHealth {
    #[serde(default)]
    pub status: AccountStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cooldown_until_ms: Option<u64>,
    #[serde(default)]
    pub consecutive_429: u32,
    #[serde(default)]
    pub consecutive_5xx: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_http_status: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error_class: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_used_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_latency_ms: Option<u64>,
    #[serde(default)]
    pub total_requests: u64,
    #[serde(default)]
    pub total_errors: u64,
    #[serde(default)]
    pub tokens_in: u64,
    #[serde(default)]
    pub tokens_out: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_probe: Option<ProbeRecord>,
}

impl AccountHealth {
    /// Whether this account is currently cooling down or circuit-broken at `now_ms`.
    pub fn is_cooling(&self, now_ms: u64) -> bool {
        self.cooldown_until_ms.is_some_and(|until| until > now_ms)
    }

    /// Remaining cooldown seconds (ceiling), or `0` if healthy/expired.
    pub fn cooldown_remaining_secs(&self, now_ms: u64) -> u64 {
        match self.cooldown_until_ms {
            Some(until) if until > now_ms => (until - now_ms).div_ceil(1000),
            _ => 0,
        }
    }

    /// Effective status accounting for expired cooldown timestamps.
    pub fn effective_status(&self, now_ms: u64) -> AccountStatus {
        if self.is_cooling(now_ms) {
            self.status
        } else {
            AccountStatus::Healthy
        }
    }

    /// Record a successful provider attempt.
    ///
    /// Counters (`total_requests`, `tokens_in`, `tokens_out`) are always incremented additively
    /// so CAS replay never drops concurrent increments; status/cooldown/timestamp fields only
    /// advance when `now_ms` is at least as recent as `last_used_ms`.
    pub fn record_success(
        &mut self,
        now_ms: u64,
        http_status: Option<u32>,
        latency_ms: u64,
        input_tokens: Option<u64>,
        output_tokens: Option<u64>,
    ) {
        self.total_requests = self.total_requests.saturating_add(1);
        if let Some(t) = input_tokens {
            self.tokens_in = self.tokens_in.saturating_add(t);
        }
        if let Some(t) = output_tokens {
            self.tokens_out = self.tokens_out.saturating_add(t);
        }
        if self.last_used_ms.is_none_or(|prev| now_ms >= prev) {
            self.status = AccountStatus::Healthy;
            self.cooldown_until_ms = None;
            self.consecutive_429 = 0;
            self.consecutive_5xx = 0;
            self.last_http_status = http_status.or(Some(200));
            self.last_error_class = None;
            self.last_used_ms = Some(now_ms);
            self.last_latency_ms = Some(latency_ms);
        }
    }

    /// Record a failed provider attempt and update cooldown/circuit-breaker state.
    ///
    /// Request and error counters are always incremented additively; status/cooldown fields
    /// advance when `now_ms` is at least as recent as `last_used_ms`.
    pub fn record_failure(
        &mut self,
        now_ms: u64,
        http_status: Option<u32>,
        error_class: Option<&str>,
        retry_after_secs: Option<u64>,
        latency_ms: Option<u64>,
        policy: &EffectivePolicy,
    ) {
        self.total_requests = self.total_requests.saturating_add(1);
        self.total_errors = self.total_errors.saturating_add(1);

        if self.last_used_ms.is_some_and(|prev| now_ms < prev) {
            return;
        }

        self.last_http_status = http_status;
        self.last_error_class = error_class.map(str::to_owned);
        self.last_used_ms = Some(now_ms);
        if let Some(ms) = latency_ms {
            self.last_latency_ms = Some(ms);
        }

        let kind = classify_failure(http_status, error_class);
        match kind {
            FailureKind::RateLimit => {
                self.consecutive_429 = self.consecutive_429.saturating_add(1);
                self.consecutive_5xx = 0;
                let secs = compute_rate_limit_cooldown_secs(
                    self.consecutive_429,
                    retry_after_secs,
                    policy,
                );
                self.status = AccountStatus::Cooldown;
                self.cooldown_until_ms = Some(now_ms.saturating_add(secs.saturating_mul(1000)));
            }
            FailureKind::Auth => {
                self.consecutive_429 = 0;
                self.consecutive_5xx = 0;
                self.status = AccountStatus::AuthError;
                self.cooldown_until_ms = Some(
                    now_ms.saturating_add(policy.auth_error_cooldown_secs.saturating_mul(1000)),
                );
            }
            FailureKind::ServerOrTransport => {
                self.consecutive_5xx = self.consecutive_5xx.saturating_add(1);
                if self.consecutive_5xx >= policy.server_error_threshold.max(1) {
                    self.status = AccountStatus::Cooldown;
                    self.cooldown_until_ms = Some(
                        now_ms
                            .saturating_add(policy.server_error_cooldown_secs.saturating_mul(1000)),
                    );
                }
            }
            FailureKind::Other => {
                // Non-retryable client errors (e.g. 400 invalid prompt) do not cool down the account.
            }
        }
    }

    /// Manually clear cooldown or auth_error circuit-breaker state.
    pub fn reset_cooldown(&mut self) {
        self.status = AccountStatus::Healthy;
        self.cooldown_until_ms = None;
        self.consecutive_429 = 0;
        self.consecutive_5xx = 0;
        self.last_error_class = None;
    }

    /// Record a host probe outcome without altering request counters.
    pub fn record_probe(
        &mut self,
        now_ms: u64,
        ok: bool,
        http_status: Option<u32>,
        latency_ms: u64,
        error: Option<String>,
        policy: &EffectivePolicy,
    ) {
        if self
            .last_probe
            .as_ref()
            .is_some_and(|p| now_ms < p.checked_at_ms)
        {
            return;
        }
        self.last_probe = Some(ProbeRecord {
            ok,
            http_status,
            latency_ms,
            error: error.map(|e| truncate_sanitized(&e, 200)),
            checked_at_ms: now_ms,
        });
        if ok {
            if self.status != AccountStatus::Healthy {
                self.reset_cooldown();
            }
            self.last_http_status = http_status.or(Some(200));
            self.last_latency_ms = Some(latency_ms);
        } else if matches!(http_status, Some(401 | 403)) {
            self.status = AccountStatus::AuthError;
            self.cooldown_until_ms =
                Some(now_ms.saturating_add(policy.auth_error_cooldown_secs.saturating_mul(1000)));
            self.last_http_status = http_status;
            self.last_error_class = Some("auth".into());
        } else if http_status == Some(429) {
            self.consecutive_429 = self.consecutive_429.saturating_add(1);
            let secs = compute_rate_limit_cooldown_secs(self.consecutive_429, None, policy);
            self.status = AccountStatus::Cooldown;
            self.cooldown_until_ms = Some(now_ms.saturating_add(secs.saturating_mul(1000)));
            self.last_http_status = Some(429);
            self.last_error_class = Some("rate_limited".into());
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FailureKind {
    RateLimit,
    Auth,
    ServerOrTransport,
    Other,
}

fn classify_failure(http_status: Option<u32>, error_class: Option<&str>) -> FailureKind {
    if let Some(code) = http_status {
        if code == 429 {
            return FailureKind::RateLimit;
        }
        if code == 401 || code == 403 {
            return FailureKind::Auth;
        }
        if code >= 500 || code == 408 {
            return FailureKind::ServerOrTransport;
        }
    }
    match error_class
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase()
        .as_str()
    {
        "rate_limited" | "rate_limit" | "too_many_requests" | "quota" => FailureKind::RateLimit,
        "auth" | "auth_expired" | "unauthorized" | "forbidden" | "invalid_api_key" => {
            FailureKind::Auth
        }
        "server" | "server_error" | "overloaded" | "retryable" | "transport" | "network"
        | "timeout" | "connection" => FailureKind::ServerOrTransport,
        _ => FailureKind::Other,
    }
}

/// Compute 429 cooldown seconds: honor `Retry-After` when configured, else exponential backoff
/// capped at `rate_limit_max_secs`.
pub fn compute_rate_limit_cooldown_secs(
    consecutive_429: u32,
    retry_after_secs: Option<u64>,
    policy: &EffectivePolicy,
) -> u64 {
    if policy.respect_retry_after
        && let Some(ra) = retry_after_secs
        && ra > 0
    {
        return ra;
    }
    let exp = consecutive_429.saturating_sub(1).min(10);
    let factor = 1u64 << exp;
    policy
        .rate_limit_base_secs
        .saturating_mul(factor)
        .min(policy.rate_limit_max_secs.max(policy.rate_limit_base_secs))
        .max(1)
}

/// Persisted bundle state stored in `host.BundleStorage` under `("global", "pool_state_v1")`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PersistedPoolState {
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub overrides: BTreeMap<String, ProviderOverride>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub accounts: BTreeMap<String, BTreeMap<String, AccountHealth>>,
}

fn default_schema_version() -> u32 {
    STATE_SCHEMA_VERSION
}

impl Default for PersistedPoolState {
    fn default() -> Self {
        Self {
            schema_version: STATE_SCHEMA_VERSION,
            overrides: BTreeMap::new(),
            accounts: BTreeMap::new(),
        }
    }
}

impl PersistedPoolState {
    pub fn account_mut(&mut self, provider: &str, account_id: &str) -> &mut AccountHealth {
        self.accounts
            .entry(provider.to_owned())
            .or_default()
            .entry(account_id.to_owned())
            .or_default()
    }

    pub fn account(&self, provider: &str, account_id: &str) -> Option<&AccountHealth> {
        self.accounts
            .get(provider)
            .and_then(|map| map.get(account_id))
    }
}

/// Atomic state mutation logged in memory and replayed onto fresh remote state on CAS conflict.
///
/// Using operation replay instead of whole-snapshot max-merging guarantees that concurrent
/// counter increments are additive and independent provider policy edits (e.g. `mode` vs
/// `sticky_session` vs `disabled`) never overwrite one another.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PendingOp {
    RecordSuccess {
        provider: String,
        account_id: String,
        now_ms: u64,
        http_status: Option<u32>,
        latency_ms: u64,
        input_tokens: Option<u64>,
        output_tokens: Option<u64>,
    },
    RecordFailure {
        provider: String,
        account_id: String,
        now_ms: u64,
        http_status: Option<u32>,
        error_class: Option<String>,
        retry_after_secs: Option<u64>,
        latency_ms: Option<u64>,
        policy: EffectivePolicy,
    },
    BackfillLatency {
        provider: String,
        account_id: String,
        latency_ms: u64,
    },
    RecordProbe {
        provider: String,
        account_id: String,
        now_ms: u64,
        ok: bool,
        http_status: Option<u32>,
        latency_ms: u64,
        error: Option<String>,
        policy: EffectivePolicy,
    },
    ResetCooldown {
        provider: String,
        account_id: Option<String>,
    },
    SetMode {
        provider: String,
        mode: PoolMode,
    },
    SetSticky {
        provider: String,
        sticky_session: bool,
    },
    SetDisabledList {
        provider: String,
        disabled: Vec<String>,
    },
    SetAccountDisabled {
        provider: String,
        account_id: String,
        label: Option<String>,
        disabled: bool,
        fallback_disabled: Vec<String>,
    },
    SetPreferred {
        provider: String,
        account_id: String,
        label: Option<String>,
    },
}

impl PendingOp {
    /// Apply this mutation to `state`.
    pub fn apply(&self, state: &mut PersistedPoolState) {
        match self {
            Self::RecordSuccess {
                provider,
                account_id,
                now_ms,
                http_status,
                latency_ms,
                input_tokens,
                output_tokens,
            } => {
                state.account_mut(provider, account_id).record_success(
                    *now_ms,
                    *http_status,
                    *latency_ms,
                    *input_tokens,
                    *output_tokens,
                );
            }
            Self::RecordFailure {
                provider,
                account_id,
                now_ms,
                http_status,
                error_class,
                retry_after_secs,
                latency_ms,
                policy,
            } => {
                state.account_mut(provider, account_id).record_failure(
                    *now_ms,
                    *http_status,
                    error_class.as_deref(),
                    *retry_after_secs,
                    *latency_ms,
                    policy,
                );
            }
            Self::BackfillLatency {
                provider,
                account_id,
                latency_ms,
            } => {
                if *latency_ms > 0
                    && let Some(h) = state
                        .accounts
                        .get_mut(provider)
                        .and_then(|m| m.get_mut(account_id))
                    && h.last_latency_ms.is_none()
                {
                    h.last_latency_ms = Some(*latency_ms);
                }
            }
            Self::RecordProbe {
                provider,
                account_id,
                now_ms,
                ok,
                http_status,
                latency_ms,
                error,
                policy,
            } => {
                state.account_mut(provider, account_id).record_probe(
                    *now_ms,
                    *ok,
                    *http_status,
                    *latency_ms,
                    error.clone(),
                    policy,
                );
            }
            Self::ResetCooldown {
                provider,
                account_id,
            } => {
                if let Some(map) = state.accounts.get_mut(provider) {
                    match account_id.as_deref() {
                        Some(id) => {
                            if let Some(h) = map.get_mut(id) {
                                h.reset_cooldown();
                            }
                        }
                        None => {
                            for h in map.values_mut() {
                                h.reset_cooldown();
                            }
                        }
                    }
                }
            }
            Self::SetMode { provider, mode } => {
                state.overrides.entry(provider.clone()).or_default().mode = Some(*mode);
            }
            Self::SetSticky {
                provider,
                sticky_session,
            } => {
                state
                    .overrides
                    .entry(provider.clone())
                    .or_default()
                    .sticky_session = Some(*sticky_session);
            }
            Self::SetDisabledList { provider, disabled } => {
                state
                    .overrides
                    .entry(provider.clone())
                    .or_default()
                    .disabled = Some(disabled.clone());
            }
            Self::SetAccountDisabled {
                provider,
                account_id,
                label,
                disabled,
                fallback_disabled,
            } => {
                let ov = state.overrides.entry(provider.clone()).or_default();
                let list = ov.disabled.get_or_insert_with(|| fallback_disabled.clone());
                list.retain(|d| d != account_id && label.as_deref().is_none_or(|l| d != l));
                if *disabled {
                    list.push(label.as_deref().unwrap_or(account_id).to_owned());
                }
            }
            Self::SetPreferred {
                provider,
                account_id,
                label,
            } => {
                let ov = state.overrides.entry(provider.clone()).or_default();
                ov.preferred_account = Some(account_id.clone());
                if let Some(disabled) = &mut ov.disabled {
                    disabled.retain(|d| d != account_id && label.as_deref().is_none_or(|l| d != l));
                }
            }
        }
    }
}

pub fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

fn truncate_sanitized(s: &str, max_chars: usize) -> String {
    let cleaned: String = s
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .take(max_chars)
        .collect();
    cleaned.trim().to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::SwitchConfig;

    fn default_policy() -> EffectivePolicy {
        SwitchConfig::default().effective_policy("anthropic", None)
    }

    #[test]
    fn rate_limit_honors_retry_after_and_exponential_backoff_caps() {
        let mut pol = default_policy();
        pol.rate_limit_base_secs = 60;
        pol.rate_limit_max_secs = 300;
        pol.respect_retry_after = true;

        let mut h = AccountHealth::default();
        // 1st 429 with Retry-After: 45 -> honors 45s
        h.record_failure(
            1_000,
            Some(429),
            Some("rate_limited"),
            Some(45),
            Some(12),
            &pol,
        );
        assert_eq!(h.status, AccountStatus::Cooldown);
        assert_eq!(h.consecutive_429, 1);
        assert_eq!(h.cooldown_until_ms, Some(46_000));
        assert!(h.is_cooling(10_000));
        assert_eq!(h.cooldown_remaining_secs(10_000), 36);

        // 2nd 429 without Retry-After -> 60 * 2^1 = 120s
        h.record_failure(
            50_000,
            Some(429),
            Some("rate_limited"),
            None,
            Some(15),
            &pol,
        );
        assert_eq!(h.consecutive_429, 2);
        assert_eq!(h.cooldown_until_ms, Some(170_000));

        // 3rd 429 without Retry-After -> 60 * 2^2 = 240s
        h.record_failure(200_000, Some(429), Some("rate_limited"), None, None, &pol);
        assert_eq!(h.consecutive_429, 3);
        assert_eq!(h.cooldown_until_ms, Some(440_000));

        // 4th 429 without Retry-After -> 60 * 2^3 = 480s, capped at 300s
        h.record_failure(500_000, Some(429), Some("rate_limited"), None, None, &pol);
        assert_eq!(h.consecutive_429, 4);
        assert_eq!(h.cooldown_until_ms, Some(800_000));
    }

    #[test]
    fn auth_error_trips_long_cooldown_and_resets_on_manual_reset() {
        let pol = default_policy();
        let mut h = AccountHealth::default();
        h.record_failure(10_000, Some(401), Some("auth"), None, Some(20), &pol);
        assert_eq!(h.status, AccountStatus::AuthError);
        assert_eq!(h.cooldown_until_ms, Some(10_000 + 3_600_000));
        assert!(h.is_cooling(100_000));

        h.reset_cooldown();
        assert_eq!(h.status, AccountStatus::Healthy);
        assert!(!h.is_cooling(100_000));
        assert_eq!(h.consecutive_429, 0);
        assert_eq!(h.consecutive_5xx, 0);
    }

    #[test]
    fn server_errors_require_consecutive_threshold_and_clear_on_success() {
        let mut pol = default_policy();
        pol.server_error_threshold = 3;
        pol.server_error_cooldown_secs = 30;

        let mut h = AccountHealth::default();
        h.record_failure(1_000, Some(502), Some("server"), None, None, &pol);
        assert!(!h.is_cooling(1_000));
        assert_eq!(h.consecutive_5xx, 1);

        h.record_failure(2_000, Some(503), Some("server"), None, None, &pol);
        assert!(!h.is_cooling(2_000));
        assert_eq!(h.consecutive_5xx, 2);

        h.record_failure(3_000, Some(500), Some("server"), None, None, &pol);
        assert!(h.is_cooling(3_000));
        assert_eq!(h.status, AccountStatus::Cooldown);
        assert_eq!(h.cooldown_until_ms, Some(33_000));

        h.record_success(40_000, Some(200), 120, Some(100), Some(50));
        assert_eq!(h.status, AccountStatus::Healthy);
        assert!(!h.is_cooling(40_000));
        assert_eq!(h.consecutive_5xx, 0);
        assert_eq!(h.total_requests, 4);
        assert_eq!(h.total_errors, 3);
        assert_eq!(h.tokens_in, 100);
        assert_eq!(h.tokens_out, 50);
    }

    #[test]
    fn persisted_state_roundtrip_contains_zero_secret_fields() {
        let mut state = PersistedPoolState::default();
        let pol = default_policy();
        state.account_mut("anthropic", "1").record_failure(
            1_000,
            Some(429),
            Some("rate_limited"),
            Some(60),
            Some(50),
            &pol,
        );
        let serialized = serde_json::to_string(&state).unwrap();
        for forbidden in [
            "token",
            "api_key",
            "secret",
            "authorization",
            "access_token",
            "refresh_token",
        ] {
            // Note: tokens_in / tokens_out are counters, not auth tokens
            if forbidden != "token" {
                assert!(
                    !serialized.contains(forbidden),
                    "unexpected secret key `{forbidden}` in persisted state: {serialized}"
                );
            }
        }
        let decoded: PersistedPoolState = serde_json::from_str(&serialized).unwrap();
        assert_eq!(decoded, state);
    }
}
