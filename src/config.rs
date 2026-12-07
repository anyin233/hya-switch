//! Live configuration parsing for `~/.config/hya/bundles/anyin233/switch.toml`.

use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Scheduling mode for selecting accounts in a provider pool.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PoolMode {
    /// Always use the host's active/preferred account; do not auto-failover.
    Manual,
    /// Priority-ordered automatic failover when an account is rate-limited or unhealthy.
    #[default]
    Failover,
    /// Distribute sessions/requests evenly across healthy accounts in rotation.
    RoundRobin,
    /// Prefer the healthy account with the oldest (or never) last-used timestamp.
    LeastRecentlyUsed,
}

impl PoolMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Manual => "manual",
            Self::Failover => "failover",
            Self::RoundRobin => "round_robin",
            Self::LeastRecentlyUsed => "least_recently_used",
        }
    }
}

impl fmt::Display for PoolMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for PoolMode {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "manual" => Ok(Self::Manual),
            "failover" => Ok(Self::Failover),
            "round_robin" | "round-robin" | "rr" => Ok(Self::RoundRobin),
            "least_recently_used" | "least-recently-used" | "lru" => Ok(Self::LeastRecentlyUsed),
            other => Err(format!(
                "invalid pool mode `{other}`; expected one of: manual, failover, round_robin, least_recently_used"
            )),
        }
    }
}

/// Global defaults from `[defaults]`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DefaultsConfig {
    pub mode: PoolMode,
    pub rate_limit_base_secs: u64,
    pub rate_limit_max_secs: u64,
    pub respect_retry_after: bool,
    pub auth_error_cooldown_secs: u64,
    pub server_error_threshold: u32,
    pub server_error_cooldown_secs: u64,
    pub sticky_session: bool,
    pub max_account_attempts: u32,
}

impl Default for DefaultsConfig {
    fn default() -> Self {
        Self {
            mode: PoolMode::Failover,
            rate_limit_base_secs: 60,
            rate_limit_max_secs: 900,
            respect_retry_after: true,
            auth_error_cooldown_secs: 3600,
            server_error_threshold: 3,
            server_error_cooldown_secs: 30,
            sticky_session: true,
            max_account_attempts: 4,
        }
    }
}

/// Optional per-provider settings from `[providers.<id>]`.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ProviderConfig {
    pub mode: Option<PoolMode>,
    pub sticky_session: Option<bool>,
    pub order: Vec<String>,
    pub disabled: Vec<String>,
    pub rate_limit_base_secs: Option<u64>,
    pub rate_limit_max_secs: Option<u64>,
    pub respect_retry_after: Option<bool>,
    pub auth_error_cooldown_secs: Option<u64>,
    pub server_error_threshold: Option<u32>,
    pub server_error_cooldown_secs: Option<u64>,
    pub max_account_attempts: Option<u32>,
}

/// Runtime overrides stored in `host.BundleStorage` via CLI / HTTP API.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct ProviderOverride {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<PoolMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sticky_session: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disabled: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preferred_account: Option<String>,
}

/// Merged effective policy for a single provider.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EffectivePolicy {
    pub mode: PoolMode,
    pub sticky_session: bool,
    pub order: Vec<String>,
    pub disabled: Vec<String>,
    pub preferred_account: Option<String>,
    pub rate_limit_base_secs: u64,
    pub rate_limit_max_secs: u64,
    pub respect_retry_after: bool,
    pub auth_error_cooldown_secs: u64,
    pub server_error_threshold: u32,
    pub server_error_cooldown_secs: u64,
    pub max_account_attempts: u32,
}

/// Parsed `switch.toml` configuration.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct SwitchConfig {
    pub defaults: DefaultsConfig,
    pub providers: BTreeMap<String, ProviderConfig>,
}

impl SwitchConfig {
    /// Parse the JSON value returned by `CatalogReader.BundleConfig`.
    pub fn parse(value: Value) -> Result<Self, String> {
        if value.is_null() {
            return Ok(Self::default());
        }
        let obj = value
            .as_object()
            .ok_or_else(|| "switch.toml root must be a table".to_owned())?;

        let mut cfg = Self::default();

        if let Some(defs) = obj.get("defaults") {
            let map = defs
                .as_object()
                .ok_or_else(|| "[defaults] must be a table".to_owned())?;
            if let Some(m) = get_opt_str(map, "mode", "[defaults]")? {
                cfg.defaults.mode = PoolMode::from_str(&m)?;
            }
            if let Some(v) = get_opt_u64(map, "rate_limit_base_secs", "[defaults]")? {
                cfg.defaults.rate_limit_base_secs = v.max(1);
            }
            if let Some(v) = get_opt_u64(map, "rate_limit_max_secs", "[defaults]")? {
                cfg.defaults.rate_limit_max_secs = v.max(1);
            }
            if cfg.defaults.rate_limit_max_secs < cfg.defaults.rate_limit_base_secs {
                cfg.defaults.rate_limit_max_secs = cfg.defaults.rate_limit_base_secs;
            }
            if let Some(v) = get_opt_bool(map, "respect_retry_after", "[defaults]")? {
                cfg.defaults.respect_retry_after = v;
            }
            if let Some(v) = get_opt_u64(map, "auth_error_cooldown_secs", "[defaults]")? {
                cfg.defaults.auth_error_cooldown_secs = v.max(1);
            }
            if let Some(v) = get_opt_u32(map, "server_error_threshold", "[defaults]")? {
                cfg.defaults.server_error_threshold = v.max(1);
            }
            if let Some(v) = get_opt_u64(map, "server_error_cooldown_secs", "[defaults]")? {
                cfg.defaults.server_error_cooldown_secs = v.max(1);
            }
            if let Some(v) = get_opt_bool(map, "sticky_session", "[defaults]")? {
                cfg.defaults.sticky_session = v;
            }
            if let Some(v) = get_opt_u32(map, "max_account_attempts", "[defaults]")? {
                cfg.defaults.max_account_attempts = v.clamp(1, 32);
            }
        }

        if let Some(provs) = obj.get("providers") {
            let map = provs
                .as_object()
                .ok_or_else(|| "[providers] must be a table".to_owned())?;
            for (provider_id, raw) in map {
                let ctx = format!("[providers.{provider_id}]");
                let pmap = raw
                    .as_object()
                    .ok_or_else(|| format!("{ctx} must be a table"))?;
                let mut p = ProviderConfig::default();
                if let Some(m) = get_opt_str(pmap, "mode", &ctx)? {
                    p.mode = Some(PoolMode::from_str(&m)?);
                }
                p.sticky_session = get_opt_bool(pmap, "sticky_session", &ctx)?;
                p.order = get_opt_str_list(pmap, "order", &ctx)?;
                p.disabled = get_opt_str_list(pmap, "disabled", &ctx)?;
                p.rate_limit_base_secs =
                    get_opt_u64(pmap, "rate_limit_base_secs", &ctx)?.map(|v| v.max(1));
                p.rate_limit_max_secs =
                    get_opt_u64(pmap, "rate_limit_max_secs", &ctx)?.map(|v| v.max(1));
                p.respect_retry_after = get_opt_bool(pmap, "respect_retry_after", &ctx)?;
                p.auth_error_cooldown_secs =
                    get_opt_u64(pmap, "auth_error_cooldown_secs", &ctx)?.map(|v| v.max(1));
                p.server_error_threshold =
                    get_opt_u32(pmap, "server_error_threshold", &ctx)?.map(|v| v.max(1));
                p.server_error_cooldown_secs =
                    get_opt_u64(pmap, "server_error_cooldown_secs", &ctx)?.map(|v| v.max(1));
                p.max_account_attempts =
                    get_opt_u32(pmap, "max_account_attempts", &ctx)?.map(|v| v.clamp(1, 32));
                cfg.providers.insert(provider_id.clone(), p);
            }
        }

        Ok(cfg)
    }

    /// Compute effective policy for a provider by merging `[defaults]`, `[providers.<id>]`,
    /// and persisted runtime overrides from `host.BundleStorage`.
    pub fn effective_policy(
        &self,
        provider: &str,
        runtime_override: Option<&ProviderOverride>,
    ) -> EffectivePolicy {
        let p = self.providers.get(provider);
        let d = &self.defaults;
        let rate_limit_base_secs = p
            .and_then(|c| c.rate_limit_base_secs)
            .unwrap_or(d.rate_limit_base_secs);
        let rate_limit_max_secs = p
            .and_then(|c| c.rate_limit_max_secs)
            .unwrap_or(d.rate_limit_max_secs)
            .max(rate_limit_base_secs);
        let disabled = runtime_override
            .and_then(|o| o.disabled.clone())
            .unwrap_or_else(|| p.map(|c| c.disabled.clone()).unwrap_or_default());
        EffectivePolicy {
            mode: runtime_override
                .and_then(|o| o.mode)
                .or_else(|| p.and_then(|c| c.mode))
                .unwrap_or(d.mode),
            sticky_session: runtime_override
                .and_then(|o| o.sticky_session)
                .or_else(|| p.and_then(|c| c.sticky_session))
                .unwrap_or(d.sticky_session),
            order: p.map(|c| c.order.clone()).unwrap_or_default(),
            disabled,
            preferred_account: runtime_override.and_then(|o| o.preferred_account.clone()),
            rate_limit_base_secs,
            rate_limit_max_secs,
            respect_retry_after: p
                .and_then(|c| c.respect_retry_after)
                .unwrap_or(d.respect_retry_after),
            auth_error_cooldown_secs: p
                .and_then(|c| c.auth_error_cooldown_secs)
                .unwrap_or(d.auth_error_cooldown_secs),
            server_error_threshold: p
                .and_then(|c| c.server_error_threshold)
                .unwrap_or(d.server_error_threshold),
            server_error_cooldown_secs: p
                .and_then(|c| c.server_error_cooldown_secs)
                .unwrap_or(d.server_error_cooldown_secs),
            max_account_attempts: p
                .and_then(|c| c.max_account_attempts)
                .unwrap_or(d.max_account_attempts),
        }
    }
}

fn get_opt_str(
    map: &serde_json::Map<String, Value>,
    key: &str,
    ctx: &str,
) -> Result<Option<String>, String> {
    match map.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.clone())),
        Some(_) => Err(format!("{ctx}.{key} must be a string")),
    }
}

fn get_opt_bool(
    map: &serde_json::Map<String, Value>,
    key: &str,
    ctx: &str,
) -> Result<Option<bool>, String> {
    match map.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Bool(b)) => Ok(Some(*b)),
        Some(_) => Err(format!("{ctx}.{key} must be a boolean")),
    }
}

fn get_opt_u64(
    map: &serde_json::Map<String, Value>,
    key: &str,
    ctx: &str,
) -> Result<Option<u64>, String> {
    match map.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(n)) => n
            .as_u64()
            .map(Some)
            .ok_or_else(|| format!("{ctx}.{key} must be a non-negative integer")),
        Some(_) => Err(format!("{ctx}.{key} must be a non-negative integer")),
    }
}

fn get_opt_u32(
    map: &serde_json::Map<String, Value>,
    key: &str,
    ctx: &str,
) -> Result<Option<u32>, String> {
    match get_opt_u64(map, key, ctx)? {
        None => Ok(None),
        Some(v) => u32::try_from(v)
            .map(Some)
            .map_err(|_| format!("{ctx}.{key} is out of range")),
    }
}

fn get_opt_str_list(
    map: &serde_json::Map<String, Value>,
    key: &str,
    ctx: &str,
) -> Result<Vec<String>, String> {
    match map.get(key) {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Array(items)) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                let s = item
                    .as_str()
                    .ok_or_else(|| format!("{ctx}.{key} must be an array of strings"))?;
                let trimmed = s.trim();
                if !trimmed.is_empty() {
                    out.push(trimmed.to_owned());
                }
            }
            Ok(out)
        }
        Some(_) => Err(format!("{ctx}.{key} must be an array of strings")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn null_config_yields_sensible_defaults() {
        let cfg = SwitchConfig::parse(Value::Null).unwrap();
        assert_eq!(cfg.defaults, DefaultsConfig::default());
        let pol = cfg.effective_policy("anthropic", None);
        assert_eq!(pol.mode, PoolMode::Failover);
        assert!(pol.sticky_session);
        assert_eq!(pol.rate_limit_base_secs, 60);
        assert_eq!(pol.rate_limit_max_secs, 900);
        assert_eq!(pol.auth_error_cooldown_secs, 3600);
        assert_eq!(pol.server_error_threshold, 3);
        assert_eq!(pol.max_account_attempts, 4);
    }

    #[test]
    fn parses_full_toml_shape_and_merges_overrides() {
        let cfg = SwitchConfig::parse(json!({
            "defaults": {
                "mode": "failover",
                "rate_limit_base_secs": 30,
                "rate_limit_max_secs": 300,
                "respect_retry_after": true,
                "auth_error_cooldown_secs": 1800,
                "server_error_threshold": 2,
                "server_error_cooldown_secs": 15,
                "sticky_session": false,
                "max_account_attempts": 6
            },
            "providers": {
                "anthropic": {
                    "mode": "round-robin",
                    "sticky_session": true,
                    "order": ["personal", "team"],
                    "disabled": ["relay"]
                }
            }
        }))
        .unwrap();

        let pol = cfg.effective_policy("anthropic", None);
        assert_eq!(pol.mode, PoolMode::RoundRobin);
        assert!(pol.sticky_session);
        assert_eq!(pol.order, vec!["personal", "team"]);
        assert_eq!(pol.disabled, vec!["relay"]);
        assert_eq!(pol.rate_limit_base_secs, 30);

        let ov = ProviderOverride {
            mode: Some(PoolMode::LeastRecentlyUsed),
            sticky_session: Some(false),
            disabled: Some(vec![]),
            preferred_account: Some("team".into()),
        };
        let merged = cfg.effective_policy("anthropic", Some(&ov));
        assert_eq!(merged.mode, PoolMode::LeastRecentlyUsed);
        assert!(!merged.sticky_session);
        assert!(merged.disabled.is_empty());
        assert_eq!(merged.preferred_account.as_deref(), Some("team"));
    }

    #[test]
    fn rejects_invalid_mode_and_wrong_types() {
        assert!(SwitchConfig::parse(json!("oops")).is_err());
        assert!(
            SwitchConfig::parse(json!({
                "providers": { "openai": { "mode": "random_garbage" } }
            }))
            .is_err()
        );
        assert!(
            SwitchConfig::parse(json!({
                "defaults": { "rate_limit_base_secs": -5 }
            }))
            .is_err()
        );
        assert!(
            SwitchConfig::parse(json!({
                "providers": { "openai": { "order": [123] } }
            }))
            .is_err()
        );
    }

    #[test]
    fn mode_aliases_parse_cleanly() {
        assert_eq!(PoolMode::from_str("manual").unwrap(), PoolMode::Manual);
        assert_eq!(PoolMode::from_str("failover").unwrap(), PoolMode::Failover);
        assert_eq!(
            PoolMode::from_str("round-robin").unwrap(),
            PoolMode::RoundRobin
        );
        assert_eq!(
            PoolMode::from_str("round_robin").unwrap(),
            PoolMode::RoundRobin
        );
        assert_eq!(
            PoolMode::from_str("lru").unwrap(),
            PoolMode::LeastRecentlyUsed
        );
        assert_eq!(
            PoolMode::from_str("least-recently-used").unwrap(),
            PoolMode::LeastRecentlyUsed
        );
        assert_eq!(
            PoolMode::from_str("least_recently_used").unwrap(),
            PoolMode::LeastRecentlyUsed
        );
    }
}
