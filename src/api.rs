//! Response models, JSON serialization and aligned CLI text rendering for `BundleApi`.

use std::fmt::Write as _;

use hya_bundle_sdk::wire::bundle::AccountCandidate;
use hya_bundle_sdk::wire::host::ProviderAccountsGroup;
use serde::Serialize;
use serde_json::{Value, json};

use crate::health::{AccountHealth, AccountStatus, ProbeRecord};
use crate::pool::PoolEngine;

/// Redacted view of a single account in a provider pool (zero secrets).
#[derive(Clone, Debug, Serialize)]
pub struct AccountSnapshot {
    pub account_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    pub display_name: String,
    pub auth_kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub email: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_url_host: Option<String>,
    pub active: bool,
    pub signed_in: bool,
    pub expired: bool,
    pub disabled: bool,
    pub status: String,
    pub cooldown_remaining_secs: u64,
    pub consecutive_429: u32,
    pub consecutive_5xx: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_http_status: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error_class: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_used_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_latency_ms: Option<u64>,
    pub total_requests: u64,
    pub total_errors: u64,
    pub tokens_in: u64,
    pub tokens_out: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_probe: Option<ProbeRecord>,
}

/// Summary of one provider's account pool.
#[derive(Clone, Debug, Serialize)]
pub struct ProviderSnapshot {
    pub provider: String,
    pub mode: String,
    pub sticky_session: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub active_account: Option<String>,
    pub cooling_count: usize,
    pub error_count: usize,
    pub accounts: Vec<AccountSnapshot>,
}

/// Global status snapshot returned by `GET /status` and `hya switch status --json`.
#[derive(Clone, Debug, Serialize)]
pub struct StatusSnapshot {
    pub bundle_version: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub config_error: Option<String>,
    pub providers: Vec<ProviderSnapshot>,
}

/// Probe result for a single account.
#[derive(Clone, Debug, Serialize)]
pub struct AccountProbeOutcome {
    pub provider: String,
    pub account_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    pub display_name: String,
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub http_status: Option<u32>,
    pub latency_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Build a `ProviderSnapshot` combining redacted host account metadata with pool policy & health.
pub fn build_provider_snapshot(
    engine: &PoolEngine,
    group: &ProviderAccountsGroup,
    now_ms: u64,
) -> ProviderSnapshot {
    let policy = engine.effective_policy(&group.provider);
    let ordered = PoolEngine::ordered_candidates(&group.accounts, &policy);

    let mut cooling_count = 0usize;
    let mut error_count = 0usize;
    let mut active_account = None;
    let mut accounts = Vec::with_capacity(ordered.len());

    let preferred = policy.preferred_account.as_deref();

    for cand in ordered {
        let disabled = PoolEngine::is_disabled(cand, &policy);
        let health = engine
            .state
            .account(&group.provider, &cand.account_id)
            .cloned()
            .unwrap_or_default();
        let eff_status = health.effective_status(now_ms);
        let rem = health.cooldown_remaining_secs(now_ms);
        if !disabled {
            match eff_status {
                AccountStatus::Cooldown => cooling_count += 1,
                AccountStatus::AuthError => error_count += 1,
                AccountStatus::Healthy => {}
            }
        }
        let is_active = if let Some(pref) = preferred {
            PoolEngine::matches_ref(cand, pref)
        } else {
            cand.active
        };
        let display_name = display_name(cand);
        if is_active && active_account.is_none() {
            active_account = Some(display_name.clone());
        }
        let status = if disabled {
            "disabled".to_owned()
        } else if !cand.signed_in {
            "signed_out".to_owned()
        } else {
            eff_status.as_str().to_owned()
        };

        accounts.push(account_snapshot(
            cand,
            display_name,
            is_active,
            disabled,
            status,
            rem,
            health,
        ));
    }

    if active_account.is_none() {
        active_account = accounts.first().map(|a| a.display_name.clone());
    }

    ProviderSnapshot {
        provider: group.provider.clone(),
        mode: policy.mode.as_str().to_owned(),
        sticky_session: policy.sticky_session,
        active_account,
        cooling_count,
        error_count,
        accounts,
    }
}

fn account_snapshot(
    cand: &AccountCandidate,
    display_name: String,
    active: bool,
    disabled: bool,
    status: String,
    cooldown_remaining_secs: u64,
    health: AccountHealth,
) -> AccountSnapshot {
    AccountSnapshot {
        account_id: cand.account_id.clone(),
        label: cand.label.clone(),
        display_name,
        auth_kind: cand.auth_kind.clone(),
        email: cand.email.clone(),
        base_url_host: cand.base_url_host.clone(),
        active,
        signed_in: cand.signed_in,
        expired: cand.expired,
        disabled,
        status,
        cooldown_remaining_secs,
        consecutive_429: health.consecutive_429,
        consecutive_5xx: health.consecutive_5xx,
        last_http_status: health.last_http_status,
        last_error_class: health.last_error_class,
        last_used_ms: health.last_used_ms,
        last_latency_ms: health.last_latency_ms,
        total_requests: health.total_requests,
        total_errors: health.total_errors,
        tokens_in: health.tokens_in,
        tokens_out: health.tokens_out,
        last_probe: health.last_probe,
    }
}

/// Build the full `StatusSnapshot` across all (or one filtered) providers.
pub fn build_status_snapshot(
    engine: &PoolEngine,
    version: &str,
    groups: &[ProviderAccountsGroup],
    now_ms: u64,
) -> StatusSnapshot {
    let mut providers: Vec<ProviderSnapshot> = groups
        .iter()
        .map(|g| build_provider_snapshot(engine, g, now_ms))
        .collect();
    providers.sort_by(|a, b| a.provider.cmp(&b.provider));
    StatusSnapshot {
        bundle_version: version.to_owned(),
        config_error: engine.config_error.clone(),
        providers,
    }
}

pub fn display_name(cand: &AccountCandidate) -> String {
    cand.label
        .as_deref()
        .filter(|l| !l.is_empty())
        .map_or_else(|| cand.account_id.clone(), str::to_owned)
}

/// Render `StatusSnapshot` as a human-readable CLI table.
pub fn render_status_text(snap: &StatusSnapshot) -> String {
    let mut out = format!("hya-switch {}\n", snap.bundle_version);
    if let Some(err) = &snap.config_error {
        let _ = writeln!(out, "config warning: {err} (using defaults)");
    }
    if snap.providers.is_empty() {
        out.push_str(
            "no provider accounts configured (register with `hya auth login <provider> --new --label <name>`)\n",
        );
        return out;
    }

    for prov in &snap.providers {
        let sticky = if prov.sticky_session { "on" } else { "off" };
        let _ = writeln!(
            out,
            "\nProvider: {}  (mode={}, sticky={})",
            prov.provider, prov.mode, sticky
        );
        if prov.accounts.is_empty() {
            out.push_str("  (no accounts)\n");
            continue;
        }
        let rows: Vec<[String; 7]> = prov
            .accounts
            .iter()
            .map(|a| {
                let name = match &a.label {
                    Some(l) if l != &a.account_id => format!("{} ({})", l, a.account_id),
                    _ => a.account_id.clone(),
                };
                let endpoint = a.base_url_host.as_deref().unwrap_or("default").to_owned();
                let active = if a.active { "*" } else { "" }.to_owned();
                let status = format_account_status(a);
                let req_err = format!("{}/{}", a.total_requests, a.total_errors);
                let tokens = format!("{}/{}", a.tokens_in, a.tokens_out);
                [
                    name,
                    a.auth_kind.clone(),
                    endpoint,
                    active,
                    status,
                    req_err,
                    tokens,
                ]
            })
            .collect();

        let headers = [
            "ACCOUNT",
            "TYPE",
            "ENDPOINT",
            "ACT",
            "STATUS",
            "REQ/ERR",
            "TOKENS(IN/OUT)",
        ];
        let mut widths = headers.map(str::len);
        for row in &rows {
            for (i, cell) in row.iter().enumerate() {
                widths[i] = widths[i].max(cell.len());
            }
        }
        let _ = writeln!(
            out,
            "  {:<w0$}  {:<w1$}  {:<w2$}  {:<w3$}  {:<w4$}  {:<w5$}  {}",
            headers[0],
            headers[1],
            headers[2],
            headers[3],
            headers[4],
            headers[5],
            headers[6],
            w0 = widths[0],
            w1 = widths[1],
            w2 = widths[2],
            w3 = widths[3],
            w4 = widths[4],
            w5 = widths[5],
        );
        for row in &rows {
            let _ = writeln!(
                out,
                "  {:<w0$}  {:<w1$}  {:<w2$}  {:<w3$}  {:<w4$}  {:<w5$}  {}",
                row[0],
                row[1],
                row[2],
                row[3],
                row[4],
                row[5],
                row[6],
                w0 = widths[0],
                w1 = widths[1],
                w2 = widths[2],
                w3 = widths[3],
                w4 = widths[4],
                w5 = widths[5],
            );
        }
    }
    out
}

pub fn format_account_status(a: &AccountSnapshot) -> String {
    if a.disabled {
        return "disabled".into();
    }
    if !a.signed_in {
        return "signed_out".into();
    }
    match a.status.as_str() {
        "cooldown" if a.cooldown_remaining_secs > 0 => {
            format!("cooldown ({}s)", a.cooldown_remaining_secs)
        }
        "auth_error" if a.cooldown_remaining_secs > 0 => {
            format!("auth_error ({}s)", a.cooldown_remaining_secs)
        }
        other => other.to_owned(),
    }
}

/// Render probe outcomes as human-readable CLI output.
pub fn render_probe_text(outcomes: &[AccountProbeOutcome]) -> String {
    if outcomes.is_empty() {
        return "no accounts probed\n".into();
    }
    let mut out = String::new();
    for o in outcomes {
        let status = o.http_status.map_or_else(|| "-".into(), |c| c.to_string());
        let state = if o.ok { "ok" } else { "fail" };
        let _ = write!(
            out,
            "{} / {}: {} (http={}, {}ms)",
            o.provider, o.display_name, state, status, o.latency_ms
        );
        if let Some(err) = &o.error {
            let _ = write!(out, " - {err}");
        }
        out.push('\n');
    }
    out
}

/// Wrap text or JSON output in the `{ stdout, stderr, exit_code }` envelope required by `hya` CLI.
pub fn cli_ok_text(stdout: String) -> (u32, Value) {
    (
        200,
        json!({ "stdout": stdout, "stderr": "", "exit_code": 0 }),
    )
}

pub fn cli_ok_json(value: &impl Serialize) -> (u32, Value) {
    let stdout = match serde_json::to_string_pretty(value) {
        Ok(s) => format!("{s}\n"),
        Err(e) => return cli_err(format!("failed to encode JSON: {e}")),
    };
    (
        200,
        json!({ "stdout": stdout, "stderr": "", "exit_code": 0 }),
    )
}

pub fn cli_err(message: impl Into<String>) -> (u32, Value) {
    let mut msg = message.into();
    if !msg.ends_with('\n') {
        msg.push('\n');
    }
    (200, json!({ "stdout": "", "stderr": msg, "exit_code": 1 }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::SwitchConfig;

    #[test]
    fn renders_status_text_and_json_with_cooldown_and_zero_secrets() {
        let mut engine = PoolEngine::default();
        let pol = SwitchConfig::default().effective_policy("mock", None);
        engine.state.account_mut("mock", "1").record_failure(
            1_000,
            Some(429),
            Some("rate_limited"),
            Some(60),
            Some(15),
            &pol,
        );
        engine.state.account_mut("mock", "2").record_success(
            2_000,
            Some(200),
            40,
            Some(10),
            Some(5),
        );

        let groups = vec![ProviderAccountsGroup {
            provider: "mock".into(),
            accounts: vec![
                AccountCandidate {
                    account_id: "1".into(),
                    label: Some("primary".into()),
                    auth_kind: "api".into(),
                    email: None,
                    base_url_host: Some("127.0.0.1:9999".into()),
                    active: true,
                    signed_in: true,
                    expired: false,
                },
                AccountCandidate {
                    account_id: "2".into(),
                    label: Some("backup".into()),
                    auth_kind: "api".into(),
                    email: None,
                    base_url_host: Some("127.0.0.1:9999".into()),
                    active: false,
                    signed_in: true,
                    expired: false,
                },
            ],
        }];

        let snap = build_status_snapshot(&engine, "0.1.0", &groups, 11_000);
        assert_eq!(snap.providers.len(), 1);
        assert_eq!(snap.providers[0].cooling_count, 1);
        assert_eq!(snap.providers[0].accounts[0].status, "cooldown");
        assert_eq!(snap.providers[0].accounts[0].cooldown_remaining_secs, 50);
        assert_eq!(snap.providers[0].accounts[1].status, "healthy");
        assert_eq!(snap.providers[0].accounts[1].total_requests, 1);

        let text = render_status_text(&snap);
        assert!(text.contains("Provider: mock"));
        assert!(text.contains("primary (1)"));
        assert!(text.contains("cooldown (50s)"));
        assert!(text.contains("backup (2)"));
        assert!(text.contains("1/0"));

        let (code, body) = cli_ok_json(&snap);
        assert_eq!(code, 200);
        assert_eq!(body["exit_code"], 0);
        let parsed: Value = serde_json::from_str(body["stdout"].as_str().unwrap()).unwrap();
        assert_eq!(parsed["providers"][0]["provider"], "mock");
    }

    #[test]
    fn cli_error_sets_nonzero_exit_code() {
        let (status, body) = cli_err("account not found");
        assert_eq!(status, 200);
        assert_eq!(body["exit_code"], 1);
        assert_eq!(body["stderr"], "account not found\n");
    }
}
