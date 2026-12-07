//! `anyin233/switch`: multi-account provider pool, automatic 429/401 failover,
//! cooldown tracking, CLI, HTTP `BundleApi`, and TUI panel for `hya`.
//!
//! Zero plaintext credentials ever cross the Native ABI v3 boundary: the host manages
//! `auth.json` and `models.toml` account bindings, exposes redacted metadata via
//! `host.ProviderAccounts`, and resolves credentials internally for the `account_id`
//! selected by this bundle's `provider.select_account` hook.

mod api;
mod config;
mod health;
mod pool;

use std::str::FromStr;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use hya_bundle_sdk::conversion::{decode_body, json as attach_json};
use hya_bundle_sdk::dispatch::bundle::{bundle_api, hook, service};
use hya_bundle_sdk::dispatch::host::{bundle_storage, catalog_reader};
use hya_bundle_sdk::status::{STATUS_ABORTED, STATUS_FAILED_PRECONDITION, STATUS_NOT_FOUND};
use hya_bundle_sdk::wire::{self as w, bundle as b, handshake as hs, host as h, stream};
use hya_bundle_sdk::{
    AttachmentData, BundleAuthor, CallContext, CallError, NegotiateContext, Packet, Router,
    ServiceTask, decode_provider_attempt_observation, provider_attempt_interest,
    provider_select_account_interest,
};
use serde_json::{Value, json};

use crate::api::{
    AccountProbeOutcome, build_provider_snapshot, build_status_snapshot, cli_err, cli_ok_json,
    cli_ok_text, display_name, render_probe_text, render_status_text,
};
use crate::config::{PoolMode, SwitchConfig};
use crate::health::{PersistedPoolState, STORAGE_KEY, STORAGE_SCOPE, now_millis};
use crate::pool::PoolEngine;

pub const BUNDLE_ID: &str = "anyin233/switch";
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

const SERVICE_HANDLE: u64 = 1;
const HOOK_HANDLE: u64 = 2;
const API_HANDLE: u64 = 3;
const OBSERVE_CONDUIT_NAME: &str = "observations";
const MAX_CAS_CONFLICTS: usize = 8;

type Reply<M> = Result<Packet<M, AttachmentData>, CallError>;

#[derive(Default)]
struct Shared {
    engine: Mutex<PoolEngine>,
    /// Serializes all `BundleStorage` loads and CAS flushes within this generation so
    /// concurrent hooks, observe-conduit batches, and API mutations never race each other.
    flush_lock: tokio::sync::Mutex<()>,
    observe_conduit_id: Mutex<Option<u64>>,
    started: Mutex<bool>,
}

impl Shared {
    fn engine(&self) -> std::sync::MutexGuard<'_, PoolEngine> {
        self.engine.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn conduit_id(&self) -> Option<u64> {
        *self
            .observe_conduit_id
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

struct SwitchBundle {
    shared: Arc<Shared>,
    worker: Mutex<Option<ServiceTask>>,
}

impl BundleAuthor for SwitchBundle {
    fn new() -> Self {
        Self {
            shared: Arc::default(),
            worker: Mutex::default(),
        }
    }

    fn describe(&self) -> hs::DescribeResponse {
        use hs::registration::Descriptor;

        let ep = |id: &str, method: w::HttpMethod, path: &str, description: &str| b::Endpoint {
            id: id.into(),
            method: method as i32,
            scope: b::ApiScope::Global as i32,
            path: path.into(),
            description: description.into(),
        };

        hs::DescribeResponse {
            concurrency: hs::Concurrency::Concurrent as i32,
            requires: ["BundleStorage", "CatalogReader", "ProviderAccounts"]
                .map(|name| hs::InterfaceRequirement {
                    interface: format!("hya.native.v3.host.{name}"),
                    min_revision: 1,
                    min_host_release: None,
                })
                .into(),
            conduits: vec![hs::ConduitDeclaration {
                name: OBSERVE_CONDUIT_NAME.into(),
                direction: w::Direction::HostToBundle as i32,
                class: w::DeliveryClass::LosslessOrdered as i32,
                message_type: "hya.native.v3.stream.HookObservation".into(),
                session_byte_cap: 65536,
                ..Default::default()
            }],
            exports: vec![hs::Export {
                interface: "hya.native.v3.bundle.Service".into(),
                interface_id: service::ID,
                revision: service::REVISION,
                handle: SERVICE_HANDLE,
                name: "switch".into(),
                ..Default::default()
            }],
            registrations: vec![
                hs::Registration {
                    handle: HOOK_HANDLE,
                    interface_id: hook::ID,
                    descriptor: Some(Descriptor::Hook(b::HookRegistration {
                        interests: vec![
                            provider_select_account_interest(),
                            provider_attempt_interest(OBSERVE_CONDUIT_NAME),
                            b::HookInterest {
                                point: b::HookPoint::SessionEnd as i32,
                                mode: b::HookMode::Observe as i32,
                                observe_conduit: OBSERVE_CONDUIT_NAME.into(),
                                ..Default::default()
                            },
                        ],
                        ..Default::default()
                    })),
                },
                hs::Registration {
                    handle: API_HANDLE,
                    interface_id: bundle_api::ID,
                    descriptor: Some(Descriptor::Api(b::ApiRegistration {
                        endpoints: vec![
                            // REST HTTP & TUI endpoints
                            ep(
                                "http_status",
                                w::HttpMethod::Get,
                                "/status",
                                "Global multi-account pool status, modes, cooldowns and telemetry.",
                            ),
                            ep(
                                "provider_accounts",
                                w::HttpMethod::Get,
                                "/providers/{provider}/accounts",
                                "Detailed account pool status for one provider.",
                            ),
                            ep(
                                "provider_use",
                                w::HttpMethod::Post,
                                "/providers/{provider}/use",
                                "Switch the active or session-pinned account for a provider.",
                            ),
                            ep(
                                "provider_policy",
                                w::HttpMethod::Post,
                                "/providers/{provider}/policy",
                                "Update scheduling mode, stickiness, or disabled accounts for a provider.",
                            ),
                            ep(
                                "account_cooldown_reset",
                                w::HttpMethod::Post,
                                "/providers/{provider}/accounts/{account}/cooldown/reset",
                                "Reset cooldown or auth_error circuit breaker for an account.",
                            ),
                            ep(
                                "account_probe",
                                w::HttpMethod::Post,
                                "/providers/{provider}/accounts/{account}/probe",
                                "Execute a host-side health probe for an account.",
                            ),
                            // CLI endpoints (`hya switch ...`) returning { stdout, stderr, exit_code }
                            ep(
                                "cli_status",
                                w::HttpMethod::Post,
                                "/cli/status",
                                "CLI entrypoint for `hya switch status`.",
                            ),
                            ep(
                                "cli_use",
                                w::HttpMethod::Post,
                                "/cli/use",
                                "CLI entrypoint for `hya switch use`.",
                            ),
                            ep(
                                "cli_mode",
                                w::HttpMethod::Post,
                                "/cli/mode",
                                "CLI entrypoint for `hya switch mode`.",
                            ),
                            ep(
                                "cli_enable",
                                w::HttpMethod::Post,
                                "/cli/enable",
                                "CLI entrypoint for `hya switch enable`.",
                            ),
                            ep(
                                "cli_disable",
                                w::HttpMethod::Post,
                                "/cli/disable",
                                "CLI entrypoint for `hya switch disable`.",
                            ),
                            ep(
                                "cli_cooldown_reset",
                                w::HttpMethod::Post,
                                "/cli/cooldown/reset",
                                "CLI entrypoint for `hya switch cooldown reset`.",
                            ),
                            ep(
                                "cli_probe",
                                w::HttpMethod::Post,
                                "/cli/probe",
                                "CLI entrypoint for `hya switch probe`.",
                            ),
                        ],
                    })),
                },
            ],
            ..Default::default()
        }
    }

    fn negotiate(&self, context: &NegotiateContext) -> Result<(), CallError> {
        if let Some(id) = context
            .conduits
            .iter()
            .find(|g| g.name == OBSERVE_CONDUIT_NAME)
            .and_then(|g| g.conduit.as_ref())
            .map(|c| c.id)
        {
            *self
                .shared
                .observe_conduit_id
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = Some(id);
        }
        Ok(())
    }

    fn route(router: &mut Router<Self>) {
        hya_bundle_sdk::register_interface!(router, service);
        hya_bundle_sdk::register_interface!(router, hook);
        hya_bundle_sdk::register_interface!(router, bundle_api);
    }
}

impl service::Handler<CallContext<'_>, AttachmentData> for SwitchBundle {
    async fn start(
        &self,
        ctx: &CallContext<'_>,
        _: Packet<b::ExportRef, AttachmentData>,
    ) -> Reply<w::Empty> {
        ensure_loaded(ctx, &self.shared).await;
        refresh_config(ctx, &self.shared).await;
        *self
            .shared
            .started
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = true;

        let shared = Arc::clone(&self.shared);
        let task = ctx
            .spawn_service(move |ctx| Box::pin(async move { observe_loop(ctx, &shared).await }))?;
        *self.worker.lock().unwrap_or_else(PoisonError::into_inner) = Some(task);
        Ok(Packet::default())
    }

    async fn stop(
        &self,
        ctx: &CallContext<'_>,
        _: Packet<b::StopRequest, AttachmentData>,
    ) -> Reply<w::Empty> {
        let task = self
            .worker
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(task) = task {
            let _ = task.stop().await;
        }
        // Best-effort final drain & flush on shutdown so short-lived runs (`hya exec`)
        // persist their final `provider.attempt` observation before the host exits.
        drain_pending_observations(ctx, &self.shared).await;
        let _ = persist_state(ctx, &self.shared).await;
        *self
            .shared
            .started
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = false;
        Ok(Packet::default())
    }

    async fn health(
        &self,
        _: &CallContext<'_>,
        _: Packet<b::ExportRef, AttachmentData>,
    ) -> Reply<b::HealthResponse> {
        let running = self
            .worker
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .is_some_and(|t| !t.is_finished());
        let cfg_err = self.shared.engine().config_error.clone();
        Ok(Packet::new(b::HealthResponse {
            healthy: running && cfg_err.is_none(),
            status: match (running, cfg_err) {
                (false, _) => "stopped".into(),
                (true, Some(e)) => format!("config warning: {e}"),
                (true, None) => "running".into(),
            },
            details: None,
        }))
    }
}

impl hook::Handler<CallContext<'_>, AttachmentData> for SwitchBundle {
    async fn intercept(
        &self,
        ctx: &CallContext<'_>,
        request: Packet<b::InterceptRequest, AttachmentData>,
    ) -> Reply<b::InterceptResponse> {
        let mut reply = Packet::<b::InterceptResponse, AttachmentData>::default();
        let Some(b::intercept_request::Input::ProviderAccountSelect(input)) =
            &request.message.input
        else {
            return Ok(reply);
        };

        ensure_loaded(ctx, &self.shared).await;
        refresh_config(ctx, &self.shared).await;

        let now_ms = now_millis();
        let (outcome, changed) =
            self.shared
                .engine()
                .select_account(request.message.session.as_deref(), input, now_ms);
        if changed {
            let _ = persist_state(ctx, &self.shared).await;
        }
        if let Some(out) = outcome {
            reply.message.outcome =
                Some(b::intercept_response::Outcome::ProviderAccountSelect(out));
        }
        Ok(reply)
    }
}

impl bundle_api::Handler<CallContext<'_>, AttachmentData> for SwitchBundle {
    async fn handle(
        &self,
        ctx: &CallContext<'_>,
        request: Packet<b::HandleRequest, AttachmentData>,
    ) -> Reply<w::BundleApiResult> {
        ensure_loaded(ctx, &self.shared).await;
        refresh_config(ctx, &self.shared).await;
        // Drain any buffered observations so status queries reflect the latest turn immediately.
        drain_pending_observations(ctx, &self.shared).await;

        let (status, payload) = match request.message.api.as_str() {
            "http_status" => self.api_http_status(ctx, &request).await?,
            "provider_accounts" => self.api_provider_accounts(ctx, &request).await?,
            "provider_use" => self.api_provider_use(ctx, &request).await?,
            "provider_policy" => self.api_provider_policy(ctx, &request).await?,
            "account_cooldown_reset" => self.api_account_cooldown_reset(ctx, &request).await?,
            "account_probe" => self.api_account_probe(ctx, &request).await?,
            "cli_status" => self.cli_status(ctx, &request).await?,
            "cli_use" => self.cli_use(ctx, &request).await?,
            "cli_mode" => self.cli_mode(ctx, &request).await?,
            "cli_enable" => self.cli_toggle_account(ctx, &request, true).await?,
            "cli_disable" => self.cli_toggle_account(ctx, &request, false).await?,
            "cli_cooldown_reset" => self.cli_cooldown_reset(ctx, &request).await?,
            "cli_probe" => self.cli_probe(ctx, &request).await?,
            _ => return Err(STATUS_NOT_FOUND.into()),
        };

        let mut reply = Packet::new(w::BundleApiResult {
            status,
            ..Default::default()
        });
        reply.message.body = Some(attach_json(&mut reply, &payload)?);
        Ok(reply)
    }
}

impl SwitchBundle {
    async fn api_http_status(
        &self,
        ctx: &CallContext<'_>,
        request: &Packet<b::HandleRequest, AttachmentData>,
    ) -> Result<(u32, Value), CallError> {
        let provider = request
            .message
            .query
            .get("provider")
            .filter(|s| !s.is_empty())
            .cloned();
        let listed = ctx.host().list_provider_accounts(provider).await?;
        let snap = build_status_snapshot(
            &self.shared.engine(),
            VERSION,
            &listed.providers,
            now_millis(),
        );
        Ok((200, serde_json::to_value(snap).unwrap_or(Value::Null)))
    }

    async fn api_provider_accounts(
        &self,
        ctx: &CallContext<'_>,
        request: &Packet<b::HandleRequest, AttachmentData>,
    ) -> Result<(u32, Value), CallError> {
        let provider = path_param(request, "provider");
        if provider.is_empty() {
            return Ok((
                400,
                json!({ "error": "provider path parameter is required" }),
            ));
        }
        let listed = ctx
            .host()
            .list_provider_accounts(Some(provider.clone()))
            .await?;
        let Some(group) = listed
            .providers
            .into_iter()
            .find(|g| g.provider == provider)
        else {
            return Ok((
                404,
                json!({ "error": format!("no accounts found for provider `{provider}`") }),
            ));
        };
        let snap = build_provider_snapshot(&self.shared.engine(), &group, now_millis());
        Ok((200, serde_json::to_value(snap).unwrap_or(Value::Null)))
    }

    async fn api_provider_use(
        &self,
        ctx: &CallContext<'_>,
        request: &Packet<b::HandleRequest, AttachmentData>,
    ) -> Result<(u32, Value), CallError> {
        let provider = path_param(request, "provider");
        let payload = decode_optional_json(request)?;
        let account = payload
            .get("account")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let Some(account) = account else {
            return Ok((
                400,
                json!({ "error": "missing `account` field in JSON body" }),
            ));
        };
        let session = payload
            .get("session")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());

        match self.exec_use(ctx, &provider, account, session).await {
            Ok(res) => Ok((200, res)),
            Err((code, msg)) => Ok((code, json!({ "error": msg }))),
        }
    }

    async fn api_provider_policy(
        &self,
        ctx: &CallContext<'_>,
        request: &Packet<b::HandleRequest, AttachmentData>,
    ) -> Result<(u32, Value), CallError> {
        let provider = path_param(request, "provider");
        if provider.is_empty() {
            return Ok((
                400,
                json!({ "error": "provider path parameter is required" }),
            ));
        }
        let payload = decode_optional_json(request)?;

        let mode = match payload.get("mode").and_then(Value::as_str) {
            Some(raw) => match PoolMode::from_str(raw) {
                Ok(m) => Some(m),
                Err(e) => return Ok((400, json!({ "error": e }))),
            },
            None => None,
        };
        let sticky_session = payload.get("sticky_session").and_then(Value::as_bool);
        let disabled = match payload.get("disabled") {
            Some(Value::Array(items)) => {
                let mut out = Vec::with_capacity(items.len());
                for item in items {
                    let Some(s) = item.as_str() else {
                        return Ok((
                            400,
                            json!({ "error": "`disabled` must be an array of strings" }),
                        ));
                    };
                    out.push(s.to_owned());
                }
                Some(out)
            }
            Some(_) => {
                return Ok((
                    400,
                    json!({ "error": "`disabled` must be an array of strings" }),
                ));
            }
            None => None,
        };

        let enable_ref = payload
            .get("enable")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let disable_ref = payload
            .get("disable")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());

        if enable_ref.is_some() || disable_ref.is_some() {
            let listed = ctx
                .host()
                .list_provider_accounts(Some(provider.clone()))
                .await?;
            let cands = listed
                .providers
                .first()
                .map(|g| g.accounts.as_slice())
                .unwrap_or(&[]);
            if let Some(r) = enable_ref {
                let Some(cand) = PoolEngine::resolve_candidate(cands, r) else {
                    return Ok((
                        404,
                        json!({ "error": format!("account `{r}` not found for provider `{provider}`") }),
                    ));
                };
                self.shared.engine().set_account_enabled(
                    &provider,
                    &cand.account_id,
                    cand.label.as_deref(),
                    true,
                );
            }
            if let Some(r) = disable_ref {
                let Some(cand) = PoolEngine::resolve_candidate(cands, r) else {
                    return Ok((
                        404,
                        json!({ "error": format!("account `{r}` not found for provider `{provider}`") }),
                    ));
                };
                self.shared.engine().set_account_enabled(
                    &provider,
                    &cand.account_id,
                    cand.label.as_deref(),
                    false,
                );
            }
        }

        if mode.is_some() || sticky_session.is_some() || disabled.is_some() {
            self.shared
                .engine()
                .update_policy(&provider, mode, sticky_session, disabled);
        }

        if let Err(e) = persist_state(ctx, &self.shared).await {
            let (code, msg) = storage_err_response("failed to persist pool policy", &e);
            return Ok((code, json!({ "error": msg })));
        }

        let listed = ctx
            .host()
            .list_provider_accounts(Some(provider.clone()))
            .await?;
        let group = listed
            .providers
            .into_iter()
            .find(|g| g.provider == provider)
            .unwrap_or(h::ProviderAccountsGroup {
                provider: provider.clone(),
                accounts: Vec::new(),
            });
        let snap = build_provider_snapshot(&self.shared.engine(), &group, now_millis());
        Ok((200, serde_json::to_value(snap).unwrap_or(Value::Null)))
    }

    async fn api_account_cooldown_reset(
        &self,
        ctx: &CallContext<'_>,
        request: &Packet<b::HandleRequest, AttachmentData>,
    ) -> Result<(u32, Value), CallError> {
        let provider = path_param(request, "provider");
        let account = path_param(request, "account");
        let target =
            (!account.is_empty() && account != "*" && account != "all").then_some(account.as_str());
        match self.exec_cooldown_reset(ctx, &provider, target).await {
            Ok(res) => Ok((200, res)),
            Err((code, msg)) => Ok((code, json!({ "error": msg }))),
        }
    }

    async fn api_account_probe(
        &self,
        ctx: &CallContext<'_>,
        request: &Packet<b::HandleRequest, AttachmentData>,
    ) -> Result<(u32, Value), CallError> {
        let provider = path_param(request, "provider");
        let account = path_param(request, "account");
        let target =
            (!account.is_empty() && account != "*" && account != "all").then_some(account.as_str());
        match self.exec_probe(ctx, &provider, target).await {
            Ok(outcomes) => {
                if target.is_some()
                    && let Some(one) = outcomes.first()
                {
                    Ok((200, serde_json::to_value(one).unwrap_or(Value::Null)))
                } else {
                    Ok((200, json!({ "provider": provider, "results": outcomes })))
                }
            }
            Err((code, msg)) => Ok((code, json!({ "error": msg }))),
        }
    }

    async fn cli_status(
        &self,
        ctx: &CallContext<'_>,
        request: &Packet<b::HandleRequest, AttachmentData>,
    ) -> Result<(u32, Value), CallError> {
        let args = cli_args(request)?;
        let provider = opt_arg(&args, "provider");
        let as_json = flag_arg(&args, "json");
        let listed = ctx.host().list_provider_accounts(provider).await?;
        let snap = build_status_snapshot(
            &self.shared.engine(),
            VERSION,
            &listed.providers,
            now_millis(),
        );
        Ok(if as_json {
            cli_ok_json(&snap)
        } else {
            cli_ok_text(render_status_text(&snap))
        })
    }

    async fn cli_use(
        &self,
        ctx: &CallContext<'_>,
        request: &Packet<b::HandleRequest, AttachmentData>,
    ) -> Result<(u32, Value), CallError> {
        let args = cli_args(request)?;
        let as_json = flag_arg(&args, "json");
        let (Some(provider), Some(account)) =
            (opt_arg(&args, "provider"), opt_arg(&args, "account"))
        else {
            return Ok(cli_err("usage: hya switch use <provider> <account>"));
        };
        match self.exec_use(ctx, &provider, &account, None).await {
            Ok(res) => Ok(if as_json {
                cli_ok_json(&res)
            } else {
                let name = res["display_name"].as_str().unwrap_or(account.as_str());
                let id = res["account_id"].as_str().unwrap_or("");
                cli_ok_text(format!(
                    "Switched {provider} active account to {name} ({id})\n"
                ))
            }),
            Err((_, msg)) => Ok(cli_err(msg)),
        }
    }

    async fn cli_mode(
        &self,
        ctx: &CallContext<'_>,
        request: &Packet<b::HandleRequest, AttachmentData>,
    ) -> Result<(u32, Value), CallError> {
        let args = cli_args(request)?;
        let as_json = flag_arg(&args, "json");
        let (Some(provider), Some(mode_raw)) = (opt_arg(&args, "provider"), opt_arg(&args, "mode"))
        else {
            return Ok(cli_err(
                "usage: hya switch mode <provider> <manual|failover|round-robin|lru>",
            ));
        };
        let mode = match PoolMode::from_str(&mode_raw) {
            Ok(m) => m,
            Err(e) => return Ok(cli_err(e)),
        };
        self.shared.engine().set_mode(&provider, mode);
        if let Err(e) = persist_state(ctx, &self.shared).await {
            return Ok(cli_err(format!(
                "failed to persist pool mode: {}",
                e.message
            )));
        }
        let payload = json!({ "provider": provider, "mode": mode.as_str() });
        Ok(if as_json {
            cli_ok_json(&payload)
        } else {
            cli_ok_text(format!("Set {provider} pool mode to {mode}\n"))
        })
    }

    async fn cli_toggle_account(
        &self,
        ctx: &CallContext<'_>,
        request: &Packet<b::HandleRequest, AttachmentData>,
        enabled: bool,
    ) -> Result<(u32, Value), CallError> {
        let args = cli_args(request)?;
        let as_json = flag_arg(&args, "json");
        let verb = if enabled { "enable" } else { "disable" };
        let (Some(provider), Some(account)) =
            (opt_arg(&args, "provider"), opt_arg(&args, "account"))
        else {
            return Ok(cli_err(format!(
                "usage: hya switch {verb} <provider> <account>"
            )));
        };
        let listed = ctx
            .host()
            .list_provider_accounts(Some(provider.clone()))
            .await?;
        let cands = listed
            .providers
            .first()
            .map(|g| g.accounts.as_slice())
            .unwrap_or(&[]);
        let Some(cand) = PoolEngine::resolve_candidate(cands, &account) else {
            return Ok(cli_err(format!(
                "account `{account}` not found for provider `{provider}`"
            )));
        };
        self.shared.engine().set_account_enabled(
            &provider,
            &cand.account_id,
            cand.label.as_deref(),
            enabled,
        );
        if let Err(e) = persist_state(ctx, &self.shared).await {
            return Ok(cli_err(format!(
                "failed to persist pool state: {}",
                e.message
            )));
        }
        let name = display_name(cand);
        let payload = json!({
            "provider": provider,
            "account_id": cand.account_id,
            "label": cand.label,
            "disabled": !enabled,
        });
        Ok(if as_json {
            cli_ok_json(&payload)
        } else {
            let past = if enabled { "Enabled" } else { "Disabled" };
            cli_ok_text(format!(
                "{past} {provider} account {name} ({})\n",
                cand.account_id
            ))
        })
    }

    async fn cli_cooldown_reset(
        &self,
        ctx: &CallContext<'_>,
        request: &Packet<b::HandleRequest, AttachmentData>,
    ) -> Result<(u32, Value), CallError> {
        let args = cli_args(request)?;
        let as_json = flag_arg(&args, "json");
        let Some(provider) = opt_arg(&args, "provider") else {
            return Ok(cli_err(
                "usage: hya switch cooldown reset <provider> [account]",
            ));
        };
        let account = opt_arg(&args, "account");
        match self
            .exec_cooldown_reset(ctx, &provider, account.as_deref())
            .await
        {
            Ok(res) => Ok(if as_json {
                cli_ok_json(&res)
            } else {
                let target = account.as_deref().unwrap_or("all accounts");
                cli_ok_text(format!("Reset cooldown for {provider} ({target})\n"))
            }),
            Err((_, msg)) => Ok(cli_err(msg)),
        }
    }

    async fn cli_probe(
        &self,
        ctx: &CallContext<'_>,
        request: &Packet<b::HandleRequest, AttachmentData>,
    ) -> Result<(u32, Value), CallError> {
        let args = cli_args(request)?;
        let as_json = flag_arg(&args, "json");
        let Some(provider) = opt_arg(&args, "provider") else {
            return Ok(cli_err("usage: hya switch probe <provider> [account]"));
        };
        let account = opt_arg(&args, "account");
        match self.exec_probe(ctx, &provider, account.as_deref()).await {
            Ok(outcomes) => Ok(if as_json {
                cli_ok_json(&json!({ "provider": provider, "results": outcomes }))
            } else {
                cli_ok_text(render_probe_text(&outcomes))
            }),
            Err((_, msg)) => Ok(cli_err(msg)),
        }
    }

    async fn exec_use(
        &self,
        ctx: &CallContext<'_>,
        provider: &str,
        account_ref: &str,
        session_id: Option<&str>,
    ) -> Result<Value, (u32, String)> {
        if provider.is_empty() || account_ref.is_empty() {
            return Err((400, "provider and account are required".into()));
        }
        let listed = ctx
            .host()
            .list_provider_accounts(Some(provider.to_owned()))
            .await
            .map_err(|e| {
                (
                    500,
                    format!("failed to list provider accounts: {}", e.message),
                )
            })?;
        let cands = listed
            .providers
            .first()
            .map(|g| g.accounts.as_slice())
            .unwrap_or(&[]);
        let Some(cand) = PoolEngine::resolve_candidate(cands, account_ref).cloned() else {
            return Err((
                404,
                format!("account `{account_ref}` not found for provider `{provider}`"),
            ));
        };

        // For global switches on auth.json accounts, synchronize the host's active slot.
        // Declarative `cfg:` accounts live in `models.toml` and are selected via our hook.
        if session_id.is_none() && !cand.account_id.starts_with("cfg:") {
            ctx.host()
                .set_active_provider_account(provider.to_owned(), cand.account_id.clone())
                .await
                .map_err(|e| (400, format!("host SetActiveAccount failed: {}", e.message)))?;
        }

        self.shared.engine().apply_use(
            provider,
            &cand.account_id,
            cand.label.as_deref(),
            session_id,
        );
        persist_state(ctx, &self.shared)
            .await
            .map_err(|e| storage_err_response("failed to persist pool state", &e))?;

        Ok(json!({
            "provider": provider,
            "account_id": cand.account_id,
            "label": cand.label,
            "display_name": display_name(&cand),
            "session": session_id,
        }))
    }

    async fn exec_cooldown_reset(
        &self,
        ctx: &CallContext<'_>,
        provider: &str,
        account_ref: Option<&str>,
    ) -> Result<Value, (u32, String)> {
        if provider.is_empty() {
            return Err((400, "provider is required".into()));
        }
        let resolved_id = match account_ref {
            Some(r) => {
                let listed = ctx
                    .host()
                    .list_provider_accounts(Some(provider.to_owned()))
                    .await
                    .map_err(|e| (500, format!("failed to list accounts: {}", e.message)))?;
                let cands = listed
                    .providers
                    .first()
                    .map(|g| g.accounts.as_slice())
                    .unwrap_or(&[]);
                match PoolEngine::resolve_candidate(cands, r) {
                    Some(c) => Some(c.account_id.clone()),
                    None => {
                        // Allow resetting stale state keys even if account was removed.
                        if self.shared.engine().state.account(provider, r).is_some() {
                            Some(r.to_owned())
                        } else {
                            return Err((
                                404,
                                format!("account `{r}` not found for provider `{provider}`"),
                            ));
                        }
                    }
                }
            }
            None => None,
        };

        let reset_count = self
            .shared
            .engine()
            .reset_cooldown(provider, resolved_id.as_deref());
        persist_state(ctx, &self.shared)
            .await
            .map_err(|e| storage_err_response("failed to persist state", &e))?;

        Ok(json!({
            "provider": provider,
            "account": resolved_id,
            "reset_count": reset_count,
        }))
    }

    async fn exec_probe(
        &self,
        ctx: &CallContext<'_>,
        provider: &str,
        account_ref: Option<&str>,
    ) -> Result<Vec<AccountProbeOutcome>, (u32, String)> {
        if provider.is_empty() {
            return Err((400, "provider is required".into()));
        }
        let listed = ctx
            .host()
            .list_provider_accounts(Some(provider.to_owned()))
            .await
            .map_err(|e| (500, format!("failed to list accounts: {}", e.message)))?;
        let cands = listed
            .providers
            .first()
            .map(|g| g.accounts.clone())
            .unwrap_or_default();
        if cands.is_empty() {
            return Err((404, format!("no accounts found for provider `{provider}`")));
        }

        let targets: Vec<b::AccountCandidate> = match account_ref {
            Some(r) => match PoolEngine::resolve_candidate(&cands, r) {
                Some(c) => vec![c.clone()],
                None => {
                    return Err((
                        404,
                        format!("account `{r}` not found for provider `{provider}`"),
                    ));
                }
            },
            None => cands,
        };

        let mut outcomes = Vec::with_capacity(targets.len());
        let policy = self.shared.engine().effective_policy(provider);
        for cand in targets {
            let probe = ctx
                .host()
                .probe_provider_account(provider.to_owned(), cand.account_id.clone())
                .await
                .map_err(|e| (500, format!("probe failed: {}", e.message)))?;
            let now_ms = now_millis();
            self.shared.engine().record_probe(
                provider,
                &cand.account_id,
                now_ms,
                probe.ok,
                probe.http_status,
                probe.latency_ms,
                probe.error.clone(),
                policy.clone(),
            );
            outcomes.push(AccountProbeOutcome {
                provider: provider.to_owned(),
                account_id: cand.account_id.clone(),
                label: cand.label.clone(),
                display_name: display_name(&cand),
                ok: probe.ok,
                http_status: probe.http_status,
                latency_ms: probe.latency_ms,
                error: probe.error,
            });
        }
        persist_state(ctx, &self.shared)
            .await
            .map_err(|e| storage_err_response("failed to persist probe results", &e))?;
        Ok(outcomes)
    }
}

/// Background service loop consuming asynchronous `provider.attempt` and `session.end`
/// observations from the negotiated observe conduit and flushing state to `host.BundleStorage`.
async fn observe_loop(ctx: &CallContext<'_>, shared: &Shared) -> Result<(), CallError> {
    let Some(conduit_id) = shared.conduit_id() else {
        ctx.cancellation().cancelled().await;
        return Ok(());
    };
    let conduit = ctx.conduit(conduit_id)?;
    let enc = ctx.encoding() as u32;

    loop {
        let batch = tokio::select! {
            () = ctx.cancellation().cancelled() => return Ok(()),
            res = conduit.read(0, 64) => match res {
                Ok(b) => b,
                Err(_) => return Ok(()),
            },
        };
        let mut changed = false;
        let now_ms = now_millis();
        for rec in batch {
            if apply_conduit_record(shared, &rec.payload, enc, now_ms) {
                changed = true;
            }
        }
        if changed {
            let _ = persist_state(ctx, shared).await;
        }
    }
}

/// Best-effort bounded drain of any observations already queued in the conduit.
async fn drain_pending_observations(ctx: &CallContext<'_>, shared: &Shared) {
    let Some(conduit_id) = shared.conduit_id() else {
        return;
    };
    let Ok(conduit) = ctx.conduit(conduit_id) else {
        return;
    };
    let enc = ctx.encoding() as u32;
    let mut changed = false;
    for _ in 0..4 {
        match tokio::time::timeout(Duration::from_millis(15), conduit.read(0, 64)).await {
            Ok(Ok(batch)) if !batch.is_empty() => {
                let now_ms = now_millis();
                for rec in batch {
                    if apply_conduit_record(shared, &rec.payload, enc, now_ms) {
                        changed = true;
                    }
                }
            }
            _ => break,
        }
    }
    if changed {
        let _ = persist_state(ctx, shared).await;
    }
}

fn apply_conduit_record(shared: &Shared, payload: &[u8], encoding: u32, now_ms: u64) -> bool {
    let Ok(pkt) = Packet::<Vec<u8>, AttachmentData>::new(payload.to_vec())
        .decode::<stream::HookObservation>(encoding)
    else {
        return false;
    };
    let obs = pkt.message;
    match obs.hook_point_id.as_str() {
        "provider.attempt" => {
            if let Ok(attempt) = decode_provider_attempt_observation(&obs.payload_json) {
                return shared.engine().observe_attempt(&attempt, now_ms);
            }
            false
        }
        "session.end" => {
            if let Some(sid) = obs.session.as_deref() {
                shared.engine().clear_session(sid);
            }
            false
        }
        _ => false,
    }
}

fn state_key() -> h::StateKey {
    h::StateKey {
        bundle: BUNDLE_ID.into(),
        scope: STORAGE_SCOPE.into(),
        key: STORAGE_KEY.into(),
    }
}

fn storage_err_response(prefix: &str, err: &CallError) -> (u32, String) {
    let status = if matches!(err.code, STATUS_ABORTED | STATUS_FAILED_PRECONDITION) {
        409
    } else {
        500
    };
    let detail = if err.message.is_empty() {
        format!("storage status {}", err.code)
    } else {
        err.message.clone()
    };
    (status, format!("{prefix}: {detail}"))
}

/// Lazily load persisted pool state from `host.BundleStorage` once per generation.
async fn ensure_loaded(ctx: &CallContext<'_>, shared: &Shared) {
    if shared.engine().loaded_from_storage {
        return;
    }
    let _guard = shared.flush_lock.lock().await;
    if shared.engine().loaded_from_storage {
        return;
    }
    match ctx
        .host()
        .call(bundle_storage::GET_STATE, Packet::new(state_key()))
        .await
    {
        Ok(reply) => {
            let mut eng = shared.engine();
            if !eng.loaded_from_storage {
                if let Some(ref entry) = reply.message.entry {
                    if let Ok(Some(remote)) =
                        decode_body::<_, PersistedPoolState>(&reply, &entry.value)
                    {
                        eng.rebase_on_remote(remote, entry.version);
                    } else {
                        eng.state_version = entry.version;
                    }
                }
                eng.loaded_from_storage = true;
            }
        }
        Err(_) => {
            // Storage unavailable in isolated test contexts; keep in-memory state working.
        }
    }
}

/// Persist dirty state to `host.BundleStorage` using serialized optimistic CAS (`expected_version`)
/// with mutation-generation tracking and pending-operation replay on conflict.
async fn persist_state(ctx: &CallContext<'_>, shared: &Shared) -> Result<(), CallError> {
    let _guard = shared.flush_lock.lock().await;
    let mut conflicts = 0usize;

    loop {
        let (snapshot, version, snapshot_gen) = {
            let eng = shared.engine();
            if !eng.is_dirty() {
                return Ok(());
            }
            (eng.state.clone(), eng.state_version, eng.mutation_gen)
        };

        let mut pkt = Packet::new(h::PutStateRequest {
            key: Some(state_key()),
            value: None,
            expected_version: Some(version),
        });
        pkt.message.value = Some(attach_json(&mut pkt, &snapshot)?);

        match ctx.host().call(bundle_storage::PUT_STATE, pkt).await {
            Ok(reply) => {
                let mut eng = shared.engine();
                let new_version = reply
                    .message
                    .entry
                    .map_or(version.saturating_add(1), |e| e.version);
                eng.mark_flushed(snapshot_gen, new_version);
                if !eng.is_dirty() {
                    return Ok(());
                }
                // Additional mutations arrived while `PutState` was awaited; flush them next.
                conflicts = 0;
            }
            Err(e) if matches!(e.code, STATUS_ABORTED | STATUS_FAILED_PRECONDITION) => {
                conflicts += 1;
                if conflicts >= MAX_CAS_CONFLICTS {
                    let detail = if e.message.is_empty() {
                        format!("status {}", e.code)
                    } else {
                        e.message
                    };
                    let mut err = CallError::from(e.code);
                    err.message = format!(
                        "CAS conflict persisted after {MAX_CAS_CONFLICTS} attempts: {detail}"
                    );
                    return Err(err);
                }
                // Re-read latest remote state and replay all un-flushed pending ops onto it.
                let reply = ctx
                    .host()
                    .call(bundle_storage::GET_STATE, Packet::new(state_key()))
                    .await?;
                let mut eng = shared.engine();
                if let Some(ref entry) = reply.message.entry {
                    let remote = decode_body::<_, PersistedPoolState>(&reply, &entry.value)?
                        .unwrap_or_default();
                    eng.rebase_on_remote(remote, entry.version);
                } else {
                    eng.rebase_on_remote(PersistedPoolState::default(), 0);
                }
            }
            Err(e) => return Err(e),
        }
    }
}

/// Live-reload `~/.config/hya/bundles/anyin233/switch.toml` via `CatalogReader.BundleConfig`.
async fn refresh_config(ctx: &CallContext<'_>, shared: &Shared) {
    let request = Packet::new(h::BundleConfigRequest {
        bundle: String::new(),
        field_mask: None,
    });
    match ctx
        .host()
        .call(catalog_reader::BUNDLE_CONFIG, request)
        .await
    {
        Ok(reply) => match decode_body::<_, Value>(&reply, &reply.message.config) {
            Ok(val) => match SwitchConfig::parse(val.unwrap_or(Value::Null)) {
                Ok(cfg) => {
                    let mut eng = shared.engine();
                    eng.config = cfg;
                    eng.config_error = None;
                }
                Err(e) => {
                    shared.engine().config_error = Some(e);
                }
            },
            Err(e) => {
                shared.engine().config_error = Some(e.message);
            }
        },
        Err(e) => {
            if !e.message.is_empty() {
                shared.engine().config_error = Some(e.message);
            }
        }
    }
}

fn path_param(request: &Packet<b::HandleRequest, AttachmentData>, key: &str) -> String {
    request
        .message
        .path_params
        .get(key)
        .map(|s| s.trim().to_owned())
        .unwrap_or_default()
}

fn decode_optional_json(
    request: &Packet<b::HandleRequest, AttachmentData>,
) -> Result<Value, CallError> {
    Ok(decode_body::<_, Value>(request, &request.message.body)?.unwrap_or(Value::Null))
}

fn cli_args(request: &Packet<b::HandleRequest, AttachmentData>) -> Result<Value, CallError> {
    let body = decode_optional_json(request)?;
    Ok(body.get("args").cloned().unwrap_or(Value::Null))
}

fn opt_arg(args: &Value, key: &str) -> Option<String> {
    args.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

fn flag_arg(args: &Value, key: &str) -> bool {
    args.get(key).and_then(Value::as_bool).unwrap_or(false)
}

hya_bundle_sdk::export_native_bundle_v3!(SwitchBundle, id = "anyin233/switch", version = "0.1.0");

#[cfg(test)]
mod tests {
    use super::*;
    use hya_bundle_sdk::test_host::TestHost;

    async fn read_persisted(host: &TestHost) -> (PersistedPoolState, u64) {
        let ctx = host.context();
        let reply = ctx
            .host()
            .call(bundle_storage::GET_STATE, Packet::new(state_key()))
            .await
            .unwrap();
        let entry = reply.message.entry.as_ref().expect("state entry present");
        let decoded = decode_body::<_, PersistedPoolState>(&reply, &entry.value)
            .unwrap()
            .unwrap();
        (decoded, entry.version)
    }

    #[tokio::test]
    async fn cas_conflict_replays_independent_counter_increments_and_field_edits() {
        let host = TestHost::new(BUNDLE_ID);
        let ctx = host.context();

        // Seed base version 1 with 10 requests and 100 input tokens on account "1"
        let seed_shared = Shared::default();
        {
            let mut eng = seed_shared.engine();
            for i in 0..10 {
                eng.observe_attempt(
                    &b::ProviderAttemptObservation {
                        root_session: "seed".into(),
                        agent: None,
                        provider: "anthropic".into(),
                        model: "anthropic/claude".into(),
                        account_id: "1".into(),
                        outcome: "ok".into(),
                        http_status: Some(200),
                        retry_after_secs: None,
                        latency_ms: 20,
                        input_tokens: Some(10),
                        output_tokens: Some(5),
                        error_class: None,
                        attempt_id: format!("seed-{i}"),
                    },
                    1_000 + i,
                );
            }
        }
        persist_state(&ctx, &seed_shared).await.unwrap();
        let (base, ver) = read_persisted(&host).await;
        assert_eq!(ver, 1);
        assert_eq!(base.account("anthropic", "1").unwrap().total_requests, 10);
        assert_eq!(base.account("anthropic", "1").unwrap().tokens_in, 100);

        // Two independent instances load version 1 concurrently
        let writer_a = Shared::default();
        let writer_b = Shared::default();
        ensure_loaded(&ctx, &writer_a).await;
        ensure_loaded(&ctx, &writer_b).await;
        assert_eq!(writer_a.engine().state_version, 1);
        assert_eq!(writer_b.engine().state_version, 1);

        // Writer A records +1 request (+50 tokens_in), sets mode=RoundRobin, disables "primary"
        {
            let mut eng = writer_a.engine();
            eng.observe_attempt(
                &b::ProviderAttemptObservation {
                    root_session: "sa".into(),
                    agent: None,
                    provider: "anthropic".into(),
                    model: "anthropic/claude".into(),
                    account_id: "1".into(),
                    outcome: "ok".into(),
                    http_status: Some(200),
                    retry_after_secs: None,
                    latency_ms: 30,
                    input_tokens: Some(50),
                    output_tokens: Some(20),
                    error_class: None,
                    attempt_id: "att-a".into(),
                },
                2_000,
            );
            eng.set_mode("anthropic", PoolMode::RoundRobin);
            eng.set_account_enabled("anthropic", "1", Some("primary"), false);
        }
        persist_state(&ctx, &writer_a).await.unwrap();

        // Writer B (still at version 1!) records +1 request (+30 tokens_in), sets sticky=false,
        // and disables "backup" — triggers a CAS conflict against version 2, then rebases & replays!
        {
            let mut eng = writer_b.engine();
            eng.observe_attempt(
                &b::ProviderAttemptObservation {
                    root_session: "sb".into(),
                    agent: None,
                    provider: "anthropic".into(),
                    model: "anthropic/claude".into(),
                    account_id: "1".into(),
                    outcome: "ok".into(),
                    http_status: Some(200),
                    retry_after_secs: None,
                    latency_ms: 35,
                    input_tokens: Some(30),
                    output_tokens: Some(15),
                    error_class: None,
                    attempt_id: "att-b".into(),
                },
                2_100,
            );
            eng.update_policy("anthropic", None, Some(false), None);
            eng.set_account_enabled("anthropic", "2", Some("backup"), false);
        }
        persist_state(&ctx, &writer_b).await.unwrap();

        let (final_state, final_ver) = read_persisted(&host).await;
        assert_eq!(final_ver, 3);
        let h1 = final_state.account("anthropic", "1").unwrap();
        // Both independent increments preserved (10 + 1 + 1 = 12, 100 + 50 + 30 = 180)
        assert_eq!(h1.total_requests, 12);
        assert_eq!(h1.tokens_in, 180);
        assert_eq!(h1.tokens_out, 85);

        // Both independent override fields and independent account disables preserved
        let ov = final_state.overrides.get("anthropic").unwrap();
        assert_eq!(ov.mode, Some(PoolMode::RoundRobin));
        assert_eq!(ov.sticky_session, Some(false));
        let disabled = ov.disabled.as_ref().unwrap();
        assert!(disabled.contains(&"primary".to_owned()));
        assert!(disabled.contains(&"backup".to_owned()));
        assert!(!writer_b.engine().is_dirty());
        assert_eq!(writer_b.engine().pending_ops_len(), 0);
    }

    #[tokio::test]
    async fn concurrent_mutation_during_flush_keeps_dirty_and_commits_followup() {
        let host = TestHost::new(BUNDLE_ID);
        let ctx = host.context();
        let shared = Shared::default();
        shared.engine().loaded_from_storage = true;

        // Record gen 1 and simulate snapshot at gen 1 being committed while gen 2 arrives in-flight
        shared
            .engine()
            .set_mode("openai", PoolMode::LeastRecentlyUsed);
        let snap_gen = shared.engine().mutation_gen;
        assert_eq!(snap_gen, 1);

        // New mutation arrives before `mark_flushed(1, 1)` runs
        shared
            .engine()
            .update_policy("openai", None, Some(false), None);
        assert_eq!(shared.engine().mutation_gen, 2);

        // Committing gen 1 must NOT clear gen 2 or mark clean
        shared.engine().mark_flushed(snap_gen, 0);
        assert!(shared.engine().is_dirty());
        assert_eq!(shared.engine().pending_ops_len(), 1);
        assert_eq!(shared.engine().flushed_gen, 1);

        // Next persist_state flushes the remaining gen 2 cleanly
        persist_state(&ctx, &shared).await.unwrap();
        assert!(!shared.engine().is_dirty());
        assert_eq!(shared.engine().pending_ops_len(), 0);
        assert_eq!(shared.engine().flushed_gen, 2);

        let (persisted, _) = read_persisted(&host).await;
        let ov = persisted.overrides.get("openai").unwrap();
        assert_eq!(ov.mode, Some(PoolMode::LeastRecentlyUsed));
        assert_eq!(ov.sticky_session, Some(false));
    }

    #[tokio::test]
    async fn exhausted_cas_conflicts_return_explicit_error_to_api_and_cli() {
        let host = TestHost::new(BUNDLE_ID);
        let ctx = host.context();
        let bundle = SwitchBundle::new();
        bundle.shared.engine().loaded_from_storage = true;

        // Script MAX_CAS_CONFLICTS consecutive STATUS_FAILED_PRECONDITION errors on PUT_STATE
        let cas_err = || {
            let mut e = CallError::from(STATUS_FAILED_PRECONDITION);
            e.message = "version mismatch".into();
            e
        };
        for _ in 0..MAX_CAS_CONFLICTS {
            host.script(bundle_storage::PUT_STATE, Err(cas_err()))
                .unwrap();
        }

        // Direct persist_state must return Err(STATUS_FAILED_PRECONDITION)
        bundle
            .shared
            .engine()
            .set_mode("anthropic", PoolMode::Manual);
        let err = persist_state(&ctx, &bundle.shared)
            .await
            .expect_err("exhausted CAS retries must return Err");
        assert_eq!(err.code, STATUS_FAILED_PRECONDITION);
        assert!(err.message.contains("CAS conflict persisted"));
        // Uncommitted ops remain queued rather than silently dropped
        assert!(bundle.shared.engine().is_dirty());

        // CLI mutation (`cli_mode`) must report non-zero exit_code instead of acknowledging success
        for _ in 0..MAX_CAS_CONFLICTS {
            host.script(bundle_storage::PUT_STATE, Err(cas_err()))
                .unwrap();
        }
        let mut req = Packet::new(b::HandleRequest {
            api: "cli_mode".into(),
            ..Default::default()
        });
        req.message.body = Some(
            attach_json(
                &mut req,
                &json!({ "args": { "provider": "anthropic", "mode": "round_robin" } }),
            )
            .unwrap(),
        );
        let (status, payload) = bundle.cli_mode(&ctx, &req).await.unwrap();
        assert_eq!(status, 200);
        assert_eq!(payload["exit_code"], 1);
        assert!(
            payload["stderr"]
                .as_str()
                .unwrap_or("")
                .contains("CAS conflict persisted")
        );

        // REST policy mutation (`api_provider_policy`) must return HTTP 409 Conflict
        for _ in 0..MAX_CAS_CONFLICTS {
            host.script(bundle_storage::PUT_STATE, Err(cas_err()))
                .unwrap();
        }
        let mut rest_req = Packet::new(b::HandleRequest {
            api: "provider_policy".into(),
            ..Default::default()
        });
        rest_req
            .message
            .path_params
            .insert("provider".into(), "anthropic".into());
        rest_req.message.body =
            Some(attach_json(&mut rest_req, &json!({ "sticky_session": false })).unwrap());
        let (http_status, body) = bundle.api_provider_policy(&ctx, &rest_req).await.unwrap();
        assert_eq!(http_status, 409);
        assert!(
            body["error"]
                .as_str()
                .unwrap_or("")
                .contains("CAS conflict persisted")
        );
    }
}
