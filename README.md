# hya-switch (`anyin233/switch`)

Multi-account provider pool, automatic same-model `429`/`401`/`5xx` failover, cooldown & circuit-breaker tracking, CLI (`hya switch ...`), HTTP `BundleApi`, and interactive `@hya/tui-sdk` v2 TUI panel for [hya](https://github.com/chrono-foundry/hya).

## Architecture & Security Model

`anyin233/switch` is a **local-tier Native ABI v3 community bundle** (`trust_tier: local`, `tool_plane: internal_public`).

- **Zero plaintext secrets ever cross ABI v3**: Credentials (API keys, OAuth tokens) and their bound `base_url` / `headers` remain strictly inside the host's `0o600` `auth.json` and `models.toml`.
- The host exposes only **redacted account metadata** (`account_id`, `label`, `auth_kind`, `email`, `base_url_host`, `active`, `signed_in`, `expired`) through `host.ProviderAccounts` (`interface_id: 14`) and `provider.select_account` (`INTERCEPT`).
- This bundle returns only an opaque `account_id` selection. The host validates that the selected account belongs to the requested provider and binds its credential and endpoint inside the host transport plane—preventing SSRF and credential exfiltration.
- Health, cooldowns, request/error/token telemetry, and policy overrides are persisted via `host.BundleStorage` CAS KV (`global / pool_state_v1`) with zero secret fields.

## Installation

Once a tagged release (`v0.1.0+`) is published (which generates the digest-backed `registry/v2/bundles/anyin233/switch.json` manifest alongside `registry/v2/index.json`), add the `anyin233` Registry v2 index and install `anyin233/switch`:

```sh
hya bundle registry add anyin233 https://raw.githubusercontent.com/anyin233/hya-switch/main/registry
hya bundle install --registry anyin233 anyin233/switch -y
```

Or build and install a locally packed `.hyabundle` archive directly:

```sh
./scripts/package.sh
hya bundle install ./dist/anyin233-switch-0.1.0-x86_64-unknown-linux-gnu.hyabundle -y
```

## Registering Multiple Accounts (Host-Side)

Register named API keys, custom relay endpoints, or OAuth accounts directly with the host CLI:

```sh
# Multiple named API keys under the same provider
hya auth login anthropic --new --label primary
hya auth login anthropic --new --label team-key
hya auth login anthropic --new --label relay-jp --base-url https://relay-jp.example.com/v1

# Multiple named OAuth accounts
hya auth login anthropic --oauth claude-pro --label personal-pro
```

Or declare accounts in `models.toml` using `{env:...}` / `{file:...}` secret interpolation:

```toml
[providers.anthropic]
kind = "anthropic"
base_url = "https://api.anthropic.com/v1"

[providers.anthropic.accounts.ci-backup]
api_key = "{env:ANTHROPIC_BACKUP_KEY}"

[providers.anthropic.accounts.relay-us]
base_url = "https://us-relay.example.com/v1"
api_key = "{file:/run/secrets/relay_us_key}"
headers = { "x-region" = "us" }
```

## Live Configuration (`switch.toml`)

Create `~/.config/hya/bundles/anyin233/switch.toml` (see [`bundle/config.example.toml`](bundle/config.example.toml)). Edits are read live through `CatalogReader.BundleConfig` without restarting `hya`:

```toml
[defaults]
mode = "failover"              # "manual" | "failover" | "round_robin" | "least_recently_used"
rate_limit_base_secs = 60      # 429 base backoff when Retry-After is absent
rate_limit_max_secs = 900      # 429 exponential backoff cap
respect_retry_after = true     # Honor upstream Retry-After header
auth_error_cooldown_secs = 3600
server_error_threshold = 3
server_error_cooldown_secs = 30
sticky_session = true          # Prompt-cache session affinity
max_account_attempts = 4       # Tier-1 failover cap before Tier-2 model fallback

[providers.anthropic]
mode = "failover"
sticky_session = true
order = ["personal-pro", "team-key", "relay-jp", "ci-backup"]
disabled = []

[providers.openai]
mode = "round_robin"
sticky_session = true
```

## CLI Usage

```sh
# View all pools, modes, active slots, cooldowns, and request/error/token counts
hya switch status [provider] [--json]

# Switch the active account (by label or numeric ID)
hya switch use <provider> <account>

# Change scheduling mode dynamically
hya switch mode <provider> <manual|failover|round-robin|lru>

# Temporarily disable or re-enable an account in the pool (keeps credentials intact)
hya switch disable <provider> <account>
hya switch enable <provider> <account>

# Clear cooldown or auth_error circuit-breaker state
hya switch cooldown reset <provider> [account]

# Run a host-side health probe (zero secrets exposed)
hya switch probe <provider> [account]
```

## HTTP `BundleApi`

Mounted at `/v2/bundles/anyin233%2Fswitch/api/...` (`scope: global`, JSON):

| Method & Path | Description |
| --- | --- |
| `GET /status` | Global pool summary across all providers (`?provider=<id>` optional) |
| `GET /providers/{provider}/accounts` | Full account pool & telemetry for one provider |
| `POST /providers/{provider}/use` | `{ "account": "team-key", "session"?: "..." }` |
| `POST /providers/{provider}/policy` | `{ "mode"?: "...", "sticky_session"?: true, "disabled"?: [...], "enable"?: "...", "disable"?: "..." }` |
| `POST /providers/{provider}/accounts/{account}/cooldown/reset` | Clear cooldown/circuit breaker (`account = "*"` resets all) |
| `POST /providers/{provider}/accounts/{account}/probe` | Trigger host-side health probe (`account = "*"` probes all) |

## Interactive TUI (`@hya/tui-sdk` v2)

Runs inside Hya's QuickJS WASM sandbox with minimal permissions (`tui.status_item`, `tui.panel`, `tui.action`, `tui.keys`, `tui.bundle_api`, `tui.session.read`):

- **Status Bar Badge**: Shows the active account label and cooling/error alert counts (e.g. `primary (1 cooling)`).
- **Slash Command**:
  - `/switch` — Opens the interactive **Account Switch** pane on the right slot.
  - `/switch <account>` — Immediately switches the active/matching provider to `<account>`.
  - `/switch <provider> <account>` — Switches `<provider>` to `<account>`.
- **Interactive Pane Controls**:
  - `j`/`k` or `↑`/`↓` — Select account
  - `[`/`]` or `←`/`→` — Switch between provider pools
  - `Enter` — Activate selected account
  - `r` — Reset cooldown / circuit breaker
  - `p` — Probe selected account
  - `d` — Toggle enable/disable
  - `q` / `Esc` — Close pane

## Development & Packaging

```sh
# 1. Fetch ABI v3 SDK (or unpack a local SDK tarball into .sdk/)
./scripts/fetch-sdk.sh

# 2. Run Rust & TUI tests
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
bun test

# 3. Build, strictly verify, and pack dist/anyin233-switch-*.hyabundle
./scripts/package.sh
```

## License

MIT — Copyright (c) 2026 anyin233. See [LICENSE](LICENSE).
