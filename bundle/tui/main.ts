import { defineTuiExtension } from "@hya/tui-sdk";

interface ProbeRecord {
  readonly ok: boolean;
  readonly http_status?: number;
  readonly latency_ms: number;
  readonly error?: string;
}

interface AccountSnapshot {
  readonly account_id: string;
  readonly label?: string;
  readonly display_name: string;
  readonly auth_kind: string;
  readonly email?: string;
  readonly base_url_host?: string;
  readonly active: boolean;
  readonly signed_in: boolean;
  readonly expired: boolean;
  readonly disabled: boolean;
  readonly status: string;
  readonly cooldown_remaining_secs: number;
  readonly total_requests: number;
  readonly total_errors: number;
  readonly last_probe?: ProbeRecord;
}

interface ProviderSnapshot {
  readonly provider: string;
  readonly mode: string;
  readonly sticky_session: boolean;
  readonly active_account?: string;
  readonly cooling_count: number;
  readonly error_count: number;
  readonly accounts: readonly AccountSnapshot[];
}

interface StatusSnapshot {
  readonly bundle_version: string;
  readonly config_error?: string;
  readonly providers: readonly ProviderSnapshot[];
}

interface ProbeResponse {
  readonly provider: string;
  readonly account_id: string;
  readonly display_name?: string;
  readonly ok: boolean;
  readonly http_status?: number;
  readonly latency_ms: number;
  readonly error?: string;
}

function providerFromModel(model: string | undefined): string | undefined {
  if (!model) return undefined;
  const slash = model.indexOf("/");
  return slash > 0 ? model.slice(0, slash) : undefined;
}

function formatStatusCell(account: AccountSnapshot): string {
  if (account.disabled) return "disabled";
  if (!account.signed_in) return "signed_out";
  if (account.status === "cooldown" && account.cooldown_remaining_secs > 0) {
    return `cooldown (${account.cooldown_remaining_secs}s)`;
  }
  if (account.status === "auth_error" && account.cooldown_remaining_secs > 0) {
    return `auth_error (${account.cooldown_remaining_secs}s)`;
  }
  return account.status || "healthy";
}

function formatAccountBadge(provider: ProviderSnapshot): string {
  const active =
    provider.active_account ??
    provider.accounts.find((a) => a.active)?.display_name ??
    provider.accounts[0]?.display_name;
  if (!active) return `${provider.provider}: none`;

  const alerts: string[] = [];
  if (provider.cooling_count > 0) {
    alerts.push(`${provider.cooling_count} cooling`);
  }
  if (provider.error_count > 0) {
    alerts.push(`${provider.error_count} err`);
  }
  return alerts.length > 0 ? `${active} (${alerts.join(", ")})` : active;
}

function matchesAccount(account: AccountSnapshot, query: string): boolean {
  return (
    account.account_id === query ||
    account.label === query ||
    account.display_name === query
  );
}

export default defineTuiExtension({
  activate(api) {
    let cachedStatus: StatusSnapshot | null = null;
    let lastFetchMs = 0;
    let lastError: string | null = null;
    let selectedProvider: string | null = null;
    let selectedIndex = 0;

    async function refreshStatus(force = false, nowMs = Date.now()): Promise<StatusSnapshot | null> {
      if (!force && cachedStatus && nowMs - lastFetchMs < 2500) {
        return cachedStatus;
      }
      try {
        const res = await api.bundleApi.get("/status");
        if (res && typeof res === "object" && !Array.isArray(res) && "providers" in res) {
          cachedStatus = res as unknown as StatusSnapshot;
          lastFetchMs = nowMs;
          lastError = null;
        }
      } catch (err) {
        lastError = err instanceof Error ? err.message : String(err);
      }
      return cachedStatus;
    }

    function pickProvider(
      snap: StatusSnapshot | null,
      model: string | undefined,
      preferSession = false,
    ): ProviderSnapshot | null {
      if (!snap || snap.providers.length === 0) return null;
      const fromModel = providerFromModel(model);
      if (preferSession && fromModel) {
        const found = snap.providers.find((p) => p.provider === fromModel);
        if (found) return found;
      }
      if (selectedProvider) {
        const found = snap.providers.find((p) => p.provider === selectedProvider);
        if (found) return found;
      }
      if (fromModel) {
        const found = snap.providers.find((p) => p.provider === fromModel);
        if (found) return found;
      }
      return snap.providers[0] ?? null;
    }

    function clampSelection(prov: ProviderSnapshot | null): number {
      if (!prov || prov.accounts.length === 0) {
        selectedIndex = 0;
        return 0;
      }
      if (selectedIndex < 0) selectedIndex = 0;
      if (selectedIndex >= prov.accounts.length) {
        selectedIndex = prov.accounts.length - 1;
      }
      return selectedIndex;
    }

    api.registerStatusItem({
      id: "account",
      label: "Account",
      priority: 6,
      render: async ({ context, now }) => {
        const snap = await refreshStatus(false, now || Date.now());
        const prov = pickProvider(snap, context.session?.model, true);
        if (!prov || prov.accounts.length === 0) return null;
        return formatAccountBadge(prov);
      },
    });

    api.registerCommand({
      name: "switch",
      description: "Switch provider account or open the account pool pane",
      argumentHint: "[account | <provider> <account>]",
      execute: async ({ args }, context) => {
        const tokens = args
          .trim()
          .split(/\s+/)
          .filter((t) => t.length > 0);

        if (tokens.length === 0) {
          const snap = await refreshStatus(true);
          const fromModel = providerFromModel(context.session?.model);
          if (fromModel && snap?.providers.some((p) => p.provider === fromModel)) {
            selectedProvider = fromModel;
            selectedIndex = 0;
          }
          return {
            commands: [
              {
                command: "pane.open",
                pane: "pool",
                slot: "right",
                focus: true,
              },
            ],
            invalidate: true,
          };
        }

        const snap = await refreshStatus(true);
        let provider: string | undefined;
        let account: string;

        if (tokens.length === 1) {
          account = tokens[0]!;
          const fromModel = providerFromModel(context.session?.model);
          if (fromModel && snap?.providers.some((p) => p.provider === fromModel)) {
            provider = fromModel;
          } else if (snap) {
            const matching = snap.providers.filter((p) =>
              p.accounts.some((a) => matchesAccount(a, account)),
            );
            if (matching.length === 1) {
              provider = matching[0]!.provider;
            } else if (snap.providers.length === 1) {
              provider = snap.providers[0]!.provider;
            } else if (selectedProvider) {
              provider = selectedProvider;
            }
          }
          if (!provider) {
            return "Multiple providers configured; usage: /switch <provider> <account>";
          }
        } else {
          provider = tokens[0]!;
          account = tokens[1]!;
        }

        try {
          await api.bundleApi.post(`/providers/${encodeURIComponent(provider)}/use`, {
            account,
          });
          selectedProvider = provider;
          await refreshStatus(true);
          return {
            notice: `Switched ${provider} to ${account}`,
            invalidate: true,
          };
        } catch (err) {
          const msg = err instanceof Error ? err.message : String(err);
          return `Failed to switch ${provider} to ${account}: ${msg}`;
        }
      },
    });

    api.registerPane({
      id: "pool",
      title: "Account Switch",
      defaultSlot: "right",
      defaultSize: { width: "46%", minWidth: 44 },
      pinnable: true,
      closable: true,
      refreshMs: 5000,
      render: async ({ context, now }) => {
        const snap = await refreshStatus(false, now || Date.now());
        if (lastError && !snap) {
          return {
            kind: "text",
            text: `Failed to load account pools: ${lastError}`,
            style: { color: "error" },
          };
        }

        const prov = pickProvider(snap, context.session?.model);
        if (!prov) {
          return {
            kind: "column",
            gap: 1,
            children: [
              {
                kind: "text",
                text: "No provider accounts configured.",
                style: { color: "muted" },
              },
              {
                kind: "text",
                text: "Register accounts with: hya auth login <provider> --new --label <name>",
                style: { color: "muted" },
              },
            ],
          };
        }

        selectedProvider = prov.provider;
        const activeIdx = clampSelection(prov);

        const rows = prov.accounts.map((a, idx) => {
          const marker = idx === activeIdx ? ">" : " ";
          const name =
            a.label && a.label !== a.account_id
              ? `${a.label} (${a.account_id})`
              : a.display_name;
          return [
            marker,
            name,
            a.auth_kind,
            a.base_url_host ?? "default",
            a.active ? "*" : "",
            formatStatusCell(a),
            `${a.total_requests}/${a.total_errors}`,
          ];
        });

        const children = [
          {
            kind: "text" as const,
            text: `Provider: ${prov.provider}  |  Mode: ${prov.mode}  |  Sticky: ${prov.sticky_session ? "on" : "off"}`,
            style: { color: "heading", bold: true },
          },
        ];

        if (snap && snap.providers.length > 1) {
          const tabs = snap.providers
            .map((p) => (p.provider === prov.provider ? `[${p.provider}]` : p.provider))
            .join("  ");
          children.push({
            kind: "text" as const,
            text: `Pools: ${tabs}  ([ / ] to switch)`,
            style: { color: "muted", bold: false },
          });
        }

        if (snap?.config_error) {
          children.push({
            kind: "text" as const,
            text: `Config warning: ${snap.config_error}`,
            style: { color: "warning", bold: false },
          });
        }

        return {
          kind: "column",
          gap: 1,
          children: [
            ...children,
            {
              kind: "table",
              columns: ["", "Account", "Type", "Endpoint", "Active", "Status", "Req/Err"],
              rows,
            },
            {
              kind: "text",
              text: "j/k or ↑/↓: move  Enter: use  r: reset  p: probe  d: enable/disable  q: close",
              style: { color: "muted" },
            },
          ],
        };
      },
      onKey: async (key, context, meta) => {
        const closeCmd = {
          command: "pane.close" as const,
          pane: "pool",
          ...(meta?.instance ? { instance: meta.instance } : {}),
        };

        if (key.name === "q" || key.name === "escape") {
          return { commands: [closeCmd] };
        }

        const snap = await refreshStatus(false);
        const prov = pickProvider(snap, context.session?.model);
        if (!prov) {
          return { invalidate: false };
        }

        if (
          (key.name === "[" || key.sequence === "[" || key.name === "left") &&
          snap &&
          snap.providers.length > 1
        ) {
          const idx = snap.providers.findIndex((p) => p.provider === prov.provider);
          const next = (idx - 1 + snap.providers.length) % snap.providers.length;
          selectedProvider = snap.providers[next]!.provider;
          selectedIndex = 0;
          return { invalidate: true };
        }

        if (
          (key.name === "]" || key.sequence === "]" || key.name === "right") &&
          snap &&
          snap.providers.length > 1
        ) {
          const idx = snap.providers.findIndex((p) => p.provider === prov.provider);
          const next = (idx + 1) % snap.providers.length;
          selectedProvider = snap.providers[next]!.provider;
          selectedIndex = 0;
          return { invalidate: true };
        }

        if (prov.accounts.length === 0) {
          return { invalidate: false };
        }

        if (key.name === "down" || key.name === "j") {
          selectedIndex = (clampSelection(prov) + 1) % prov.accounts.length;
          return { invalidate: true };
        }

        if (key.name === "up" || key.name === "k") {
          selectedIndex =
            (clampSelection(prov) - 1 + prov.accounts.length) % prov.accounts.length;
          return { invalidate: true };
        }

        const acct = prov.accounts[clampSelection(prov)];
        if (!acct) return { invalidate: false };

        const encProv = encodeURIComponent(prov.provider);
        const encAcct = encodeURIComponent(acct.account_id);

        if (key.name === "return" || key.name === "enter") {
          try {
            await api.bundleApi.post(`/providers/${encProv}/use`, {
              account: acct.account_id,
            });
            await refreshStatus(true);
            return {
              notice: `Switched ${prov.provider} to ${acct.display_name}`,
              invalidate: true,
            };
          } catch (err) {
            return {
              notice: `Switch failed: ${err instanceof Error ? err.message : String(err)}`,
              invalidate: true,
            };
          }
        }

        if (key.name === "r") {
          try {
            await api.bundleApi.post(`/providers/${encProv}/accounts/${encAcct}/cooldown/reset`);
            await refreshStatus(true);
            return {
              notice: `Reset cooldown for ${acct.display_name}`,
              invalidate: true,
            };
          } catch (err) {
            return {
              notice: `Cooldown reset failed: ${err instanceof Error ? err.message : String(err)}`,
              invalidate: true,
            };
          }
        }

        if (key.name === "p") {
          try {
            const res = (await api.bundleApi.post(
              `/providers/${encProv}/accounts/${encAcct}/probe`,
            )) as unknown as ProbeResponse;
            await refreshStatus(true);
            const code = res?.http_status !== undefined ? `HTTP ${res.http_status}` : "no status";
            const summary = res?.ok
              ? `Probe ${acct.display_name}: ok (${code}, ${res.latency_ms}ms)`
              : `Probe ${acct.display_name}: failed (${code}${res?.error ? ` - ${res.error}` : ""})`;
            return { notice: summary, invalidate: true };
          } catch (err) {
            return {
              notice: `Probe failed: ${err instanceof Error ? err.message : String(err)}`,
              invalidate: true,
            };
          }
        }

        if (key.name === "d") {
          const wasDisabled = acct.disabled;
          const body = wasDisabled
            ? { enable: acct.account_id }
            : { disable: acct.account_id };
          try {
            await api.bundleApi.post(`/providers/${encProv}/policy`, body);
            await refreshStatus(true);
            return {
              notice: `${wasDisabled ? "Enabled" : "Disabled"} ${acct.display_name}`,
              invalidate: true,
            };
          } catch (err) {
            return {
              notice: `Toggle failed: ${err instanceof Error ? err.message : String(err)}`,
              invalidate: true,
            };
          }
        }

        return { invalidate: false };
      },
    });
  },
});
