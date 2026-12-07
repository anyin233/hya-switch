import { describe, expect, mock, test } from "bun:test";
import { readFileSync } from "node:fs";
import { resolve } from "node:path";

// Provide a lightweight in-test `@hya/tui-sdk` module mock so `bun test` runs standalone
// with zero external npm dependencies while preserving exact SDK v2 semantics.
mock.module("@hya/tui-sdk", () => ({
  defineTuiExtension: <T>(ext: T): T => ext,
}));

const extension = (await import("../bundle/tui/main.ts")).default;

interface ApiCall {
  method: string;
  path: string;
  body?: unknown;
}

interface ExtensionContext {
  terminal: { columns: number; rows: number };
  session?: {
    id?: string;
    title?: string;
    agent?: string;
    model?: string;
    mode?: string;
    workdir?: string;
    busy: boolean;
  };
  transcript?: readonly { role: string; text: string }[];
  workspace?: { directory: string };
  git?: { branch?: string; dirty: number; ahead: number; behind: number };
  sessions?: unknown;
  projects?: unknown;
  todos?: unknown;
  status?: unknown;
}

/**
 * Parse `tui.permissions` directly from `bundle/bundle.yaml` so tests enforce the
 * manifest's actual declared permissions instead of an unrestricted mock.
 */
function readManifestPermissions(): string[] {
  const yamlPath = resolve(import.meta.dir, "../bundle/bundle.yaml");
  const lines = readFileSync(yamlPath, "utf8").split(/\r?\n/);
  const perms: string[] = [];
  let inTui = false;
  let inPerms = false;
  for (const line of lines) {
    if (/^tui:\s*$/.test(line)) {
      inTui = true;
      continue;
    }
    if (inTui && /^\S/.test(line)) {
      break;
    }
    if (inTui && /^\s+permissions:\s*$/.test(line)) {
      inPerms = true;
      continue;
    }
    if (inPerms) {
      const m = line.match(/^\s+-\s+([A-Za-z0-9._-]+)\s*$/);
      if (m) {
        perms.push(m[1]!);
      } else if (line.trim().length > 0) {
        break;
      }
    }
  }
  return perms;
}

/**
 * Exact mirror of `packages/hya-tui-sdk/src/wire.ts` `scopeContext` permission rules:
 * strips every context section whose `tui.*.read` permission is not granted.
 */
const CTX_SECTIONS: readonly [keyof ExtensionContext, string][] = [
  ["session", "tui.session.read"],
  ["transcript", "tui.transcript.read"],
  ["workspace", "tui.workspace.read"],
  ["git", "workspace.git.read"],
  ["sessions", "tui.sessions.read"],
  ["projects", "tui.projects.read"],
  ["todos", "tui.todos.read"],
  ["status", "tui.status.read"],
];

function scopeContext(ctx: ExtensionContext, perms: readonly string[]): ExtensionContext {
  const out: Record<string, unknown> = { terminal: ctx.terminal };
  for (const [section, perm] of CTX_SECTIONS) {
    if (ctx[section] !== undefined && perms.includes(perm)) {
      out[section] = ctx[section];
    }
  }
  return out as unknown as ExtensionContext;
}

function createPermissionScopedHarness(
  initialStatus: Record<string, unknown>,
  permissions: readonly string[] = readManifestPermissions(),
) {
  let status = structuredClone(initialStatus);
  const perms = new Set(permissions);
  const calls: ApiCall[] = [];
  const panes = new Map<string, any>();
  const commands = new Map<string, any>();
  const statusItems = new Map<string, any>();

  const requireBundleApi = () => {
    if (!perms.has("tui.bundle_api")) {
      throw new Error("permission tui.bundle_api not declared");
    }
  };

  const api: any = {
    bundleId: "anyin233/switch",
    registerPane: (p: any) => {
      if (perms.has("tui.panel")) {
        panes.set(p.id, {
          ...p,
          render: (input: { context: ExtensionContext; width: number; height: number; now: number }) =>
            p.render({ ...input, context: scopeContext(input.context, permissions) }),
          onKey: perms.has("tui.keys")
            ? (k: any, context: ExtensionContext, meta?: any) =>
                p.onKey(k, scopeContext(context, permissions), meta)
            : undefined,
        });
      }
    },
    registerCommand: (c: any) => {
      if (perms.has("tui.action")) {
        commands.set(c.name, {
          ...c,
          execute: (input: any, context: ExtensionContext) =>
            c.execute(input, scopeContext(context, permissions)),
        });
      }
    },
    registerStatusItem: (s: any) => {
      if (perms.has("tui.status_item")) {
        statusItems.set(s.id, {
          ...s,
          render: (input: { context: ExtensionContext; width: number; height: number; now: number }) =>
            s.render({ ...input, context: scopeContext(input.context, permissions) }),
        });
      }
    },
    registerPanel: () => {},
    registerToolRenderer: () => {},
    registerRenderer: () => {},
    registerFormatter: () => {},
    registerInterceptor: () => {},
    onContext: () => {},
    bundleApi: {
      get: async (path: string) => {
        requireBundleApi();
        calls.push({ method: "GET", path });
        if (path === "/status") return status;
        throw new Error(`unexpected GET ${path}`);
      },
      post: async (path: string, body?: unknown) => {
        requireBundleApi();
        calls.push({ method: "POST", path, body });
        const useMatch = path.match(/^\/providers\/([^/]+)\/use$/);
        if (useMatch) {
          const provName = decodeURIComponent(useMatch[1]!);
          const target = (body as { account: string }).account;
          const prov = (status.providers as any[]).find((p) => p.provider === provName);
          if (!prov) throw new Error(`unknown provider ${provName}`);
          for (const a of prov.accounts) {
            a.active = a.account_id === target || a.label === target;
          }
          const active = prov.accounts.find((a: any) => a.active);
          prov.active_account = active?.display_name;
          return {
            provider: provName,
            account_id: active?.account_id,
            display_name: active?.display_name,
          };
        }
        const resetMatch = path.match(/^\/providers\/([^/]+)\/accounts\/[^/]+\/cooldown\/reset$/);
        if (resetMatch) {
          const provName = decodeURIComponent(resetMatch[1]!);
          const prov = (status.providers as any[]).find((p) => p.provider === provName);
          for (const a of prov.accounts) {
            a.status = "healthy";
            a.cooldown_remaining_secs = 0;
          }
          prov.cooling_count = 0;
          return { provider: provName, reset_count: 1 };
        }
        const probeMatch = path.match(/^\/providers\/([^/]+)\/accounts\/([^/]+)\/probe$/);
        if (probeMatch) {
          const provName = decodeURIComponent(probeMatch[1]!);
          const acctId = decodeURIComponent(probeMatch[2]!);
          const prov = (status.providers as any[]).find((p) => p.provider === provName);
          const acct = prov?.accounts.find((a: any) => a.account_id === acctId);
          return {
            provider: provName,
            account_id: acctId,
            display_name: acct?.display_name ?? acctId,
            ok: true,
            http_status: 200,
            latency_ms: 19,
          };
        }
        const policyMatch = path.match(/^\/providers\/([^/]+)\/policy$/);
        if (policyMatch) {
          const provName = decodeURIComponent(policyMatch[1]!);
          const prov = (status.providers as any[]).find((p) => p.provider === provName);
          const b = body as { disable?: string; enable?: string };
          for (const a of prov.accounts) {
            if (b.disable && (a.account_id === b.disable || a.label === b.disable)) {
              a.disabled = true;
              a.status = "disabled";
            }
            if (b.enable && (a.account_id === b.enable || a.label === b.enable)) {
              a.disabled = false;
              a.status = "healthy";
            }
          }
          return prov;
        }
        throw new Error(`unexpected POST ${path}`);
      },
    },
  };

  extension.activate(
    api,
    scopeContext({ terminal: { columns: 100, rows: 30 } }, permissions) as any,
  );

  return {
    calls,
    panes,
    commands,
    statusItems,
    setStatus: (next: Record<string, unknown>) => {
      status = structuredClone(next);
    },
  };
}

function sampleStatus() {
  return {
    bundle_version: "0.1.0",
    providers: [
      {
        provider: "mock",
        mode: "failover",
        sticky_session: true,
        active_account: "primary",
        cooling_count: 1,
        error_count: 0,
        accounts: [
          {
            account_id: "1",
            label: "primary",
            display_name: "primary",
            auth_kind: "api",
            base_url_host: "127.0.0.1:8080",
            active: true,
            signed_in: true,
            expired: false,
            disabled: false,
            status: "cooldown",
            cooldown_remaining_secs: 45,
            total_requests: 3,
            total_errors: 1,
          },
          {
            account_id: "2",
            label: "backup",
            display_name: "backup",
            auth_kind: "api",
            base_url_host: "127.0.0.1:8080",
            active: false,
            signed_in: true,
            expired: false,
            disabled: false,
            status: "healthy",
            cooldown_remaining_secs: 0,
            total_requests: 5,
            total_errors: 0,
          },
        ],
      },
    ],
  };
}

function multiProviderStatus() {
  return {
    bundle_version: "0.1.0",
    providers: [
      {
        provider: "anthropic",
        mode: "failover",
        sticky_session: true,
        active_account: "claude-main",
        cooling_count: 0,
        error_count: 0,
        accounts: [
          {
            account_id: "1",
            label: "claude-main",
            display_name: "claude-main",
            auth_kind: "api",
            base_url_host: "api.anthropic.com",
            active: true,
            signed_in: true,
            expired: false,
            disabled: false,
            status: "healthy",
            cooldown_remaining_secs: 0,
            total_requests: 4,
            total_errors: 0,
          },
          {
            account_id: "2",
            label: "backup",
            display_name: "backup",
            auth_kind: "api",
            base_url_host: "relay.anthropic.test",
            active: false,
            signed_in: true,
            expired: false,
            disabled: false,
            status: "healthy",
            cooldown_remaining_secs: 0,
            total_requests: 0,
            total_errors: 0,
          },
        ],
      },
      {
        provider: "openai",
        mode: "round_robin",
        sticky_session: true,
        active_account: "gpt-work",
        cooling_count: 1,
        error_count: 0,
        accounts: [
          {
            account_id: "1",
            label: "gpt-work",
            display_name: "gpt-work",
            auth_kind: "api",
            base_url_host: "api.openai.com",
            active: true,
            signed_in: true,
            expired: false,
            disabled: false,
            status: "cooldown",
            cooldown_remaining_secs: 20,
            total_requests: 9,
            total_errors: 1,
          },
          {
            account_id: "2",
            label: "backup",
            display_name: "backup",
            auth_kind: "api",
            base_url_host: "backup.openai.test",
            active: false,
            signed_in: true,
            expired: false,
            disabled: false,
            status: "healthy",
            cooldown_remaining_secs: 0,
            total_requests: 2,
            total_errors: 0,
          },
        ],
      },
    ],
  };
}

const key = (name: string) => ({ name, sequence: name, ctrl: false, shift: false, meta: false });

describe("anyin233/switch TUI extension", () => {
  test("bundle.yaml declares tui.session.read alongside core TUI permissions", () => {
    const perms = readManifestPermissions();
    expect(perms).toContain("tui.status_item");
    expect(perms).toContain("tui.panel");
    expect(perms).toContain("tui.action");
    expect(perms).toContain("tui.keys");
    expect(perms).toContain("tui.bundle_api");
    expect(perms).toContain("tui.session.read");
  });

  test("status item renders active account and cooling count", async () => {
    const h = createPermissionScopedHarness(sampleStatus());
    const item = h.statusItems.get("account");
    expect(item).toBeDefined();
    expect(item.priority).toBeGreaterThanOrEqual(1);
    expect(item.priority).toBeLessThanOrEqual(9);

    const badge = await item.render({
      context: { terminal: { columns: 100, rows: 30 } },
      width: 40,
      height: 1,
      now: 10_000,
    });
    expect(badge).toBe("primary (1 cooling)");
  });

  test("permission-scoped multi-provider status & one-arg /switch resolve active session provider (openai)", async () => {
    const h = createPermissionScopedHarness(multiProviderStatus());
    const item = h.statusItems.get("account");
    const cmd = h.commands.get("switch");
    const pane = h.panes.get("pool");

    const openaiCtx: ExtensionContext = {
      terminal: { columns: 100, rows: 30 },
      session: { id: "sess-oai", model: "openai/gpt-5", busy: false },
    };

    // With tui.session.read granted by bundle.yaml, status badge resolves the 2nd provider (`openai`)
    const badge = await item.render({
      context: openaiCtx,
      width: 40,
      height: 1,
      now: 10_000,
    });
    expect(badge).toBe("gpt-work (1 cooling)");

    // Both anthropic and openai have a `backup` account; one-arg `/switch backup` MUST resolve `openai`
    const res = await cmd.execute(
      { name: "switch", args: "backup", raw: "/switch backup" },
      openaiCtx,
    );
    expect(res.notice).toBe("Switched openai to backup");
    expect(h.calls).toContainEqual({
      method: "POST",
      path: "/providers/openai/use",
      body: { account: "backup" },
    });

    // Opening `/switch` pane with an anthropic session focuses `anthropic`, while status badge follows session model
    const anthropicCtx: ExtensionContext = {
      terminal: { columns: 100, rows: 30 },
      session: { id: "sess-ant", model: "anthropic/claude-opus-4-6", busy: false },
    };
    const badgeAnt = await item.render({
      context: anthropicCtx,
      width: 40,
      height: 1,
      now: 20_000,
    });
    expect(badgeAnt).toBe("claude-main");

    await cmd.execute({ name: "switch", args: "", raw: "/switch" }, openaiCtx);
    const paneTree = await pane.render({
      context: openaiCtx,
      width: 80,
      height: 24,
      now: 20_500,
    });
    expect(paneTree.children[0].text).toContain("Provider: openai");
  });

  test("without tui.session.read, permission scoping strips session and cannot resolve ambiguous provider", async () => {
    const permsWithoutSession = readManifestPermissions().filter((p) => p !== "tui.session.read");
    const h = createPermissionScopedHarness(multiProviderStatus(), permsWithoutSession);
    const item = h.statusItems.get("account");
    const cmd = h.commands.get("switch");

    const openaiCtx: ExtensionContext = {
      terminal: { columns: 100, rows: 30 },
      session: { id: "sess-oai", model: "openai/gpt-5", busy: false },
    };

    // Without tui.session.read, session is stripped so status falls back to first pool (`anthropic`)
    const badge = await item.render({
      context: openaiCtx,
      width: 40,
      height: 1,
      now: 10_000,
    });
    expect(badge).toBe("claude-main");

    // And ambiguous one-arg `/switch backup` cannot resolve `openai` without session context
    const res = await cmd.execute(
      { name: "switch", args: "backup", raw: "/switch backup" },
      openaiCtx,
    );
    expect(res).toBe("Multiple providers configured; usage: /switch <provider> <account>");
  });

  test("/switch without args opens the pool pane; with args switches directly", async () => {
    const h = createPermissionScopedHarness(sampleStatus());
    const cmd = h.commands.get("switch");
    expect(cmd).toBeDefined();

    const openRes = await cmd.execute(
      { name: "switch", args: "", raw: "/switch" },
      { terminal: { columns: 100, rows: 30 } },
    );
    expect(openRes.commands).toEqual([
      { command: "pane.open", pane: "pool", slot: "right", focus: true },
    ]);

    const directRes = await cmd.execute(
      { name: "switch", args: "backup", raw: "/switch backup" },
      { terminal: { columns: 100, rows: 30 } },
    );
    expect(directRes.notice).toBe("Switched mock to backup");
    expect(h.calls.some((c) => c.method === "POST" && c.path === "/providers/mock/use")).toBe(true);

    const explicitRes = await cmd.execute(
      { name: "switch", args: "mock primary", raw: "/switch mock primary" },
      { terminal: { columns: 100, rows: 30 } },
    );
    expect(explicitRes.notice).toBe("Switched mock to primary");
  });

  test("interactive pool pane renders table and handles j/k/Enter/r/p/d/q keys", async () => {
    const h = createPermissionScopedHarness(sampleStatus());
    const pane = h.panes.get("pool");
    expect(pane).toBeDefined();
    expect(pane.defaultSlot).toBe("right");

    const ctx: ExtensionContext = { terminal: { columns: 100, rows: 30 } };
    const tree1 = await pane.render({ context: ctx, width: 80, height: 24, now: 10_000 });
    expect(tree1.kind).toBe("column");
    const table1 = tree1.children.find((c: any) => c.kind === "table");
    expect(table1.columns).toEqual(["", "Account", "Type", "Endpoint", "Active", "Status", "Req/Err"]);
    expect(table1.rows[0][0]).toBe(">");
    expect(table1.rows[0][1]).toBe("primary (1)");
    expect(table1.rows[0][5]).toBe("cooldown (45s)");
    expect(table1.rows[1][0]).toBe(" ");

    // Move down to backup (`2`)
    await pane.onKey(key("down"), ctx);
    const tree2 = await pane.render({ context: ctx, width: 80, height: 24, now: 10_100 });
    const table2 = tree2.children.find((c: any) => c.kind === "table");
    expect(table2.rows[1][0]).toBe(">");

    // Enter activates backup (`2`)
    const useRes = await pane.onKey(key("return"), ctx);
    expect(useRes.notice).toBe("Switched mock to backup");

    // Probe backup (`2`)
    const probeRes = await pane.onKey(key("p"), ctx);
    expect(probeRes.notice).toContain("Probe backup: ok (HTTP 200, 19ms)");

    // Disable then re-enable backup (`2`)
    const disRes = await pane.onKey(key("d"), ctx);
    expect(disRes.notice).toBe("Disabled backup");
    const enRes = await pane.onKey(key("d"), ctx);
    expect(enRes.notice).toBe("Enabled backup");

    // Move back up to primary (`1`) and reset cooldown
    await pane.onKey(key("k"), ctx);
    const resetRes = await pane.onKey(key("r"), ctx);
    expect(resetRes.notice).toBe("Reset cooldown for primary");

    // Close pane with `q`
    const closeRes = await pane.onKey(key("q"), ctx);
    expect(closeRes.commands).toEqual([{ command: "pane.close", pane: "pool" }]);
  });
});
