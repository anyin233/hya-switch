import { describe, expect, mock, test } from "bun:test";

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

function createHarness(initialStatus: Record<string, unknown>) {
  let status = structuredClone(initialStatus);
  const calls: ApiCall[] = [];
  const panes = new Map<string, any>();
  const commands = new Map<string, any>();
  const statusItems = new Map<string, any>();

  const api: any = {
    bundleId: "anyin233/switch",
    registerPane: (p: any) => panes.set(p.id, p),
    registerCommand: (c: any) => commands.set(c.name, c),
    registerStatusItem: (s: any) => statusItems.set(s.id, s),
    registerPanel: () => {},
    registerToolRenderer: () => {},
    registerRenderer: () => {},
    registerFormatter: () => {},
    registerInterceptor: () => {},
    onContext: () => {},
    bundleApi: {
      get: async (path: string) => {
        calls.push({ method: "GET", path });
        if (path === "/status") return status;
        throw new Error(`unexpected GET ${path}`);
      },
      post: async (path: string, body?: unknown) => {
        calls.push({ method: "POST", path, body });
        if (path === "/providers/mock/use") {
          const target = (body as { account: string }).account;
          const prov = (status.providers as any[]).find((p) => p.provider === "mock");
          for (const a of prov.accounts) {
            a.active = a.account_id === target || a.label === target;
          }
          const active = prov.accounts.find((a: any) => a.active);
          prov.active_account = active?.display_name;
          return { provider: "mock", account_id: active?.account_id, display_name: active?.display_name };
        }
        if (path.endsWith("/cooldown/reset")) {
          const prov = (status.providers as any[]).find((p) => p.provider === "mock");
          for (const a of prov.accounts) {
            a.status = "healthy";
            a.cooldown_remaining_secs = 0;
          }
          prov.cooling_count = 0;
          return { provider: "mock", reset_count: 1 };
        }
        if (path.endsWith("/probe")) {
          return { provider: "mock", account_id: "2", display_name: "backup", ok: true, http_status: 200, latency_ms: 19 };
        }
        if (path === "/providers/mock/policy") {
          const prov = (status.providers as any[]).find((p) => p.provider === "mock");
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

  extension.activate(api, { terminal: { columns: 100, rows: 30 } } as any);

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

const key = (name: string) => ({ name, sequence: name, ctrl: false, shift: false, meta: false });

describe("anyin233/switch TUI extension", () => {
  test("status item renders active account and cooling count", async () => {
    const h = createHarness(sampleStatus());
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

  test("/switch without args opens the pool pane; with args switches directly", async () => {
    const h = createHarness(sampleStatus());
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
    const h = createHarness(sampleStatus());
    const pane = h.panes.get("pool");
    expect(pane).toBeDefined();
    expect(pane.defaultSlot).toBe("right");

    const ctx = { terminal: { columns: 100, rows: 30 } };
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
