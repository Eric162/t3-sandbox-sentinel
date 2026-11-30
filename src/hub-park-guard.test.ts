import { describe, expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { wasStoppedMidRun } from "./hub-placeholder.ts";
import { isChildThreadRow, parkBlocker, vmCloseBlocker } from "./hub-park-guard.ts";

const at = "2026-11-26T00:53:34.448Z";
const row = (id: string, extra: Record<string, unknown> = {}) => ({
  id,
  lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: id },
  status: "idle",
  activeRunId: null,
  activityRunStatus: null,
  settledAt: at,
  archivedAt: null,
  deletedAt: null,
  ...extra,
});
const child = (id: string, extra: Record<string, unknown> = {}) =>
  row(id, { lineage: { parentThreadId: "p", relationshipToParent: "subagent", rootThreadId: "p" }, ...extra });

describe("parkBlocker (when a VM may be parked)", () => {
  test("every open top-level chat settled and nothing live: parks", () => {
    expect(parkBlocker([row("p"), child("c", { settledAt: null }), row("gone", { settledAt: null, archivedAt: at })])).toBeNull();
  });

  test("a running parent blocks, whatever its children are", () => {
    expect(parkBlocker([row("p", { status: "running", activeRunId: "run-22", settledAt: null }), child("c")])).toEqual({
      threadId: "p",
      reason: "running",
    });
    // An active run alone is enough, even with a settled-looking status
    expect(parkBlocker([row("p", { activeRunId: "run-22" })])?.reason).toBe("running");
    expect(parkBlocker([row("p", { activityRunStatus: "starting" })])?.reason).toBe("running");
  });

  test("a running delegated child blocks too", () => {
    expect(parkBlocker([row("p"), child("c", { status: "running" })])).toEqual({ threadId: "c", reason: "running" });
  });

  test("pending background work blocks, except a pull-request watch nobody waits on", () => {
    expect(parkBlocker([row("p", { pendingBackgroundTasks: [{ taskId: "bash:1" }] })])?.reason).toBe("running");
    expect(parkBlocker([row("p", { pendingBackgroundTasks: [{ taskId: "pull-request-watch:42" }] })])).toBeNull();
    expect(parkBlocker([row("p", { pendingBackgroundTasks: [{ taskId: "pull-request-watch:42", awaited: true }] })])?.reason).toBe("running");
  });

  test("background tasks left on a cancelled chat with no live run are orphans: they do not block (2026-11-30)", () => {
    // Seen in prod: a cancelled, settled chat still listing tasks no process was behind kept its VM up for days
    const orphanTop = row("p", { status: "cancelled", pendingBackgroundTasks: [{ taskId: "exec:0#32f2", kind: "command" }] });
    const orphanChild = child("c", { status: "cancelled", pendingBackgroundTasks: [{ taskId: "call_9f76#1", kind: "subagent", awaited: true }] });
    expect(parkBlocker([orphanTop])).toBeNull();
    expect(parkBlocker([row("p"), orphanChild])).toBeNull();
    expect(vmCloseBlocker([row("p", { archivedAt: at }), orphanChild], { settledIsClosed: false })).toBeNull();
  });

  test("background tasks still block on a chat that is only settled, failed, or cancelled with a live run", () => {
    const tasks = { pendingBackgroundTasks: [{ taskId: "bash:1", kind: "command" }] };
    // Settled alone: the guard that stops an MCP settle from parking a VM mid-run stays
    expect(parkBlocker([row("p", { status: "completed", ...tasks })])?.reason).toBe("running");
    // A failed parent can wait on running subagents
    expect(parkBlocker([row("p", { status: "failed", pendingBackgroundTasks: [{ taskId: "sub:1", kind: "subagent" }] })])?.reason).toBe("running");
    expect(parkBlocker([row("p", { status: "cancelled", activityRunStatus: "running", ...tasks })])?.reason).toBe("running");
    expect(parkBlocker([row("p", { status: "cancelled", activeRunId: "run-3", ...tasks })])?.reason).toBe("running");
  });

  test("a chat waiting on the person does not count as running (as the watchdog)", () => {
    const waiting = row("p", { status: "waiting", activeRunId: "run-1", pendingRuntimeRequest: { kind: "user_input", blocking: true } });
    expect(parkBlocker([waiting])).toBeNull();
    // A delegated child's question is answered by its parent agent: it is still working
    const childAsks = child("c", { status: "waiting", activeRunId: "run-2", pendingRuntimeRequest: { kind: "user_input", blocking: true } });
    expect(parkBlocker([row("p"), childAsks])?.reason).toBe("running");
  });

  test("an open top-level chat not settled blocks; an unsettle override wins over settledAt", () => {
    expect(parkBlocker([row("p"), row("q", { settledAt: null })])).toEqual({ threadId: "q", reason: "not settled" });
    expect(parkBlocker([row("p", { settledOverride: "unsettled" })])).toEqual({ threadId: "p", reason: "not settled" });
    expect(parkBlocker([row("p", { settledAt: null, settledOverride: "settled" })])).toBeNull();
  });

  test("vmCloseBlocker: with deleteWhen archived a settled chat is still open; children never count as open", () => {
    expect(vmCloseBlocker([row("p")], { settledIsClosed: false })).toEqual({ threadId: "p", reason: "open" });
    expect(vmCloseBlocker([row("p", { archivedAt: at }), child("c", { settledAt: null })], { settledIsClosed: false })).toBeNull();
    expect(vmCloseBlocker([row("p", { archivedAt: at }), child("c", { status: "running" })], { settledIsClosed: false })).toEqual({
      threadId: "c",
      reason: "running",
    });
    expect(vmCloseBlocker([row("p")], { settledIsClosed: true })).toBeNull();
  });

  test("isChildThreadRow: subagent lineage or delegated", () => {
    expect(isChildThreadRow(child("c"))).toBe(true);
    expect(isChildThreadRow(row("d", { delegatedFrom: { threadId: "p" } }))).toBe(true);
    expect(isChildThreadRow(row("p"))).toBe(false);
  });
});

describe("wasStoppedMidRun (a chat shown interrupted while its VM sleeps, and continued after an upsize)", () => {
  test("orphaned tasks on a cancelled chat are not work the stop interrupted", () => {
    expect(wasStoppedMidRun(row("p", { pendingBackgroundTasks: [{ taskId: "bash:1" }] }))).toBe(true);
    expect(wasStoppedMidRun(row("p", { status: "cancelled", pendingBackgroundTasks: [{ taskId: "exec:0#32f2" }] }))).toBe(false);
    expect(wasStoppedMidRun(row("p", { status: "failed", pendingBackgroundTasks: [{ taskId: "bash:1" }] }))).toBe(true);
  });
});

/**
 * `scripts/watchdog.mjs` runs inside the VM and cannot import the Hub's predicates; its `inspectShell`
 * is run here on the same rows, so the copy and `vmCloseBlocker` agree.
 */
describe("watchdog inspectShell mirrors vmCloseBlocker", () => {
  const script = readFileSync(join(import.meta.dir, "..", "scripts", "watchdog.mjs"), "utf8");
  /** The source of a top-level `function` or `const` declaration in the script. */
  const declaration = (name: string): string => {
    const fn = script.search(new RegExp(`^(async )?function ${name}\\(`, "m"));
    if (fn >= 0) {
      let depth = 0;
      for (let i = script.indexOf("{", fn); i < script.length; i++) {
        if (script[i] === "{") depth++;
        else if (script[i] === "}" && --depth === 0) return script.slice(fn, i + 1);
      }
    }
    const line = script.match(new RegExp(`^const ${name} = .*;$`, "m"));
    if (!line) throw new Error(`watchdog.mjs declares no ${name}`);
    return line[0];
  };
  const inspect = async (threads: Array<Record<string, unknown>>, deleteWhen = "archived-or-settled") => {
    const names = ["LIVE_STATUSES", "SELF_SETTLED", "waitsOnPerson", "isThreadSettled", "pendingBackgroundWork", "inspectShell"];
    const source = `${names.map(declaration).join("\n")}\nreturn inspectShell;`;
    const fetch = async () => Response.json({ threads });
    const inspectShell = new Function("fetch", "config", "T3_ORIGIN", source)(fetch, { deleteWhen, t3Token: "t" }, "http://t3") as () => Promise<{
      liveAgentCount: number;
      activeTopLevelCount: number;
    }>;
    return inspectShell();
  };

  test("orphaned tasks on cancelled chats are not live agents; the VM reports all-archived", async () => {
    const shell = await inspect([
      row("p", { status: "cancelled", pendingBackgroundTasks: [{ taskId: "exec:0#32f2", kind: "command" }] }),
      child("c", { status: "cancelled", pendingBackgroundTasks: [{ taskId: "call_9f76#1", kind: "subagent" }] }),
    ]);
    expect(shell).toMatchObject({ liveAgentCount: 0, activeTopLevelCount: 0 });
  });

  test("background work elsewhere still counts, as in vmCloseBlocker", async () => {
    const cases: Array<Record<string, unknown>> = [
      row("p", { status: "completed", pendingBackgroundTasks: [{ taskId: "bash:1" }] }),
      row("p", { status: "failed", pendingBackgroundTasks: [{ taskId: "sub:1", kind: "subagent" }] }),
      row("p", { status: "cancelled", activityRunStatus: "running", pendingBackgroundTasks: [{ taskId: "bash:1" }] }),
      row("p", { pendingBackgroundTasks: [{ taskId: "pull-request-watch:42", awaited: true }] }),
    ];
    for (const c of cases) {
      expect((await inspect([c])).liveAgentCount).toBe(1);
      expect(parkBlocker([c])?.reason).toBe("running");
    }
    expect((await inspect([row("p", { pendingBackgroundTasks: [{ taskId: "pull-request-watch:42" }] })])).liveAgentCount).toBe(0);
  });
});
