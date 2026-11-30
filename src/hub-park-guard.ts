/**
 * Whether a VM may be parked (stopped because its chats are settled), from its thread rows
 * (`OrchestrationV2ThreadShell`, as its shell snapshot lists them, delegated children included).
 *
 * The predicates are the VM watchdog's `inspectShell` (`scripts/watchdog.mjs`, which runs on the VM
 * and cannot import this file): a VM parks only when it would report `all-archived` itself.
 */

const LIVE_STATUSES = new Set(["queued", "preparing", "starting", "running", "waiting"]);
/** Runtime requests T3 answers itself: they never wait on the person. */
const SELF_SETTLED = new Set(["auth_refresh", "dynamic_tool_call"]);

export type ParkBlocker = { threadId: string; reason: "running" | "not settled" | "open" };

/** A delegated or subagent chat: it lives inside its parent's chat, never on its own in the sidebar. */
export function isChildThreadRow(row: Record<string, unknown>): boolean {
  const lineage = row.lineage as { relationshipToParent?: unknown } | undefined;
  return lineage?.relationshipToParent === "subagent" || row.delegatedFrom != null;
}

/** Settled as T3 shows it: an explicit override wins over `settledAt`. */
export function isSettledThreadRow(row: Record<string, unknown>): boolean {
  if (row.settled === true) return true;
  if (row.settledOverride === "settled") return true;
  if (row.settledOverride === "unsettled") return false;
  return row.settledAt != null;
}

/** A run or turn is under way on it (the row's status, its active run, or the run's activity). */
export function isLiveThreadRow(row: Record<string, unknown>): boolean {
  return row.activeRunId != null || row.activityRunStatus != null || LIVE_STATUSES.has(String(row.status));
}

/** Blocked on a question only the person can answer (a VM like that idle-sleeps, as the watchdog does). */
export function waitsOnPerson(row: Record<string, unknown>): boolean {
  const req = row.pendingRuntimeRequest as { blocking?: unknown; kind?: unknown; userOnly?: unknown } | null | undefined;
  if (!req || req.blocking === false) return false;
  if (SELF_SETTLED.has(String(req.kind))) return false;
  if (req.userOnly) return false;
  const delegated = (row.lineage as { relationshipToParent?: unknown } | undefined)?.relationshipToParent === "subagent" || row.delegatedFrom != null;
  return !(delegated && req.kind === "user_input");
}

/**
 * The background tasks T3 lists on the chat that are work. Tasks left on a chat the person cancelled
 * (`status: "cancelled"`) with no live run (no `activeRunId`, no `activityRunStatus`) are orphans: T3
 * kept them on the row, but no process is behind them (seen 2026-11-30: two VMs kept up for days by
 * such rows). Neither "settled" (a settle may come mid-run) nor "failed" (a failed parent may still
 * wait on running subagents) is enough. Mirrored by `pendingBackgroundWork` in `scripts/watchdog.mjs`.
 */
export function pendingBackgroundTasks(row: Record<string, unknown>): Array<Record<string, unknown>> {
  if (!Array.isArray(row.pendingBackgroundTasks)) return [];
  if (row.status === "cancelled" && row.activeRunId == null && row.activityRunStatus == null) return [];
  return row.pendingBackgroundTasks as Array<Record<string, unknown>>;
}

function hasPendingBackgroundWork(row: Record<string, unknown>): boolean {
  return pendingBackgroundTasks(row).some((task) => !(String(task.taskId ?? "").startsWith("pull-request-watch:") && task.awaited !== true));
}

/**
 * Why the VM holding these rows must not be closed (stopped or deleted because its chats are done),
 * or null when it may: a chat (any, delegated children included) has a live run or pending background
 * work and is not just waiting on the person, or an open top-level chat (not a subagent, archived or
 * deleted) remains. With `settledIsClosed`, a settled chat counts as done (`deleteWhen:
 * archived-or-settled`, and every park), as the watchdog counts it.
 */
export function vmCloseBlocker(rows: Array<Record<string, unknown>>, opts: { settledIsClosed: boolean }): ParkBlocker | null {
  for (const row of rows) {
    if (hasPendingBackgroundWork(row) || (isLiveThreadRow(row) && !waitsOnPerson(row))) {
      return { threadId: String(row.id ?? ""), reason: "running" };
    }
  }
  for (const row of rows) {
    if ((row.lineage as { relationshipToParent?: unknown } | undefined)?.relationshipToParent === "subagent") continue;
    if (row.archivedAt != null || row.deletedAt != null) continue;
    if (opts.settledIsClosed && isSettledThreadRow(row)) continue;
    return { threadId: String(row.id ?? ""), reason: opts.settledIsClosed ? "not settled" : "open" };
  }
  return null;
}

/** Why the VM holding these rows must not be parked (see `vmCloseBlocker`), or null when it may. */
export function parkBlocker(rows: Array<Record<string, unknown>>): ParkBlocker | null {
  return vmCloseBlocker(rows, { settledIsClosed: true });
}
