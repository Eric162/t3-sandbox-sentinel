/**
 * Archive and settle of a chat whose VM is asleep (idle or parked), recorded by the Hub without
 * waking the VM: the Hub applies the command to its own sidebar row (as T3's orchestrator patches
 * the thread, `Orchestrator.ts` `thread.archive` / `thread.settle`) and queues it on the sandbox
 * record (`HubSandboxRecord.queuedCommands`), which delivers it to T3 inside the VM, in order, on
 * the VM's next wake.
 *
 * Only commands that are pure metadata and that T3 would accept on an idle chat qualify: anything
 * T3 could refuse because of live work (a run, a pending request, background tasks) still wakes
 * the VM so T3 decides. Unarchive and unsettle are not recorded: an unsettled chat leaves a parked
 * VM's settled state, and either one is usually followed by a message, which needs the VM anyway.
 */
import { isChildThreadRow, isLiveThreadRow } from "./hub-park-guard.ts";

/** The commands the Hub records for a sleeping chat instead of waking its VM. */
export const ASLEEP_RECORDED_COMMANDS = new Set(["thread.archive", "thread.settle"]);

/** A command recorded for a sleeping VM, delivered to it on its next wake (oldest first). */
export interface HubQueuedCommand {
  threadId: string;
  /** The client's `orchestration.dispatchCommand` payload (Hub project ids). */
  payload: Record<string, unknown>;
  queuedAt: string;
}

/**
 * Why the Hub must not record this command for a sleeping chat (it wakes the VM as before), or null
 * when it may. `row` is the chat's sidebar row as the Hub keeps it.
 */
export function asleepRecordRefusal(row: Record<string, unknown> | undefined, payload: Record<string, unknown>): string | null {
  if (!row) return "the Hub has no row for the chat";
  if (isChildThreadRow(row)) return "it is a delegated chat";
  if (row.archivedAt != null || row.deletedAt != null) return "the chat is not open";
  if (isLiveThreadRow(row)) return "the chat has a live run";
  if (row.pendingRuntimeRequest != null) return "the chat waits on a request";
  if (Array.isArray(row.pendingBackgroundTasks) && row.pendingBackgroundTasks.length > 0) return "the chat has background work";
  if (payload.type === "thread.settle" && typeof payload.expectedLatestRunId === "string" && payload.expectedLatestRunId !== row.latestRunId) {
    return "the chat's latest run differs from the one the settle expects";
  }
  return null;
}

/** Sets only the fields the row already has (an older T3's row keeps its shape). */
function setPresent(row: Record<string, unknown>, fields: Record<string, unknown>): Record<string, unknown> {
  const out = { ...row };
  for (const [key, value] of Object.entries(fields)) if (key in row) out[key] = value;
  return out;
}

/**
 * The row after T3 applies `payload` to it, and the list it belongs to afterwards. Mirrors T3's
 * patch of the thread for `thread.archive` and `thread.settle`; other commands leave it unchanged.
 */
export function applyThreadCommandToRow(
  row: Record<string, unknown>,
  payload: Record<string, unknown>,
  now: string,
): { row: Record<string, unknown>; location: "active" | "archive" } {
  if (payload.type === "thread.archive") {
    return {
      row: { ...setPresent(row, { titleRegeneration: null, guestShare: null }), archivedAt: now, updatedAt: now },
      location: "archive",
    };
  }
  if (payload.type === "thread.settle") {
    const wasPinned = row.pinnedAt != null;
    const alreadySettled = row.settledOverride === "settled" && row.settledAt != null && !wasPinned;
    const settledAt = alreadySettled ? row.settledAt : typeof payload.settledAt === "string" ? payload.settledAt : now;
    const snoozed = row.snoozedUntil != null || row.snoozedAt != null;
    return {
      row: {
        ...setPresent(row, {
          unsettledAt: null,
          pinnedAt: null,
          pinOrderKey: null,
          activeOrderKey: null,
          snoozedUntil: null,
          snoozedAt: null,
        }),
        settledOverride: "settled",
        settledAt,
        updatedAt: alreadySettled && !snoozed ? row.updatedAt : now,
      },
      location: "active",
    };
  }
  return { row, location: row.archivedAt != null ? "archive" : "active" };
}

/**
 * A row the VM reports while commands for its chat are still queued (the VM has not applied them
 * yet): the Hub's recorded state wins. Null when a queued command archived the chat (it stays off
 * the active list).
 */
export function overlayQueuedCommands(
  row: Record<string, unknown>,
  queued: HubQueuedCommand[],
): Record<string, unknown> | null {
  let out = row;
  for (const entry of queued) {
    if (!ASLEEP_RECORDED_COMMANDS.has(String(entry.payload.type))) continue;
    const applied = applyThreadCommandToRow(out, entry.payload, entry.queuedAt);
    if (applied.location === "archive") return null;
    out = applied.row;
  }
  return out;
}
