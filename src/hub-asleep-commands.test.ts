import { describe, expect, test } from "bun:test";
import { applyThreadCommandToRow, asleepRecordRefusal, overlayQueuedCommands, type HubQueuedCommand } from "./hub-asleep-commands.ts";

const NOW = "2026-11-29T04:03:20.000Z";
const idleRow = (extra: Record<string, unknown> = {}): Record<string, unknown> => ({
  id: "thread-a",
  status: "idle",
  activeRunId: null,
  latestRunId: "run-1",
  pendingRuntimeRequest: null,
  pendingBackgroundTasks: [],
  archivedAt: null,
  deletedAt: null,
  settledOverride: null,
  settledAt: null,
  unsettledAt: "2026-11-28T00:00:00.000Z",
  pinnedAt: "2026-11-28T00:00:00.000Z",
  pinOrderKey: "a0",
  updatedAt: "2026-11-28T00:00:00.000Z",
  ...extra,
});
const archive = { type: "thread.archive", commandId: "c1", threadId: "thread-a" };
const settle = { type: "thread.settle", commandId: "c2", threadId: "thread-a" };

describe("archive and settle recorded while a chat's VM sleeps (hub-asleep-commands)", () => {
  test("archive moves the row to the archive list, like T3", () => {
    const { row, location } = applyThreadCommandToRow(idleRow({ titleRegeneration: { requestId: "r" } }), archive, NOW);
    expect(location).toBe("archive");
    expect(row).toMatchObject({ archivedAt: NOW, updatedAt: NOW, titleRegeneration: null });
    // Fields an older row does not have are not added
    expect("guestShare" in row).toBe(false);
  });

  test("settle marks it settled and clears pin, order and snooze, like T3; an explicit settledAt is kept", () => {
    const { row, location } = applyThreadCommandToRow(idleRow(), settle, NOW);
    expect(location).toBe("active");
    expect(row).toMatchObject({ settledOverride: "settled", settledAt: NOW, unsettledAt: null, pinnedAt: null, pinOrderKey: null, updatedAt: NOW });
    expect("activeOrderKey" in row).toBe(false);
    const at = "2026-11-29T01:00:00.000Z";
    expect(applyThreadCommandToRow(idleRow(), { ...settle, settledAt: at }, NOW).row.settledAt).toBe(at);
    // Already settled (and not pinned): its time and updatedAt stay
    const already = idleRow({ settledOverride: "settled", settledAt: at, pinnedAt: null });
    expect(applyThreadCommandToRow(already, settle, NOW).row).toMatchObject({ settledAt: at, updatedAt: already.updatedAt });
  });

  test("only an idle, open, top-level chat is recorded; anything T3 could refuse wakes the VM", () => {
    expect(asleepRecordRefusal(idleRow(), archive)).toBeNull();
    expect(asleepRecordRefusal(undefined, archive)).not.toBeNull();
    expect(asleepRecordRefusal(idleRow({ status: "running", activeRunId: "run-2" }), archive)).not.toBeNull();
    expect(asleepRecordRefusal(idleRow({ pendingRuntimeRequest: { kind: "user_input" } }), settle)).not.toBeNull();
    expect(asleepRecordRefusal(idleRow({ pendingBackgroundTasks: [{ taskId: "t" }] }), settle)).not.toBeNull();
    // Tasks left on a cancelled chat with no live run have no process behind them (2026-11-30)
    expect(asleepRecordRefusal(idleRow({ status: "cancelled", pendingBackgroundTasks: [{ taskId: "exec:0#32f2" }] }), settle)).toBeNull();
    expect(
      asleepRecordRefusal(idleRow({ status: "cancelled", activityRunStatus: "running", pendingBackgroundTasks: [{ taskId: "t" }] }), settle),
    ).not.toBeNull();
    expect(asleepRecordRefusal(idleRow({ archivedAt: NOW }), archive)).not.toBeNull();
    expect(asleepRecordRefusal(idleRow({ lineage: { relationshipToParent: "subagent" } }), archive)).not.toBeNull();
    expect(asleepRecordRefusal(idleRow(), { ...settle, expectedLatestRunId: "run-1" })).toBeNull();
    expect(asleepRecordRefusal(idleRow(), { ...settle, expectedLatestRunId: "run-0" })).not.toBeNull();
  });

  test("a VM row reported before the queued commands reach it shows what the Hub recorded", () => {
    const q = (payload: Record<string, unknown>): HubQueuedCommand => ({ threadId: "thread-a", payload, queuedAt: NOW });
    expect(overlayQueuedCommands(idleRow(), [q(archive)])).toBeNull();
    expect(overlayQueuedCommands(idleRow(), [q(settle)])).toMatchObject({ settledOverride: "settled", settledAt: NOW });
    // Bookkeeping kept ahead of them does not change the row
    expect(overlayQueuedCommands(idleRow(), [q({ type: "thread.visit", threadId: "thread-a" })])).toEqual(idleRow());
  });
});
