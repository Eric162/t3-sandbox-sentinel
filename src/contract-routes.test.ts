import { describe, expect, test } from "bun:test";
import { contractChatThreadId, contractThreadIds, multiThreadRpcs, readIdPath, rpcIdPaths } from "./contract-routes.ts";
import { chatThreadIdOf } from "./hub.ts";

describe("readIdPath", () => {
  test("walks nested fields, arrays and records", () => {
    const v = { a: { b: "x" }, list: [{ id: "1" }, { id: "2" }, { id: 3 }], map: { k: { id: "m" } } };
    expect(readIdPath(v, "a.b")).toEqual(["x"]);
    expect(readIdPath(v, "list[].id")).toEqual(["1", "2"]);
    expect(readIdPath(v, "map{}.id")).toEqual(["m"]);
    expect(readIdPath(v, "a.missing")).toEqual([]);
    expect(readIdPath(null, "a")).toEqual([]);
  });
});

describe("contract routing", () => {
  test("knows chat IDs from the contract, not from field names", () => {
    expect(rpcIdPaths("secrets.answerRequest")?.thread).toContain("threadId");
    // A PR review thread's `threadId` is not a chat ID: no prefix list needed
    expect(contractChatThreadId("pullRequests.replyToThread", { threadId: "PRRT_1" })).toBeNull();
    expect(contractChatThreadId("assets.createUrl", { resource: { _tag: "media-file", threadId: "t2" } })).toBe("t2");
    expect(contractChatThreadId("not.a.real.rpc", { threadId: "t" })).toBeUndefined();
  });

  test("finds every chat a multi-chat request names", () => {
    expect(contractThreadIds("orchestration.getThreadTitles", { threadIds: ["a", "b", "a"] })).toEqual(["a", "b"]);
    expect(multiThreadRpcs()).toContain("orchestration.getThreadTitles");
  });

  test("chatThreadIdOf keeps its existing answers", () => {
    expect(chatThreadIdOf("secrets.answerRequest", { threadId: "t1", turnItemId: "i" })).toBe("t1");
    expect(chatThreadIdOf("pullRequests.replyToThread", { threadId: "PRRT_1", body: "ok" })).toBeNull();
    expect(chatThreadIdOf("peerLinks.subscribeThread", { environmentId: "e", threadId: "t3" })).toBeNull();
    expect(chatThreadIdOf("peerLinks.answerRequest", { threadId: "t4", turnItemId: "i" })).toBe("t4");
    // Unknown (newer) tag: field-name fallback
    expect(chatThreadIdOf("future.rpc", { threadId: "t5" })).toBe("t5");
  });
});

/**
 * Every RPC whose payload can name several chats, and how the Hub handles it. When a regenerated
 * contracts/t3-routes.json adds one, this fails: route it in hub.ts, then add it here.
 */
const MULTI_CHAT_RPCS: Record<string, string> = {
  "orchestration.dispatchCommand": "own handler; context records only reference other chats",
  "orchestration.launchThread": "own handler; context records only reference other chats",
  "orchestration.getThreadTitles": "answered from the Hub's sidebar rows",
  "orchestration.getThreadLinkMetadata": "answered from the Hub's sidebar rows",
  "server.reportClientActivity": "answered by the Hub",
};

test("every multi-chat RPC in the contracts has a Hub route", () => {
  expect(multiThreadRpcs()).toEqual(Object.keys(MULTI_CHAT_RPCS).sort());
});
