import { afterEach, describe, expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { BoatExecResult, BoatSandbox, ResumeResult } from "./boat.ts";
import type { SentinelConfig } from "./config.ts";
import { SOCKET_FRAME_PART_BYTES, SOCKET_FRAME_PART_PREFIX, splitSocketFrame } from "./hub.ts";
import { createSentinelServer } from "./index.ts";

const cleanups: Array<() => void | Promise<void>> = [];
afterEach(async () => {
  while (cleanups.length > 0) {
    const fn = cleanups.pop()!;
    await fn();
  }
});

/** Mirrors T3 Code's client-side `joinSocketFrameParts` decoder. */
function joinSocketFrameParts(frames: string[]): { decoded: string[]; pongs: number } {
  let pending = "";
  const decoded: string[] = [];
  let pongs = 0;
  for (const frame of frames) {
    if (frame.startsWith(SOCKET_FRAME_PART_PREFIX)) {
      pending += frame.slice(SOCKET_FRAME_PART_PREFIX.length);
      pongs += 1;
      continue;
    }
    if (pending === "") {
      decoded.push(frame);
    } else {
      decoded.push(pending + frame);
      pending = "";
    }
  }
  return { decoded, pongs };
}

class StubBoatClient {
  sandboxes = new Map<string, BoatSandbox>();
  upstreamBaseUrl = "http://127.0.0.1:1";
  async create(name: string): Promise<string> {
    const id = `sb-${this.sandboxes.size + 1}`;
    this.sandboxes.set(id, { id, name, state: "running", stoppedAt: null });
    return id;
  }
  async info(id: string): Promise<BoatSandbox> {
    const sb = this.sandboxes.get(id);
    if (!sb) throw new Error(`sandbox ${id} not found`);
    return sb;
  }
  async list(): Promise<BoatSandbox[]> {
    return Array.from(this.sandboxes.values());
  }
  async resume(): Promise<ResumeResult> {
    return "resumed";
  }
  async stop(): Promise<void> {}
  async delete(): Promise<void> {}
  async saveSnapshot(): Promise<void> {}
  async namedSnapshots(): Promise<string[]> {
    return ["env-my-app"];
  }
  async hostPublic(): Promise<string> {
    return this.upstreamBaseUrl;
  }
  async exec(): Promise<BoatExecResult> {
    return { exitCode: 0, stdout: "", stderr: "" };
  }
  async execOk(): Promise<string> {
    return "";
  }
  async upload(): Promise<void> {}
}

function makeHubConfig(stateDir: string): SentinelConfig {
  return {
    domain: "boat.example.com",
    controlHost: "sentinel.boat.example.com",
    controlSecret: "test-secret-0123456789abcdef",
    listenHost: "127.0.0.1",
    listenPort: 0,
    stateDir,
    hub: { host: "boat.boat.example.com", label: "Boat Cloud", maxSandboxes: 4 },
    boat: {
      baseSnapshot: "base-t3",
      defaultSize: "2gb",
      sleepAfterSecs: 1800,
      archiveGraceSecs: 60,
      deleteWhen: "archived-or-settled",
      archiveAction: "delete",
      settleAction: "park",
      reaperIntervalSecs: 600,
      maxSleepingHours: 0,
      sandboxPrefix: "t3-",
      hostVisibility: "public",
      injectFiles: [],
    },
    t3: { version: "0.1.14", channel: "stable", autoUpdateOnWake: false },
    projects: {
      "my-app": {
        repo: "https://github.com/OmarAlex24/my-app.git",
        snapshot: "env-my-app",
        workdir: "/home/user/my-app",
        defaultProvider: "claudeAgent",
        defaultModel: "claude-sonnet-4-6",
        bakeCmd: "git pull",
        bootCmd: "git fetch origin",
      },
    },
    wakePolicy: "on-connect",
    slots: [],
  };
}

async function pairOwnerToken(base: string, cfg: SentinelConfig): Promise<string> {
  const pairRes = await fetch(`${base}/api/pair`, {
    method: "POST",
    headers: { host: cfg.controlHost, authorization: `Bearer ${cfg.controlSecret}`, "content-type": "application/json" },
    body: JSON.stringify({ slot: "hub" }),
  });
  expect(pairRes.status).toBe(200);
  const { code } = (await pairRes.json()) as { code: string };
  const tokRes = await fetch(`${base}/oauth/token`, {
    method: "POST",
    headers: { host: cfg.hub!.host, "content-type": "application/x-www-form-urlencoded" },
    body: new URLSearchParams({ subject_token: code, client_label: "MacBook Pro" }),
  });
  expect(tokRes.status).toBe(200);
  return ((await tokRes.json()) as { access_token: string }).access_token;
}

async function openHubSocket(base: string, cfg: SentinelConfig, token: string, query = ""): Promise<WebSocket> {
  const ticketRes = await fetch(`${base}/api/auth/websocket-ticket/rpc`, {
    method: "POST",
    headers: { host: cfg.hub!.host, authorization: `Bearer ${token}` },
  });
  expect(ticketRes.status).toBe(200);
  const { ticket } = (await ticketRes.json()) as { ticket: string };
  const wsUrl = `${base.replace("http://", "ws://")}/ws?wsTicket=${encodeURIComponent(ticket)}${query ? `&${query}` : ""}`;
  const ws = new WebSocket(wsUrl, { headers: { host: cfg.hub!.host } } as unknown as string[]);
  cleanups.push(() => {
    try {
      ws.close();
    } catch {
      // already closed
    }
  });
  await new Promise<void>((resolve, reject) => {
    ws.addEventListener("open", () => resolve(), { once: true });
    ws.addEventListener("error", () => reject(new Error("ws open failed")), { once: true });
  });
  return ws;
}

describe("splitSocketFrame", () => {
  test("returns small frames untouched", () => {
    const small = JSON.stringify({ _tag: "Pong" });
    expect(splitSocketFrame(small, 64)).toEqual([small]);
  });

  test("splits large UTF-8 + emoji frames on byte boundaries without breaking surrogate pairs", () => {
    const payload = JSON.stringify({ text: "🚀⛵✨".repeat(500) + "áéíóú".repeat(300) });
    const parts = splitSocketFrame(payload, 256);
    expect(parts.length).toBeGreaterThan(5);
    for (let i = 0; i < parts.length - 1; i++) {
      expect(parts[i]!.startsWith(SOCKET_FRAME_PART_PREFIX)).toBe(true);
      expect(Buffer.byteLength(parts[i]!, "utf8")).toBeLessThanOrEqual(256);
      // No lone UTF-16 surrogates inside any part (UTF-8 round-trip replaces lone surrogates with U+FFFD)
      expect(Buffer.from(parts[i]!, "utf8").toString("utf8")).toBe(parts[i]!);
    }
    const { decoded, pongs } = joinSocketFrameParts(parts);
    expect(pongs).toBe(parts.length - 1);
    expect(decoded).toEqual([payload]);
  });

  test("escapes a final segment that begins with the record separator so joinSocketFrameParts terminates cleanly", () => {
    // 10-byte budget -> 9 bytes of payload per `\u001e`-prefixed part; 10th char is `\u001e`
    const payload = `123456789${SOCKET_FRAME_PART_PREFIX}tail`;
    const parts = splitSocketFrame(payload, 10);
    expect(parts[parts.length - 1]).toBe("");
    const { decoded } = joinSocketFrameParts(parts);
    expect(decoded).toEqual([payload]);
  });
});

describe("Hub WebSocket slow-network resilience", () => {
  test("chunks large RPC snapshots when ?frameParts=1 is set and keeps single frames otherwise", async () => {
    const dir = mkdtempSync(join(tmpdir(), "t3-ws-resilience-"));
    cleanups.push(() => rmSync(dir, { recursive: true, force: true }));
    const cfg = makeHubConfig(dir);
    const boat = new StubBoatClient();
    const handle = createSentinelServer(cfg, boat as never);
    cleanups.push(() => handle.stop());

    // Seed enough cached threads to guarantee the shell snapshot exceeds SOCKET_FRAME_PART_BYTES
    const hub = handle.hub!;
    const state = handle.state;
    const hubProjId = state.getHub()!.projectIds["my-app"]!;
    const bigTitle = "x".repeat(4000);
    for (let i = 0; i < 8; i++) {
      const tid = `thread-big-${i}`;
      const row = {
        id: tid,
        projectId: hubProjId,
        title: `${bigTitle}-${i}`,
        createdAt: "2026-01-01T00:00:00.000Z",
        updatedAt: "2026-01-01T00:00:00.000Z",
        deletedAt: null,
      };
      (hub as unknown as { threadShells: Map<string, Record<string, unknown>> }).threadShells.set(tid, row);
    }

    const base = `http://127.0.0.1:${handle.server.port}`;
    const token = await pairOwnerToken(base, cfg);

    // 1. Client with ?frameParts=1 receives multiple `\u001e`-prefixed chunks + terminating frame
    const wsChunked = await openHubSocket(base, cfg, token, "frameParts=1");
    const rawChunked: string[] = [];
    const chunkedDone = new Promise<void>((resolve) => {
      wsChunked.addEventListener("message", (ev) => {
        const text = String(ev.data);
        rawChunked.push(text);
        if (!text.startsWith(SOCKET_FRAME_PART_PREFIX)) resolve();
      });
    });
    wsChunked.send(JSON.stringify({ _tag: "Request", id: 1, tag: "orchestration.subscribeShell", payload: {}, headers: [] }));
    await chunkedDone;

    expect(rawChunked.length).toBeGreaterThan(2);
    expect(rawChunked.slice(0, -1).every((f) => f.startsWith(SOCKET_FRAME_PART_PREFIX))).toBe(true);
    const { decoded, pongs } = joinSocketFrameParts(rawChunked);
    expect(pongs).toBe(rawChunked.length - 1);
    expect(decoded).toHaveLength(1);
    const parsedChunked = JSON.parse(decoded[0]!) as { _tag: string; values: Array<{ snapshot: { threads: unknown[] } }> };
    expect(parsedChunked._tag).toBe("Chunk");
    expect(parsedChunked.values[0]!.snapshot.threads.length).toBe(8);
    expect(Buffer.byteLength(decoded[0]!, "utf8")).toBeGreaterThan(SOCKET_FRAME_PART_BYTES);

    // 2. Client without ?frameParts=1 receives one intact JSON frame
    const wsPlain = await openHubSocket(base, cfg, token);
    const plainMsg = new Promise<string>((resolve) => {
      wsPlain.addEventListener("message", (ev) => resolve(String(ev.data)), { once: true });
    });
    wsPlain.send(JSON.stringify({ _tag: "Request", id: 2, tag: "orchestration.subscribeShell", payload: {}, headers: [] }));
    const rawPlain = await plainMsg;
    expect(rawPlain.startsWith(SOCKET_FRAME_PART_PREFIX)).toBe(false);
    const parsedPlain = JSON.parse(rawPlain) as { _tag: string; requestId: number; values: Array<{ snapshot: { threads: unknown[] } }> };
    expect(parsedPlain._tag).toBe("Chunk");
    expect(parsedPlain.requestId).toBe(2);
    expect(parsedPlain.values[0]!.snapshot.threads).toEqual(parsedChunked.values[0]!.snapshot.threads);
  });

  test("server.probe answers directly from the Hub with serverTime even if a running VM hangs", async () => {
    const dir = mkdtempSync(join(tmpdir(), "t3-ws-probe-"));
    cleanups.push(() => rmSync(dir, { recursive: true, force: true }));
    const cfg = makeHubConfig(dir);
    const boat = new StubBoatClient();

    // Fake Boat VM that accepts WebSocket connections but NEVER answers `server.probe`
    let vmSawProbe = false;
    const vm = Bun.serve({
      port: 0,
      hostname: "127.0.0.1",
      fetch(req, srv) {
        const url = new URL(req.url);
        if (url.pathname.startsWith("/api/auth/websocket-ticket")) {
          return Response.json({ ticket: "vm-ticket", expiresAt: new Date(Date.now() + 60_000).toISOString() });
        }
        if (req.headers.get("upgrade")?.toLowerCase() === "websocket") {
          return srv.upgrade(req) ? undefined : new Response("no", { status: 400 });
        }
        return Response.json({ ok: true });
      },
      websocket: {
        message(ws, raw) {
          const frame = JSON.parse(String(raw)) as { _tag?: string; id?: string; tag?: string };
          if (frame._tag === "Ping") {
            ws.sendText(JSON.stringify({ _tag: "Pong" }));
            return;
          }
          if (frame.tag === "server.probe") {
            vmSawProbe = true;
            // Intentionally never reply to simulate a busy/hung VM
          }
        },
      },
    });
    cleanups.push(() => vm.stop(true));
    boat.upstreamBaseUrl = `http://127.0.0.1:${vm.port}`;

    const handle = createSentinelServer(cfg, boat as never);
    cleanups.push(() => handle.stop());

    // Register a live running sandbox with an open upstream bridge
    const hub = handle.hub!;
    const hubProjId = handle.state.getHub()!.projectIds["my-app"]!;
    const nowIso = new Date().toISOString();
    const sbRecord = {
      sandboxId: "sb-hung-probe",
      project: "my-app",
      phase: "running" as const,
      size: "2gb",
      snapshot: "env-my-app",
      hubProjectId: hubProjId,
      vmProjectId: "vm-proj-1",
      threadIds: [] as string[],
      worktreePaths: [] as string[],
      upstreamUrl: boat.upstreamBaseUrl,
      upstreamToken: "tok",
      watchdogSecret: "wd-secret",
      llmToken: null,
      klavAgentName: null,
      createdAt: nowIso,
      lastActiveAt: nowIso,
      lastHeartbeatAt: nowIso,
      sleepingSince: null,
    };
    handle.state.setHubSandbox(sbRecord);
    await (hub as unknown as { ensureBridgeOpen: (sb: typeof sbRecord) => Promise<unknown> }).ensureBridgeOpen(sbRecord);

    const base = `http://127.0.0.1:${handle.server.port}`;
    const token = await pairOwnerToken(base, cfg);
    const ws = await openHubSocket(base, cfg, token, "frameParts=1");

    const replyPromise = new Promise<Record<string, unknown>>((resolve) => {
      ws.addEventListener("message", (ev) => resolve(JSON.parse(String(ev.data)) as Record<string, unknown>), { once: true });
    });
    const startedAt = Date.now();
    ws.send(JSON.stringify({ _tag: "Request", id: 99, tag: "server.probe", payload: {}, headers: [] }));
    const reply = await replyPromise;
    const elapsedMs = Date.now() - startedAt;

    expect(elapsedMs).toBeLessThan(1000);
    expect(vmSawProbe).toBe(false);
    const serverTime = (reply.exit as { value: { serverTime: string } }).value.serverTime;
    expect(reply).toMatchObject({
      _tag: "Exit",
      requestId: 99,
      exit: {
        _tag: "Success",
        value: { serverTime },
      },
    });
    expect(serverTime).toMatch(/^\d{4}-\d{2}-\d{2}T/);
    expect(Number.isNaN(Date.parse(serverTime))).toBe(false);
  });
});
