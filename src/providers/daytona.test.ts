import { describe, expect, test } from "bun:test";
import { DaytonaProvider } from "./daytona.ts";

type Sb = { id: string; state: string; labels: Record<string, string>; toolboxProxyUrl: string; updatedAt?: string };

/** In-memory Daytona API: just enough REST + toolbox for the provider. */
function fakeDaytona(opts: { execResult?: (cmd: string) => { exitCode: number; result: string }; startState?: string } = {}) {
  const sandboxes = new Map<string, Sb>();
  const calls: string[] = [];
  let n = 0;
  const json = (status: number, body: unknown) => new Response(JSON.stringify(body), { status });
  const fetchImpl = async (url: string, init: RequestInit): Promise<Response> => {
    const u = new URL(url);
    const method = init.method ?? "GET";
    calls.push(`${method} ${u.pathname}`);
    const tb = u.pathname.match(/^\/toolbox\/([^/]+)\/(.*)$/);
    if (tb) {
      const rest = tb[2];
      if (rest === "process/execute") {
        const { command } = JSON.parse(String(init.body));
        return json(200, opts.execResult?.(command) ?? { exitCode: 0, result: "" });
      }
      if (rest === "files/upload") return json(200, {});
      return json(404, { message: "nope" });
    }
    const p = u.pathname.replace(/^\/api/, "");
    if (method === "POST" && p === "/sandbox") {
      const body = JSON.parse(String(init.body));
      const id = `sb-${++n}`;
      sandboxes.set(id, { id, state: opts.startState ?? "started", labels: body.labels, toolboxProxyUrl: "https://tb.example/toolbox" });
      return json(200, sandboxes.get(id));
    }
    if (method === "GET" && p === "/sandbox") {
      return json(200, { items: [...sandboxes.values()], nextCursor: null });
    }
    const m = p.match(/^\/sandbox\/([^/]+)(\/.*)?$/);
    const sb = m ? sandboxes.get(m[1]!) : undefined;
    if (!sb) return json(404, { message: "Sandbox not found" });
    if (method === "GET" && !m![2]) return json(200, sb);
    if (method === "DELETE") {
      sandboxes.delete(sb.id);
      return json(200, {});
    }
    if (m![2] === "/stop") sb.state = "stopped";
    if (m![2] === "/start") sb.state = "started";
    if (m![2] === "/ports/3773/preview-url") return json(200, { url: "https://3773-x.daytonaproxy01.net/", token: "tok" });
    return json(200, {});
  };
  return { sandboxes, calls, fetchImpl };
}

const make = (f: ReturnType<typeof fakeDaytona>, extra: Partial<ConstructorParameters<typeof DaytonaProvider>[0]> = {}) =>
  new DaytonaProvider({ apiKey: "k", fetch: f.fetchImpl, sleep: async () => {}, pollIntervalMs: 1, ...extra });

describe("DaytonaProvider", () => {
  test("creates from the snapshot with owner labels and lists only its own sandboxes", async () => {
    const f = fakeDaytona();
    const p = make(f, { instance: "home" });
    const id = await p.create({ name: "t3s-hub-a", size: "default" });
    // Someone else's sandbox in the same org, and another Sentinel's
    f.sandboxes.set("other", { id: "other", state: "started", labels: { run_id: "x" }, toolboxProxyUrl: "" });
    f.sandboxes.set("peer", { id: "peer", state: "started", labels: { "managed-by": "t3-sentinel", "t3s-instance": "work" }, toolboxProxyUrl: "" });
    const listed = await p.list();
    expect(listed).toEqual([{ id, name: "t3s-hub-a", state: "running", stoppedAt: null }]);
    expect(f.sandboxes.get(id)!.labels).toMatchObject({ "managed-by": "t3-sentinel", "t3s-name": "t3s-hub-a", "t3s-instance": "home" });
  });

  test("a size picks its snapshot", () => {
    const p = make(fakeDaytona(), { snapshot: "base", sizeSnapshots: { xlarge: "base-xl" } });
    expect(p.resolveSnapshot("default")).toBe("base");
    expect(p.resolveSnapshot("xlarge")).toBe("base-xl");
  });

  test("a sandbox that fails to start is deleted", async () => {
    const f = fakeDaytona({ startState: "error" });
    await expect(make(f).create({ name: "x", size: "default" })).rejects.toThrow("is error");
    expect(f.sandboxes.size).toBe(0);
  });

  test("the preview URL carries Daytona's token header", async () => {
    const f = fakeDaytona();
    const p = make(f);
    const id = await p.create({ name: "x", size: "default" });
    const ep = await p.exposePort(id, 3773);
    expect(ep.url).toBe("https://3773-x.daytonaproxy01.net");
    expect(ep.headers?.["x-daytona-preview-token"]).toBe("tok");
  });

  test("pause stops; resume starts and relaunches supervisors", async () => {
    let verdict = "t3s-resume:ok";
    const f = fakeDaytona({ execResult: (cmd) => ({ exitCode: 0, result: cmd.includes("supervisor.sh") ? verdict : "" }) });
    const p = make(f);
    const id = await p.create({ name: "x", size: "default" });
    await p.pause(id);
    expect((await p.info(id)).state).toBe("stopped");
    expect(await p.resume(id, "default")).toBe("resumed");
    expect((await p.info(id)).state).toBe("running");
    // Only a sandbox that is gone counts as expired (the Hub deletes expired sandboxes)
    expect(await p.resume("gone", "default")).toBe("data_expired");
    f.sandboxes.get(id)!.state = "destroyed";
    expect(await p.resume(id, "default")).toBe("data_expired");
  });

  test("resume keeps sandboxes it cannot wake: error state and missing supervisors fail, not expire", async () => {
    let verdict = "t3s-resume:missing";
    const f = fakeDaytona({ execResult: (cmd) => ({ exitCode: 0, result: cmd.includes("supervisor.sh") ? verdict : "" }) });
    const p = make(f);
    const id = await p.create({ name: "x", size: "default" });
    await expect(p.resume(id, "default")).rejects.toThrow("no supervisor scripts");
    f.sandboxes.get(id)!.state = "error";
    await expect(p.resume(id, "default")).rejects.toThrow("its disk is kept");
    f.sandboxes.get(id)!.state = "build_failed";
    await expect(p.resume(id, "default")).rejects.toThrow("is build_failed");
    expect(f.calls.filter((c) => c.startsWith("DELETE"))).toEqual([]);
    expect(f.sandboxes.has(id)).toBe(true);
    verdict = "t3s-resume:ok";
  });

  test("declares that resume cannot change a sandbox's size", () => {
    expect(make(fakeDaytona()).resizable).toBe(false);
  });

  test("exec reports exit codes; execOk throws on failure", async () => {
    const f = fakeDaytona({ execResult: (cmd) => (cmd.includes("false") ? { exitCode: 1, result: "boom" } : { exitCode: 0, result: "hi" }) });
    const p = make(f);
    const id = await p.create({ name: "x", size: "default" });
    expect(await p.exec(id, "echo hi")).toEqual({ exitCode: 0, stdout: "hi", stderr: "" });
    await expect(p.execOk(id, "false")).rejects.toThrow("boom");
  });

  test("no key: calls fail clearly", async () => {
    const p = new DaytonaProvider({ apiKey: "" });
    await expect(p.list()).rejects.toThrow("DAYTONA_API_KEY");
  });
});
