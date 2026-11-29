import { describe, expect, test } from "bun:test";
import { readFileSync, writeFileSync } from "node:fs";
import {
  SMOKE_DEFAULT_SIZE,
  SMOKE_HTTP_PORT,
  type SmokeOptions,
  parseVerifyOutput,
  smokeUploads,
  smokeVerifyScript,
  parseSmokeArgs,
  smokeConfigRefusal,
  smokeSandboxName,
  startBoatApiSmoke,
} from "./boat-api-smoke.ts";
import type { SentinelConfig } from "./config.ts";
import { absoluteRemotePath } from "./providers/boat-api.ts";
import type {
  CreateSandboxOptions,
  ExecResult,
  ExposedEndpoint,
  ProviderCapability,
  SandboxInfo,
  SandboxProvider,
} from "./providers/types.ts";

/**
 * In-memory provider shaped like boat-api: live VMs report `idle`, `pause` leaves them `stopping` for one poll,
 * uploaded files live in `files` (keyed by absolute path) and the smoke scripts are answered from them.
 */
class FakeProvider implements SandboxProvider {
  readonly name = "boat-api";
  capabilities: ReadonlySet<ProviderCapability> = new Set<ProviderCapability>(["pause", "snapshots"]);
  readonly calls: string[] = [];
  readonly vms = new Map<string, { name: string; state: string; stoppingPolls: number }>();
  readonly files = new Map<string, string>();
  readonly snapshots = ["base-t3"];
  failExec: "exit" | "throw" | null = null;
  createThrowsAfterMaking = false;
  deleteFails = false;
  resumeStoppingOnce = false;
  /** Upload to this remote path throws (like Boat's invalid_path before the fix). */
  failUploadTo: string | null = null;
  /** Upload to this remote path lands with other contents. */
  corruptUploadTo: string | null = null;
  /** Resume wipes the home files. */
  resumeLosesFiles = false;
  private n = 0;

  async create(opts: CreateSandboxOptions): Promise<string> {
    this.calls.push(`create ${opts.name} ${opts.size} ${opts.fromSnapshot ?? "-"}`);
    const id = `bx_${++this.n}`;
    this.vms.set(id, { name: opts.name, state: "idle", stoppingPolls: 0 });
    if (this.createThrowsAfterMaking) throw new Error(`Timed out waiting for Boat sandbox ${id} to reach running/idle`);
    return id;
  }
  async info(id: string): Promise<SandboxInfo> {
    const vm = this.vms.get(id);
    if (!vm) throw new Error(`Boat API GET /sandboxes/${id} failed (404 not_found): gone`);
    if (vm.state === "stopping" && vm.stoppingPolls-- <= 0) vm.state = "stopped";
    return { id, name: vm.name, state: vm.state };
  }
  async list(): Promise<SandboxInfo[]> {
    return [...this.vms].map(([id, vm]) => ({ id, name: vm.name, state: vm.state }));
  }
  async delete(id: string): Promise<void> {
    this.calls.push(`delete ${id}`);
    if (this.deleteFails) throw new Error("Boat API DELETE failed (500): boom");
    this.vms.delete(id);
  }
  async pause(id: string): Promise<void> {
    this.calls.push(`pause ${id}`);
    const vm = this.vms.get(id)!;
    vm.state = "stopping";
    vm.stoppingPolls = 1;
  }
  async resume(id: string, size: string): Promise<"resumed"> {
    this.calls.push(`resume ${id} ${size}`);
    if (this.resumeStoppingOnce) {
      this.resumeStoppingOnce = false;
      throw new Error("Boat API POST /resume failed (409 sandbox_stopping): still stopping");
    }
    if (this.resumeLosesFiles) this.files.clear();
    this.vms.get(id)!.state = "idle";
    return "resumed";
  }
  async exec(id: string, script: string): Promise<ExecResult> {
    if (script === "echo smoke-ok; uptime") {
      this.calls.push(`exec ${id}`);
      if (this.failExec === "throw") throw new Error("exec transport error");
      if (this.failExec === "exit") return { exitCode: 2, stdout: "", stderr: "bash: broken" };
      return { exitCode: 0, stdout: "smoke-ok\n 12:00:00 up 1 min, load average: 0.00\n", stderr: "" };
    }
    if (script === "mkdir -p ~/.t3-smoke") {
      this.calls.push(`mkdir ${id}`);
      return { exitCode: 0, stdout: "", stderr: "" };
    }
    if (script.includes("http.server")) {
      this.calls.push(`serve ${id}`);
      expect(script).toContain(`http.server ${SMOKE_HTTP_PORT} --directory /tmp/t3-smoke-www-`);
      expect(script).toContain("--bind 127.0.0.1");
      return { exitCode: 0, stdout: "", stderr: "" };
    }
    const m = /^p=("\$HOME"\/)?'([^']*)';/.exec(script);
    if (m) {
      const path = m[1] ? `/home/user/${m[2]}` : m[2]!;
      this.calls.push(`verify ${path}${script.includes("chmod 600") ? " +chmod" : ""}`);
      const content = this.files.get(path);
      if (content === undefined) return { exitCode: 1, stdout: "", stderr: `cat: ${path}: No such file or directory` };
      return { exitCode: 0, stdout: `user 644\n---t3-smoke---\n${content}`, stderr: "" };
    }
    throw new Error(`unexpected script: ${script}`);
  }
  async execOk(id: string, script: string): Promise<string> {
    const r = await this.exec(id, script);
    if (r.exitCode !== 0) throw new Error(`remote command failed (exit ${r.exitCode}): ${r.stderr}`);
    return r.stdout;
  }
  async upload(_id: string, localPath: string, remotePath: string): Promise<void> {
    this.calls.push(`upload ${remotePath}`);
    if (remotePath === this.failUploadTo) {
      throw new Error(`Boat API POST /sandboxes/bx_1/files/upload-url failed (400 invalid_path): Path must resolve under /home/user or /tmp`);
    }
    const content = remotePath === this.corruptUploadTo ? "garbage" : readFileSync(localPath, "utf8");
    this.files.set(absoluteRemotePath(remotePath), content);
  }
  async download(_id: string, remotePath: string, localPath: string): Promise<void> {
    this.calls.push(`download ${remotePath}`);
    const content = this.files.get(absoluteRemotePath(remotePath));
    if (content === undefined) throw new Error(`no ${remotePath}`);
    writeFileSync(localPath, content);
  }
  async exposePort(id: string, port: number, opts?: { visibility?: "private" | "public" }): Promise<ExposedEndpoint> {
    this.calls.push(`expose ${id} ${port} ${opts?.visibility ?? "-"}`);
    return { url: `https://${id}-${port}.on.boat.dev`, headers: { cookie: "_port_auth=SECRETGATE" } };
  }
  async listSnapshots(): Promise<string[]> {
    this.calls.push("snapshots");
    return [...this.snapshots];
  }
  async saveSnapshot(id: string, name: string): Promise<void> {
    this.calls.push(`save ${id} ${name}`);
    this.snapshots.push(name);
  }
}

const okFetch = (status = 200) => {
  const seen: Array<{ url: string; headers: Headers }> = [];
  const fetch = async (input: string | URL, init?: RequestInit) => {
    seen.push({ url: String(input), headers: new Headers(init?.headers) });
    return new Response(status === 200 ? "t3-smoke-www\n" : "denied", { status });
  };
  return { fetch, seen };
};

const run = (p: FakeProvider, extra: Partial<SmokeOptions> = {}) => {
  const lines: string[] = [];
  const smoke = startBoatApiSmoke(p, {
    name: "smoke-boat-api-test",
    size: SMOKE_DEFAULT_SIZE,
    pollIntervalMs: 1,
    stopTimeoutMs: 200,
    goneTimeoutMs: 200,
    log: (l) => lines.push(l),
    fetch: okFetch().fetch,
    ...extra,
  });
  return { smoke, lines };
};

describe("boat-api smoke runner", () => {
  test("happy path: every Hub provider call in order, idle accepted as live, VM deleted and confirmed gone", async () => {
    const p = new FakeProvider();
    const http = okFetch();
    const { smoke, lines } = run(p, { snapshot: "base-t3", fetch: http.fetch });
    const result = await smoke.done;
    expect(result).toEqual({ ok: true, sandboxId: "bx_1", cleanedUp: true });
    const [home, rel, tmp, shm, opt] = smokeUploads("x").map((u) => u.dest);
    const tag = /\/tmp\/t3-smoke-([0-9a-f]+)\.txt/.exec(p.calls.join(" "))![1];
    const at = (d: string) => d.replace("-x", `-${tag}`);
    expect(p.calls).toEqual([
      "create smoke-boat-api-test default base-t3",
      "exec bx_1",
      "mkdir bx_1",
      `upload ${home}`,
      "verify /home/user/.t3-smoke/home.txt",
      `upload ${rel}`,
      "verify /home/user/.t3-smoke/relative.txt",
      `upload ${at(tmp!)}`,
      `verify ${at(tmp!)}`,
      `upload ${at(shm!)}`,
      `verify ${at(shm!)} +chmod`,
      `upload ${at(opt!)}`,
      `verify ${at(opt!)}`,
      `download ${home}`,
      `download ${at(opt!)}`,
      "serve bx_1",
      `expose bx_1 ${SMOKE_HTTP_PORT} private`,
      "snapshots",
      "pause bx_1",
      "resume bx_1 default",
      "exec bx_1",
      "verify /home/user/.t3-smoke/home.txt",
      "delete bx_1",
    ]);
    expect(p.vms.size).toBe(0);
    const steps = lines.map((l) => l.replace(/^\[smoke\] /, "").split(/\s{2,}/)[0]!.trim());
    expect(steps).toEqual([
      "create",
      "info",
      "list",
      "exec",
      "prepare",
      "upload ~",
      "upload rel",
      "upload /tmp",
      "upload shm",
      "upload /opt",
      "download ~",
      "download /opt",
      "expose port",
      "list snapshots",
      "sleep (pause)",
      "info (asleep)",
      "resume",
      "exec (again)",
      "file survived",
      "delete",
      "confirm gone",
      expect.stringMatching(/^OK: all steps passed/),
    ]);
    expect(lines[0]).toContain("state=idle");
    expect(lines.find((l) => l.includes("] upload shm"))).toContain("content ok owner/mode=user 644");
    expect(lines.find((l) => l.includes("] download /opt"))).toContain("bytes match");
    const expose = lines.find((l) => l.includes("] expose port"))!;
    expect(expose).toContain(`visibility=private url=https://bx_1-${SMOKE_HTTP_PORT}.on.boat.dev gate headers=cookie http 200 served the test page`);
    // The gate cookie reaches the HTTP check but is never printed
    expect(http.seen[0]!.headers.get("cookie")).toBe("_port_auth=SECRETGATE");
    expect(lines.join("\n")).not.toContain("SECRETGATE");
    expect(lines.find((l) => l.includes("] list snapshots"))).toContain("1 ready, base-t3 listed");
    expect(lines.find((l) => l.includes("] delete"))).toContain("state=gone (404)");
    expect(lines.some((l) => l.includes("state=stopped (no longer live)"))).toBe(true);
    expect(lines.every((l) => l === lines.at(-1) || /\(\d+ ms\)$/.test(l))).toBe(true);
    expect(p.calls.some((c) => c.startsWith("save"))).toBe(false);
    // Cleanup after success is a no-op
    expect(await smoke.cleanup()).toBe(true);
    expect(p.calls.filter((c) => c.startsWith("delete"))).toHaveLength(1);
  });

  test("hostVisibility public is passed to exposePort like the Hub does", async () => {
    const p = new FakeProvider();
    const { smoke, lines } = run(p, { hostVisibility: "public" });
    expect((await smoke.done).ok).toBe(true);
    expect(p.calls).toContain(`expose bx_1 ${SMOKE_HTTP_PORT} public`);
    expect(lines.find((l) => l.includes("] expose port"))).toContain("visibility=public");
  });

  test("a refused upload outside home (the production /dev/shm failure) fails at that step and deletes the VM", async () => {
    const p = new FakeProvider();
    const shm = smokeUploads("x")[3]!;
    p.upload = async function (this: FakeProvider, id, local, remote) {
      if (remote.startsWith("/dev/shm/")) p.failUploadTo = remote;
      return FakeProvider.prototype.upload.call(this, id, local, remote);
    };
    const { smoke, lines } = run(p);
    const result = await smoke.done;
    expect(shm.step).toBe("upload shm");
    expect(result).toMatchObject({ ok: false, failedStep: "upload shm", cleanedUp: true });
    expect(result.reason).toContain("invalid_path");
    expect(p.calls.at(-1)).toBe("delete bx_1");
    expect(lines.filter((l) => l.includes("FAIL at"))).toHaveLength(1);
  });

  test("uploaded contents that do not match fail the step", async () => {
    const p = new FakeProvider();
    p.corruptUploadTo = ".t3-smoke/relative.txt";
    const result = await run(p).smoke.done;
    expect(result.failedStep).toBe("upload rel");
    expect(result.reason).toContain(".t3-smoke/relative.txt holds");
  });

  test("a 403 from a private endpoint is reported, not fatal", async () => {
    const p = new FakeProvider();
    const { smoke, lines } = run(p, { fetch: okFetch(403).fetch });
    expect((await smoke.done).ok).toBe(true);
    expect(lines.find((l) => l.includes("] expose port"))).toContain("http 403 (not fatal: private endpoint)");
  });

  test("an uploaded home file missing after resume fails at file survived", async () => {
    const p = new FakeProvider();
    p.resumeLosesFiles = true;
    const result = await run(p).smoke.done;
    expect(result.failedStep).toBe("file survived");
    expect(p.calls.at(-1)).toBe("delete bx_1");
  });

  test("a provider without download fails at download", async () => {
    const p = new FakeProvider();
    (p as { download?: unknown }).download = undefined;
    const result = await run(p).smoke.done;
    expect(result.failedStep).toBe("download ~");
    expect(result.reason).toContain("has no download");
  });

  test("no snapshots capability: fails at list snapshots", async () => {
    const p = new FakeProvider();
    p.capabilities = new Set<ProviderCapability>(["pause"]);
    const result = await run(p).smoke.done;
    expect(result.failedStep).toBe("list snapshots");
  });

  test("--with-snapshot saves a snapshot named like the VM and prints it for manual removal", async () => {
    const p = new FakeProvider();
    const { smoke, lines } = run(p, { withSnapshot: true });
    const result = await smoke.done;
    expect(result).toEqual({ ok: true, sandboxId: "bx_1", cleanedUp: true, savedSnapshot: "smoke-boat-api-test" });
    const i = p.calls.indexOf("save bx_1 smoke-boat-api-test");
    expect(i).toBeGreaterThan(p.calls.indexOf("resume bx_1 default"));
    expect(i).toBeLessThan(p.calls.indexOf("delete bx_1"));
    expect(lines.find((l) => l.includes("] save snapshot"))).toContain("smoke-boat-api-test ready");
    expect(lines.at(-1)).toContain("saved snapshot smoke-boat-api-test may be in the account: DELETE IT BY HAND");
  });

  test("--with-snapshot failing after the save started still names the snapshot", async () => {
    const p = new FakeProvider();
    p.saveSnapshot = async () => {
      throw new Error("Boat saved snapshot failed");
    };
    const { smoke, lines } = run(p, { withSnapshot: true });
    const result = await smoke.done;
    expect(result).toMatchObject({ ok: false, failedStep: "save snapshot", savedSnapshot: "smoke-boat-api-test", cleanedUp: true });
    expect(lines.some((l) => l.includes("DELETE IT BY HAND (boat snapshots)"))).toBe(true);
  });

  test("a failing exec stops the run with a one-line reason and still deletes the VM", async () => {
    const p = new FakeProvider();
    p.failExec = "exit";
    const { smoke, lines } = run(p);
    const result = await smoke.done;
    expect(result.ok).toBe(false);
    expect(result.failedStep).toBe("exec");
    expect(result.reason).toContain("exit 2: bash: broken");
    expect(result.cleanedUp).toBe(true);
    expect(p.calls.at(-1)).toBe("delete bx_1");
    expect(p.calls).not.toContain("pause bx_1");
    expect(lines).toContain("[smoke] FAIL at exec: exit 2: bash: broken");
  });

  test("create failing after Boat made the VM: cleanup finds it by name and deletes it", async () => {
    const p = new FakeProvider();
    p.createThrowsAfterMaking = true;
    const { smoke } = run(p);
    const result = await smoke.done;
    expect(result.failedStep).toBe("create");
    expect(result.cleanedUp).toBe(true);
    expect(p.calls).toEqual(["create smoke-boat-api-test default -", "delete bx_1"]);
    expect(p.vms.size).toBe(0);
  });

  test("a failed delete prints the VM id loudly and reports it was not cleaned up", async () => {
    const p = new FakeProvider();
    p.failExec = "throw";
    p.deleteFails = true;
    const { smoke, lines } = run(p);
    const result = await smoke.done;
    expect(result).toMatchObject({ ok: false, failedStep: "exec", sandboxId: "bx_1", cleanedUp: false });
    expect(lines.some((l) => l.includes("DELETE IT BY HAND: VM id bx_1"))).toBe(true);
  });

  test("no pause capability: fails at sleep and deletes", async () => {
    const p = new FakeProvider();
    p.capabilities = new Set<ProviderCapability>(["snapshots"]);
    const result = await run(p).smoke.done;
    expect(result.failedStep).toBe("sleep");
    expect(result.reason).toContain("cannot pause");
    expect(p.calls.at(-1)).toBe("delete bx_1");
  });

  test("resume refused with sandbox_stopping is retried once after the VM stops (like the Hub)", async () => {
    const p = new FakeProvider();
    p.resumeStoppingOnce = true;
    const result = await run(p).smoke.done;
    expect(result.ok).toBe(true);
    expect(p.calls.filter((c) => c.startsWith("resume"))).toHaveLength(2);
  });

  test("cleanup while create is in flight (SIGINT) deletes the VM and the run stops", async () => {
    const p = new FakeProvider();
    let release!: () => void;
    const gate = new Promise<void>((r) => (release = r));
    const create = p.create.bind(p);
    p.create = async (opts) => {
      const id = await create(opts);
      await gate;
      return id;
    };
    const { smoke } = run(p);
    await Bun.sleep(5);
    expect(await smoke.cleanup()).toBe(true);
    expect(p.vms.size).toBe(0);
    release();
    const result = await smoke.done;
    expect(result.ok).toBe(false);
    expect(p.calls.filter((c) => c.startsWith("exec"))).toHaveLength(0);
  });

  test("cleanup before create registered the VM asks a human to check by name", async () => {
    const p = new FakeProvider();
    p.create = () => new Promise<string>(() => {});
    const { smoke, lines } = run(p);
    await Bun.sleep(5);
    expect(await smoke.cleanup()).toBe(true);
    expect(lines.some((l) => l.includes("CHECK BY HAND in a minute for a Boat VM named smoke-boat-api-test"))).toBe(true);
  });
});

describe("boat-api smoke setup", () => {
  test("parses --snapshot and --size, defaulting to the smallest size", () => {
    expect(parseSmokeArgs([])).toEqual({ size: "default", withSnapshot: false });
    expect(parseSmokeArgs(["--snapshot", "base-t3", "--size", "large"])).toEqual({ snapshot: "base-t3", size: "large", withSnapshot: false });
    expect(parseSmokeArgs(["--with-snapshot"])).toEqual({ size: "default", withSnapshot: true });
    expect(() => parseSmokeArgs(["--size"])).toThrow("--size needs a value");
    expect(() => parseSmokeArgs(["--bogus"])).toThrow('Unknown argument "--bogus"');
  });

  test("VM name stays outside boat.sandboxPrefix", () => {
    const name = smokeSandboxName({ boat: { sandboxPrefix: "t3s-" } } as SentinelConfig, new Date("2026-11-29T10:20:30.456Z"));
    expect(name).toBe("smoke-boat-api-20261129-102030");
    expect(() => smokeSandboxName({ boat: { sandboxPrefix: "smoke" } } as SentinelConfig)).toThrow("reaper would delete it");
  });

  test("verify script quotes paths and resolves ~/relative against $HOME; output parses", () => {
    expect(smokeVerifyScript("~/.t3-smoke/a b.txt")).toBe(`p="$HOME"/'.t3-smoke/a b.txt'; stat -c '%U %a' "$p" && echo ---t3-smoke--- && cat "$p"`);
    expect(smokeVerifyScript(".t3-smoke/r", true)).toStartWith(`p="$HOME"/'.t3-smoke/r'; chmod 600 "$p" && stat`);
    expect(smokeVerifyScript("/opt/x")).toStartWith(`p='/opt/x'; stat`);
    expect(parseVerifyOutput("user 600\n---t3-smoke---\nline1\nline2")).toEqual({ owner: "user 600", content: "line1\nline2" });
    expect(parseVerifyOutput("garbage")).toBeNull();
  });

  test("refuses any provider other than boat-api", () => {
    expect(smokeConfigRefusal({ provider: { type: "boat-api" } } as SentinelConfig)).toBeNull();
    expect(smokeConfigRefusal({} as SentinelConfig)).toContain('provider.type is "boat"');
    expect(smokeConfigRefusal({ provider: { type: "celesto" } } as SentinelConfig)).toContain('"celesto"');
  });
});
