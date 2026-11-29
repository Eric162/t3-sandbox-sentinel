import { describe, expect, test } from "bun:test";
import {
  SMOKE_DEFAULT_SIZE,
  parseSmokeArgs,
  smokeConfigRefusal,
  smokeSandboxName,
  startBoatApiSmoke,
} from "./boat-api-smoke.ts";
import type { SentinelConfig } from "./config.ts";
import type { CreateSandboxOptions, ExecResult, ProviderCapability, SandboxInfo, SandboxProvider } from "./providers/types.ts";

/** In-memory provider shaped like boat-api: live VMs report `idle`, `pause` leaves them `stopping` for one poll. */
class FakeProvider implements SandboxProvider {
  readonly name = "boat-api";
  capabilities: ReadonlySet<ProviderCapability> = new Set<ProviderCapability>(["pause", "snapshots"]);
  readonly calls: string[] = [];
  readonly vms = new Map<string, { name: string; state: string; stoppingPolls: number }>();
  failExec: "exit" | "throw" | null = null;
  createThrowsAfterMaking = false;
  deleteFails = false;
  resumeStoppingOnce = false;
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
    this.vms.get(id)!.state = "idle";
    return "resumed";
  }
  async exec(id: string, script: string): Promise<ExecResult> {
    this.calls.push(`exec ${id}`);
    expect(script).toBe("echo smoke-ok; uptime");
    if (this.failExec === "throw") throw new Error("exec transport error");
    if (this.failExec === "exit") return { exitCode: 2, stdout: "", stderr: "bash: broken" };
    return { exitCode: 0, stdout: "smoke-ok\n 12:00:00 up 1 min, load average: 0.00\n", stderr: "" };
  }
  async execOk(): Promise<string> {
    throw new Error("unused");
  }
  async upload(): Promise<void> {}
  async exposePort(): Promise<{ url: string }> {
    return { url: "https://unused" };
  }
}

const run = (p: FakeProvider, extra: { snapshot?: string } = {}) => {
  const lines: string[] = [];
  const smoke = startBoatApiSmoke(p, {
    name: "smoke-boat-api-test",
    size: SMOKE_DEFAULT_SIZE,
    pollIntervalMs: 1,
    stopTimeoutMs: 200,
    goneTimeoutMs: 200,
    log: (l) => lines.push(l),
    ...extra,
  });
  return { smoke, lines };
};

describe("boat-api smoke runner", () => {
  test("happy path: every step in order, idle accepted as live, VM deleted and confirmed gone", async () => {
    const p = new FakeProvider();
    const { smoke, lines } = run(p, { snapshot: "base-t3" });
    const result = await smoke.done;
    expect(result).toEqual({ ok: true, sandboxId: "bx_1", cleanedUp: true });
    expect(p.calls).toEqual([
      "create smoke-boat-api-test default base-t3",
      "exec bx_1",
      "pause bx_1",
      "resume bx_1 default",
      "exec bx_1",
      "delete bx_1",
    ]);
    expect(p.vms.size).toBe(0);
    const steps = lines.map((l) => l.replace(/^\[smoke\] /, "").split(/\s{2,}| /)[0]);
    expect(steps).toEqual(["create", "info", "exec", "sleep", "info", "resume", "exec", "delete", "confirm", "OK:"]);
    expect(lines[0]).toContain("state=idle");
    expect(lines[2]).toContain("state=idle exit=0 smoke-ok");
    expect(lines.find((l) => l.includes("] delete"))).toContain("state=gone (404)");
    expect(lines.some((l) => l.includes("state=stopped (no longer live)"))).toBe(true);
    expect(lines.every((l) => l === lines.at(-1) || /\(\d+ ms\)$/.test(l))).toBe(true);
    // Cleanup after success is a no-op
    expect(await smoke.cleanup()).toBe(true);
    expect(p.calls.filter((c) => c.startsWith("delete"))).toHaveLength(1);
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
    p.capabilities = new Set<ProviderCapability>();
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
    expect(parseSmokeArgs([])).toEqual({ size: "default" });
    expect(parseSmokeArgs(["--snapshot", "base-t3", "--size", "large"])).toEqual({ snapshot: "base-t3", size: "large" });
    expect(() => parseSmokeArgs(["--size"])).toThrow("--size needs a value");
    expect(() => parseSmokeArgs(["--bogus"])).toThrow('Unknown argument "--bogus"');
  });

  test("VM name stays outside boat.sandboxPrefix", () => {
    const name = smokeSandboxName({ boat: { sandboxPrefix: "t3s-" } } as SentinelConfig, new Date("2026-11-29T10:20:30.456Z"));
    expect(name).toBe("smoke-boat-api-20261129-102030");
    expect(() => smokeSandboxName({ boat: { sandboxPrefix: "smoke" } } as SentinelConfig)).toThrow("reaper would delete it");
  });

  test("refuses any provider other than boat-api", () => {
    expect(smokeConfigRefusal({ provider: { type: "boat-api" } } as SentinelConfig)).toBeNull();
    expect(smokeConfigRefusal({} as SentinelConfig)).toContain('provider.type is "boat"');
    expect(smokeConfigRefusal({ provider: { type: "celesto" } } as SentinelConfig)).toContain('"celesto"');
  });
});
