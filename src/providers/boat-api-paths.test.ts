import { afterAll, describe, expect, test } from "bun:test";
import { chmodSync, existsSync, mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  BoatApiProvider,
  absoluteRemotePath,
  buildStagedDownloadScript,
  buildStagedUploadScript,
  isDirectTransferPath,
  stagingCleanupScript,
} from "./boat-api.ts";

const BASE = "https://boat.dev/api/v1";
const ID = "bx_paths1";
const dirs: string[] = [];
const tempDir = (prefix: string) => {
  const d = mkdtempSync(join(tmpdir(), prefix));
  dirs.push(d);
  return d;
};
afterAll(() => {
  for (const d of dirs) rmSync(d, { recursive: true, force: true });
});

/**
 * Mock Boat file API: `files/*-url` refuses paths outside /home/user and /tmp (like production) unless
 * `refuse` says otherwise; commands are recorded and answered by `onExec`.
 */
function fileApiMock(opts: {
  onExec?: (command: string) => { exitCode: number; stdout?: string; stderr?: string };
  refuse?: (path: string) => boolean;
  uploadUrlStatus?: number;
  downloadBody?: string;
} = {}) {
  const calls: string[] = [];
  const uploadPaths: string[] = [];
  const downloadPaths: string[] = [];
  const commands: string[] = [];
  const uploaded = new Map<string, string>();
  const refuse = opts.refuse ?? ((p: string) => !/^(\/home\/user|\/tmp)(\/|$)/.test(p) && p.startsWith("/"));
  const invalid = () =>
    Response.json(
      { ok: false, code: "invalid_path", message: "Path must resolve under /home/user or /tmp (work directory: /home/user)." },
      { status: 400 },
    );
  const fetch = async (input: string | URL, init?: RequestInit): Promise<Response> => {
    const url = String(input);
    const method = init?.method ?? "GET";
    calls.push(`${method} ${url.replace(BASE, "")}`);
    const body = typeof init?.body === "string" ? (JSON.parse(init.body) as Record<string, unknown>) : undefined;
    if (url === `${BASE}/sandboxes/${ID}/files/upload-url`) {
      const path = String(body?.path);
      uploadPaths.push(path);
      if (opts.uploadUrlStatus) return Response.json({ ok: false, code: "boom", message: "server broke" }, { status: opts.uploadUrlStatus });
      if (refuse(path)) return invalid();
      return Response.json({ ok: true, url: `https://signed.test/up?p=${encodeURIComponent(path)}`, method: "PUT" });
    }
    if (url.startsWith("https://signed.test/up?p=")) {
      const path = decodeURIComponent(url.slice("https://signed.test/up?p=".length));
      uploaded.set(path, Buffer.from(init?.body as Uint8Array).toString("utf8"));
      return new Response("", { status: 200 });
    }
    if (url === `${BASE}/sandboxes/${ID}/files/download-url`) {
      const path = String(body?.path);
      downloadPaths.push(path);
      if (refuse(path)) return invalid();
      return Response.json({ ok: true, url: `https://signed.test/down?p=${encodeURIComponent(path)}`, method: "GET" });
    }
    if (url.startsWith("https://signed.test/down?p=")) {
      return new Response(opts.downloadBody ?? "remote-bytes", { status: 200 });
    }
    if (url === `${BASE}/sandboxes/${ID}/commands`) {
      const command = String(body?.command);
      commands.push(command);
      const r = opts.onExec?.(command) ?? { exitCode: 0 };
      return Response.json({ ok: true, exitCode: r.exitCode, stdout: r.stdout ?? "", stderr: r.stderr ?? "" });
    }
    return Response.json({ error: "unexpected", url, method }, { status: 500 });
  };
  return { fetch, calls, uploadPaths, downloadPaths, commands, uploaded };
}

const providerFor = (mock: ReturnType<typeof fileApiMock>) => new BoatApiProvider({ apiKey: "boat_secret", fetch: mock.fetch, pollIntervalMs: 1 });

const localFile = (content = "payload-1", mode = 0o644) => {
  const p = join(tempDir("t3-boat-paths-"), "in.bin");
  writeFileSync(p, content);
  chmodSync(p, mode);
  return p;
};

describe("BoatApiProvider path classification", () => {
  test("home, ~, relative and /tmp paths are direct; anything else (and look-alikes) is staged", () => {
    for (const p of ["~", "~/.t3-sentinel/x", "/home/user", "/home/user/a/b", "rel/file.txt", "file", "/tmp", "/tmp/a", "/home/user/../user/x"]) {
      expect([p, isDirectTransferPath(p)]).toEqual([p, true]);
    }
    for (const p of ["/dev/shm/klav-sandbox.pkg", "/etc/t3/x", "/opt/x", "/home/username/x", "/tmpx/a", "/tmp/../etc/passwd", "/", "../etc/x", "//etc/x"]) {
      expect([p, isDirectTransferPath(p)]).toEqual([p, false]);
    }
    expect(absoluteRemotePath("rel/f")).toBe("/home/user/rel/f");
    expect(absoluteRemotePath("~/f")).toBe("/home/user/f");
    expect(absoluteRemotePath("/tmp/../etc//x")).toBe("/etc/x");
  });
});

describe("BoatApiProvider.upload: direct vs staged", () => {
  test("~/ path goes direct with the home expanded, no exec", async () => {
    const mock = fileApiMock();
    await providerFor(mock).upload(ID, localFile(), "~/.t3-sentinel/bundle.tar");
    expect(mock.uploadPaths).toEqual(["/home/user/.t3-sentinel/bundle.tar"]);
    expect(mock.uploaded.get("/home/user/.t3-sentinel/bundle.tar")).toBe("payload-1");
    expect(mock.commands).toEqual([]);
  });

  test("relative path goes direct unchanged (Boat resolves it against /home/user)", async () => {
    const mock = fileApiMock();
    await providerFor(mock).upload(ID, localFile(), "notes/a.txt");
    expect(mock.uploadPaths).toEqual(["notes/a.txt"]);
    expect(mock.commands).toEqual([]);
  });

  test("/tmp path goes direct", async () => {
    const mock = fileApiMock();
    await providerFor(mock).upload(ID, localFile(), "/tmp/klav-bin");
    expect(mock.uploadPaths).toEqual(["/tmp/klav-bin"]);
    expect(mock.commands).toEqual([]);
  });

  test("system path (/dev/shm, the failed Klav upload) is staged in /tmp and moved into place", async () => {
    const mock = fileApiMock();
    await providerFor(mock).upload(ID, localFile("pkg", 0o600), "/dev/shm/klav-sandbox.pkg");
    expect(mock.uploadPaths).toHaveLength(1);
    const staged = mock.uploadPaths[0]!;
    expect(staged).toMatch(/^\/tmp\/\.t3s-upload-[0-9a-f-]{36}$/);
    expect(mock.uploaded.get(staged)).toBe("pkg");
    expect(mock.commands).toHaveLength(1);
    expect(mock.commands[0]).toContain("/dev/shm/klav-sandbox.pkg");
    expect(mock.commands[0]).toContain(staged);
    expect(mock.commands[0]).toContain("chmod 600");
    // Every staged upload gets its own staging file (bake uploads run in parallel)
    await providerFor(mock).upload(ID, localFile(), "/opt/t3-smoke/f");
    expect(mock.uploadPaths[1]).not.toBe(staged);
    expect(mock.commands[1]).toContain("chmod 644");
  });

  test("move failure removes the staging file and names both paths in the error", async () => {
    const mock = fileApiMock({
      onExec: (c) => (c.includes("rm -f") && !c.includes("umask") ? { exitCode: 0 } : { exitCode: 1, stderr: "cannot write /etc/t3/x (as user or with sudo -n)" }),
    });
    const err = await providerFor(mock)
      .upload(ID, localFile(), "/etc/t3/x")
      .then(() => null, (e: Error) => e);
    const staged = mock.uploadPaths[0]!;
    expect(err?.message).toContain("upload to /etc/t3/x");
    expect(err?.message).toContain(`staged at ${staged}`);
    expect(err?.message).toContain("cannot write /etc/t3/x");
    expect(mock.commands).toHaveLength(2);
    expect(mock.commands[1]).toMatch(new RegExp(`^bash -lc '\\{ shred -u .*${staged.replace(/\./g, "\\.")}`));
  });

  test("an aborted caller signal still runs the staging cleanup", async () => {
    const ac = new AbortController();
    const mock = fileApiMock({
      onExec: (c) => {
        if (c.includes("umask")) {
          ac.abort();
          return { exitCode: 1, stderr: "killed" };
        }
        return { exitCode: 0 };
      },
    });
    await expect(providerFor(mock).upload(ID, localFile(), "/opt/x", { signal: ac.signal })).rejects.toThrow("upload to /opt/x");
    expect(mock.commands.at(-1)).toContain("rm -f");
  });

  test("direct upload errors include the target path", async () => {
    const mock = fileApiMock({ uploadUrlStatus: 500 });
    await expect(providerFor(mock).upload(ID, localFile(), "~/.t3-sentinel/x")).rejects.toThrow(
      /upload to ~\/\.t3-sentinel\/x failed: Boat API POST \/sandboxes\/bx_paths1\/files\/upload-url failed \(500 boom\)/,
    );
    expect(mock.commands).toEqual([]);
  });

  test("a direct path Boat still refuses with invalid_path is retried once through staging", async () => {
    const mock = fileApiMock({ refuse: (p) => p === "/home/user/linked/x" });
    await providerFor(mock).upload(ID, localFile(), "~/linked/x");
    expect(mock.uploadPaths[0]).toBe("/home/user/linked/x");
    expect(mock.uploadPaths[1]).toMatch(/^\/tmp\/\.t3s-upload-/);
    expect(mock.commands[0]).toContain("/home/user/linked/x");
  });

  test("staging upload refused too: error names the target and cleanup still runs", async () => {
    const mock = fileApiMock({ refuse: () => true });
    await expect(providerFor(mock).upload(ID, localFile(), "/srv/x")).rejects.toThrow(/upload to \/srv\/x \(staged at \/tmp\/\.t3s-upload-.*invalid_path/);
    expect(mock.commands).toHaveLength(1);
    expect(mock.commands[0]).toContain("rm -f");
  });
});

describe("BoatApiProvider.download: direct vs staged", () => {
  test("~/ path downloads direct, no exec", async () => {
    const mock = fileApiMock({ downloadBody: "cred" });
    const out = join(tempDir("t3-boat-dl-"), "out");
    await providerFor(mock).download(ID, "~/.codex/auth.json", out);
    expect(mock.downloadPaths).toEqual(["/home/user/.codex/auth.json"]);
    expect(readFileSync(out, "utf8")).toBe("cred");
    expect(mock.commands).toEqual([]);
  });

  test("system path is copied to /tmp with exec, downloaded, then the copy is removed", async () => {
    const mock = fileApiMock({ downloadBody: "sys" });
    const out = join(tempDir("t3-boat-dl-"), "out");
    await providerFor(mock).download(ID, "/etc/t3-smoke/f", out);
    const staged = mock.downloadPaths[0]!;
    expect(staged).toMatch(/^\/tmp\/\.t3s-download-[0-9a-f-]{36}$/);
    expect(mock.commands).toHaveLength(2);
    expect(mock.commands[0]).toContain("/etc/t3-smoke/f");
    expect(mock.commands[0]).toContain(staged);
    expect(mock.commands[1]).toMatch(new RegExp(`^bash -lc '\\{ shred -u .*${staged.replace(/\./g, "\\.")}`));
    expect(readFileSync(out, "utf8")).toBe("sys");
  });

  test("copy failure: error names the path and the staging file is still removed", async () => {
    const mock = fileApiMock({ onExec: (c) => (c.includes("umask") ? { exitCode: 1, stderr: "cannot read /etc/shadow" } : { exitCode: 0 }) });
    await expect(providerFor(mock).download(ID, "/etc/shadow", join(tempDir("t3-boat-dl-"), "o"))).rejects.toThrow(
      /download from \/etc\/shadow \(staged at \/tmp\/\.t3s-download-.*cannot read \/etc\/shadow/,
    );
    expect(mock.downloadPaths).toEqual([]);
    expect(mock.commands.at(-1)).toContain("rm -f");
  });

  test("direct download errors include the path", async () => {
    const mock = fileApiMock({ refuse: () => false });
    const fetch = mock.fetch;
    const failing = new BoatApiProvider({
      apiKey: "boat_secret",
      fetch: async (input, init) =>
        String(input).includes("download-url") ? Response.json({ code: "nope", message: "missing" }, { status: 404 }) : fetch(input, init),
    });
    await expect(failing.download(ID, "~/x", join(tempDir("t3-boat-dl-"), "o"))).rejects.toThrow(
      /download from ~\/x failed: .*\(404 nope\): missing/,
    );
  });
});

describe("staging scripts under real bash", () => {
  const bash = (script: string) => Bun.spawnSync(["bash", "-c", script], { stderr: "pipe", stdout: "pipe" });
  const tricky = () => join(tempDir("t3 stage's-"), "sub dir", "it's a file");

  test("upload: creates parent dirs, applies the mode to a new file, removes the staging file", () => {
    const staged = join(tempDir("t3-stage-"), "staged");
    writeFileSync(staged, "new-content");
    const dest = tricky();
    const r = bash(buildStagedUploadScript(staged, dest, "640"));
    expect(r.exitCode).toBe(0);
    expect(readFileSync(dest, "utf8")).toBe("new-content");
    expect((statSync(dest).mode & 0o777).toString(8)).toBe("640");
    // A new parent dir stays traversable (the 077 umask only applies to the file copy)
    expect((statSync(join(dest, "..")).mode & 0o777).toString(8)).toBe("755");
    expect(existsSync(staged)).toBe(false);
  });

  test("upload: an existing file keeps its mode and gets the new contents (like an scp overwrite)", () => {
    const staged = join(tempDir("t3-stage-"), "staged");
    writeFileSync(staged, "v2");
    const dest = join(tempDir("t3-dest-"), "keep");
    writeFileSync(dest, "v1");
    chmodSync(dest, 0o604);
    expect(bash(buildStagedUploadScript(staged, dest, "600")).exitCode).toBe(0);
    expect(readFileSync(dest, "utf8")).toBe("v2");
    expect((statSync(dest).mode & 0o777).toString(8)).toBe("604");
  });

  test("download: copies to a 0600 staging file; a missing source fails with its path", () => {
    const src = tricky().replace("it's a file", "src");
    Bun.spawnSync(["mkdir", "-p", join(src, "..")]);
    writeFileSync(src, "secret");
    chmodSync(src, 0o644);
    const staged = join(tempDir("t3-stage-"), "out");
    expect(bash(buildStagedDownloadScript(src, staged)).exitCode).toBe(0);
    expect(readFileSync(staged, "utf8")).toBe("secret");
    expect((statSync(staged).mode & 0o777).toString(8)).toBe("600");

    const missing = bash(buildStagedDownloadScript(join(tempDir("t3-stage-"), "nope"), join(tempDir("t3-stage-"), "o")));
    expect(missing.exitCode).not.toBe(0);
    expect(missing.stderr.toString()).toContain("nope");
  });

  test("rejects a non-octal mode", () => {
    expect(() => buildStagedUploadScript("/tmp/a", "/etc/b", "rwx")).toThrow("invalid file mode");
  });

  test("staging files are shredded, not just unlinked (/tmp on Boat VMs is on disk)", () => {
    expect(buildStagedUploadScript("/tmp/.t3s-upload-x", "/dev/shm/k.pkg", "600")).toContain(`shred -u "$s"`);
    expect(buildStagedDownloadScript("/opt/x", "/tmp/.t3s-download-x")).toContain(`shred -u "$t"`);
    const staged = tricky();
    Bun.spawnSync(["mkdir", "-p", join(staged, "..")]);
    writeFileSync(staged, "one-time-secret");
    const cleanup = stagingCleanupScript(staged);
    expect(cleanup).toContain("shred -u");
    expect(bash(cleanup).exitCode).toBe(0);
    expect(existsSync(staged)).toBe(false);
    // Already gone (or no shred and no rm rights): still never fails
    expect(bash(cleanup).exitCode).toBe(0);
  });
});
