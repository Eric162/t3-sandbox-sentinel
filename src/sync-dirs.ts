import { createHash } from "node:crypto";
import { existsSync, lstatSync, readdirSync, readFileSync } from "node:fs";
import { join, posix } from "node:path";
import type { BundleFile } from "./provision-bundle.ts";

export interface SyncDirConfig {
  /** Local directory on Sentinel host (e.g. `~/.claude/skills` or `/opt/skills`). */
  from: string;
  /** Remote directory inside every Boat VM (e.g. `~/.claude/skills`). */
  to: string;
}

/** Compact manifest persisted inside `state.json` on each `bake("base")` (never stores file bytes). */
export interface SyncedFilesManifest {
  rootHash: string;
  /** Remote path -> hex SHA-256 of the file contents baked into the snapshot. */
  files: Record<string, string>;
}

export interface LocalSyncEntry {
  localPath: string;
  remotePath: string;
  sha256: string;
  mode: string;
}

export interface LocalSyncSnapshot {
  manifest: SyncedFilesManifest;
  entries: Map<string, LocalSyncEntry>;
}

export interface SyncDiff {
  unchanged: boolean;
  /** Files added or modified since the snapshot's bake (empty when unchanged). */
  changed: BundleFile[];
  /** Remote paths present in the baked snapshot that were deleted locally. */
  removed: string[];
  totalFiles: number;
}

const IGNORED_NAMES = new Set([".git", "node_modules", ".DS_Store", "Thumbs.db"]);
const MAX_SYNC_FILE_BYTES = 2 * 1024 * 1024; // 2 MB cap per skill/config file

function normalizeRemoteDir(dir: string): string {
  return dir.replace(/\/+$/, "");
}

function sha256Hex(bytes: Uint8Array): string {
  return createHash("sha256").update(bytes).digest("hex");
}

function walkLocalDir(
  localRoot: string,
  remoteRoot: string,
  relPrefix: string,
  out: Map<string, LocalSyncEntry>,
): void {
  let items: string[];
  try {
    items = readdirSync(localRoot).sort();
  } catch {
    return;
  }
  for (const name of items) {
    if (IGNORED_NAMES.has(name)) continue;
    const full = join(localRoot, name);
    let st;
    try {
      st = lstatSync(full);
    } catch {
      continue;
    }
    if (st.isSymbolicLink()) continue; // never follow symlinks outside the configured dir
    const rel = relPrefix ? posix.join(relPrefix, name) : name;
    if (st.isDirectory()) {
      walkLocalDir(full, remoteRoot, rel, out);
    } else if (st.isFile() && st.size <= MAX_SYNC_FILE_BYTES) {
      const bytes = readFileSync(full);
      const remotePath = `${remoteRoot}/${rel}`;
      const mode = (st.mode & 0o777).toString(8).padStart(3, "0");
      out.set(remotePath, {
        localPath: full,
        remotePath,
        sha256: sha256Hex(bytes),
        mode,
      });
    }
  }
}

/**
 * Computes a deterministic SHA-256 manifest of all files across `syncDirs`.
 * Runs in a few milliseconds on typical skills/rules directories.
 */
export function scanSyncDirs(dirs: SyncDirConfig[]): LocalSyncSnapshot {
  const entries = new Map<string, LocalSyncEntry>();
  for (const dir of dirs) {
    if (!dir.from || !existsSync(dir.from)) continue;
    const remoteRoot = normalizeRemoteDir(dir.to);
    walkLocalDir(dir.from, remoteRoot, "", entries);
  }

  const sortedPaths = Array.from(entries.keys()).sort();
  const rootHasher = createHash("sha256");
  const files: Record<string, string> = {};
  for (const remotePath of sortedPaths) {
    const entry = entries.get(remotePath)!;
    files[remotePath] = entry.sha256;
    rootHasher.update(`${remotePath}\0${entry.sha256}\n`);
  }
  const rootHash = sortedPaths.length > 0 ? rootHasher.digest("hex") : "";
  return { manifest: { rootHash, files }, entries };
}

/**
 * Diffs the current host `syncDirs` against the manifest already baked into the golden snapshot.
 * - When `rootHash` matches: returns `{ unchanged: true, changed: [], removed: [] }` (0 bytes uploaded!).
 * - When files changed: returns only the added/modified `BundleFile`s + any deleted remote paths.
 */
export function diffSyncDirs(current: LocalSyncSnapshot, baked: SyncedFilesManifest | null | undefined): SyncDiff {
  const totalFiles = current.entries.size;
  if (baked && current.manifest.rootHash === baked.rootHash) {
    return { unchanged: true, changed: [], removed: [], totalFiles };
  }
  const bakedFiles = baked?.files ?? {};
  const changed: BundleFile[] = [];
  for (const [remotePath, entry] of current.entries) {
    if (bakedFiles[remotePath] !== entry.sha256) {
      changed.push({ source: entry.localPath, dest: remotePath, mode: entry.mode });
    }
  }
  const removed: string[] = [];
  for (const remotePath of Object.keys(bakedFiles)) {
    if (!current.entries.has(remotePath)) {
      removed.push(remotePath);
    }
  }
  return {
    unchanged: changed.length === 0 && removed.length === 0,
    changed,
    removed,
    totalFiles,
  };
}

function remoteShellPath(p: string): string {
  const quote = (s: string) => `'${s.replace(/'/g, `'\\''`)}'`;
  if (p === "~") return '"$HOME"';
  if (p.startsWith("~/")) return `"$HOME"/${quote(p.slice(2))}`;
  return quote(p);
}

/** Removes files that were present in the baked snapshot but have since been deleted on the host. */
export function buildRemoveSyncedFilesScript(removed: string[]): string {
  if (removed.length === 0) return "";
  return `rm -f ${removed.map(remoteShellPath).join(" ")}`;
}
