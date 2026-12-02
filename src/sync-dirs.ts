import { createHash } from "node:crypto";
import { existsSync, lstatSync, readdirSync, readFileSync } from "node:fs";
import { join, posix } from "node:path";
import { remotePath, T3S_PLACE_FN, type BundleFile } from "./provision-bundle.ts";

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

export const SYNC_CACHE_DIR = "~/.t3-sentinel/sync-cache";
export const SYNC_CACHE_FILES_DIR = `${SYNC_CACHE_DIR}/files`;
export const SYNC_CACHE_MATERIALIZE_PATH = `${SYNC_CACHE_DIR}/materialize.sh`;
export const SYNC_CACHE_ROOT_HASH_PATH = `${SYNC_CACHE_DIR}/root-hash`;

/** Deterministic content-independent cache path for one synced remote file. */
export function syncCacheFilePath(remoteFilePath: string): string {
  const key = createHash("sha256").update(remoteFilePath, "utf8").digest("hex");
  return `${SYNC_CACHE_FILES_DIR}/${key}`;
}

/**
 * Self-contained restoration script stored inside the snapshot-safe cache. It forces the exact scanned
 * mode even when the destination already exists, so a snapshot exclusion restore is byte- and mode-exact.
 */
export function buildSyncCacheMaterializeScript(scan: LocalSyncSnapshot): string {
  const entries = Array.from(scan.entries.values()).sort((a, b) => a.remotePath.localeCompare(b.remotePath));
  return [
    "#!/usr/bin/env bash",
    "set -eu",
    T3S_PLACE_FN,
    ...entries.map(
      (entry) =>
        `t3s_place ${remotePath(syncCacheFilePath(entry.remotePath))} ${remotePath(entry.remotePath)} ${entry.mode} ${entry.mode}`,
    ),
    "",
  ].join("\n");
}

/** Cache copies for `entries` plus the two small control files needed to restore or verify the cache. */
export function buildSyncCacheFiles(scan: LocalSyncSnapshot, entries: LocalSyncEntry[] = Array.from(scan.entries.values())): BundleFile[] {
  const encode = (s: string) => new TextEncoder().encode(s);
  return [
    ...entries.map((entry) => ({
      source: entry.localPath,
      dest: syncCacheFilePath(entry.remotePath),
      mode: "600",
      forceMode: "600",
    })),
    { source: encode(buildSyncCacheMaterializeScript(scan)), dest: SYNC_CACHE_MATERIALIZE_PATH, mode: "700", forceMode: "700" },
    { source: encode(`${scan.manifest.rootHash}\n`), dest: SYNC_CACHE_ROOT_HASH_PATH, mode: "600", forceMode: "600" },
  ];
}

export function buildRemoveSyncCacheFilesScript(removed: string[]): string {
  if (removed.length === 0) return "";
  return `rm -f ${removed.map((p) => remotePath(syncCacheFilePath(p))).join(" ")}`;
}

/** Cheap restoration command used on boot/wake; missing caches are handled by the caller's upload fallback. */
export function buildSyncCacheMaterializeCommand(): string {
  return `[ -x ~/.t3-sentinel/sync-cache/materialize.sh ] && ~/.t3-sentinel/sync-cache/materialize.sh`;
}

export const SYNC_CACHE_VALIDATE_OK = "T3S_SYNC_CACHE_OK";
export const SYNC_CACHE_VALIDATE_MISSING = "T3S_SYNC_CACHE_MISSING";
export const SYNC_CACHE_VALIDATE_FAILED = "T3S_SYNC_CACHE_FAILED";
export type SyncCacheValidation = "ok" | "missing" | "failed";

/**
 * Verifies the cache marker, runs the restorer when it matches `expectedRootHash`, and prints one marker.
 * A matching cache whose files are incomplete reports `failed` so the caller can refresh the whole cache.
 */
export function buildValidateSyncCacheScript(expectedRootHash: string): string {
  return [
    `expected=${shellQuote(expectedRootHash)}`,
    `actual="$(cat ${remotePath(SYNC_CACHE_ROOT_HASH_PATH)} 2>/dev/null || true)"`,
    `if [ -f ${remotePath(SYNC_CACHE_ROOT_HASH_PATH)} ] && [ -x ${remotePath(SYNC_CACHE_MATERIALIZE_PATH)} ] && [ "$actual" = "$expected" ]; then`,
    `  if ${remotePath(SYNC_CACHE_MATERIALIZE_PATH)}; then`,
    `    echo ${SYNC_CACHE_VALIDATE_OK}`,
    "  else",
    `    echo ${SYNC_CACHE_VALIDATE_FAILED}`,
    "  fi",
    "else",
    `  echo ${SYNC_CACHE_VALIDATE_MISSING}`,
    "fi",
  ].join("\n");
}

export function parseSyncCacheValidation(stdout: string): SyncCacheValidation {
  const lines = stdout.trim().split(/\r?\n/).map((line) => line.trim());
  if (lines.includes(SYNC_CACHE_VALIDATE_OK)) return "ok";
  if (lines.includes(SYNC_CACHE_VALIDATE_MISSING)) return "missing";
  return "failed";
}

function remoteShellPath(p: string): string {
  const quote = (s: string) => `'${s.replace(/'/g, `'\\''`)}'`;
  if (p === "~") return '"$HOME"';
  if (p.startsWith("~/")) return `"$HOME"/${quote(p.slice(2))}`;
  return quote(p);
}

function shellQuote(s: string): string {
  return `'${s.replace(/'/g, `'\\''`)}'`;
}

/** Removes files that were present in the baked snapshot but have since been deleted on the host. */
export function buildRemoveSyncedFilesScript(removed: string[]): string {
  if (removed.length === 0) return "";
  return `rm -f ${removed.map(remoteShellPath).join(" ")}`;
}
