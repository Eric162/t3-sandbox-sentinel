import { readFileSync } from "node:fs";
import { join } from "node:path";

/**
 * `scripts/watchdog.mjs` runs inside the VM and cannot be imported (it starts its loop on load). Tests
 * lift its top-level declarations out of the source and run them, so they test the script itself.
 */
export const WATCHDOG_SCRIPT = readFileSync(join(import.meta.dir, "..", "..", "scripts", "watchdog.mjs"), "utf8");

/** The source of a top-level `function` or single-line `const` declaration in the script. */
export function watchdogDeclaration(name: string): string {
  const fn = WATCHDOG_SCRIPT.search(new RegExp(`^(async )?function ${name}\\(`, "m"));
  if (fn >= 0) {
    let depth = 0;
    for (let i = WATCHDOG_SCRIPT.indexOf("{", fn); i < WATCHDOG_SCRIPT.length; i++) {
      if (WATCHDOG_SCRIPT[i] === "{") depth++;
      else if (WATCHDOG_SCRIPT[i] === "}" && --depth === 0) return WATCHDOG_SCRIPT.slice(fn, i + 1);
    }
  }
  const line = WATCHDOG_SCRIPT.match(new RegExp(`^const ${name} = .*;$`, "m"));
  if (!line) throw new Error(`watchdog.mjs declares no ${name}`);
  return line[0];
}

/** Runs the named declarations (in order) with `deps` as free variables and returns them by name. */
export function loadWatchdogDeclarations<T>(names: string[], deps: Record<string, unknown> = {}): T {
  const source = `${names.map(watchdogDeclaration).join("\n")}\nreturn { ${names.join(", ")} };`;
  return new Function(...Object.keys(deps), source)(...Object.values(deps)) as T;
}
