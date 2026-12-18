// Reproducibility check for the committed bundle: rebuild into a temporary
// directory with the locked toolchain and require byte-identical files.
// Run after `npm ci` (which verifies every package against the lockfile's
// integrity hashes). Exit 1 on any difference.
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdtempSync, readdirSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const app = join(dirname(fileURLToPath(import.meta.url)), "..");
const committed = join(app, "dist");
const out = mkdtempSync(join(tmpdir(), "rustflow-web-app-dist-"));
const sha = (p: string) => createHash("sha256").update(readFileSync(p)).digest("hex");
try {
  execFileSync(join(app, "node_modules/.bin/vite"), ["build", "--outDir", out, "--emptyOutDir", "--logLevel", "warn"], { cwd: app, stdio: "inherit" });
  const a = readdirSync(committed).sort(), b = readdirSync(out).sort();
  const problems: string[] = [];
  if (JSON.stringify(a) !== JSON.stringify(b)) problems.push(`file sets differ: committed ${a.join(",")} vs rebuilt ${b.join(",")}`);
  for (const f of a.filter(x => b.includes(x))) {
    const x = sha(join(committed, f)), y = sha(join(out, f));
    console.log(`${x}  dist/${f}${x === y ? "" : `  (rebuilt ${y})`}`);
    if (x !== y) problems.push(`dist/${f} differs from a clean rebuild`);
  }
  if (problems.length) {
    console.error(problems.join("\n") + "\nRebuild with `npm ci && npm run build` and commit web/app/dist.");
    process.exit(1);
  }
  console.log("PASS dist/ is byte-identical to a clean rebuild");
} finally {
  rmSync(out, { recursive: true, force: true });
}
