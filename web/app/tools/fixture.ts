// Generate a schema-valid rustflow.read/1 fixture export.
//   node tools/fixture.ts demo  <out-dir>
//   node tools/fixture.ts large <out-dir> [--runs N] [--attempts-per-run N]
// Output is deterministic for a given profile and options.
import { demoSim, largeSim, LARGE } from "./sim.ts";
import { project } from "./project.ts";

const [profile, out, ...rest] = process.argv.slice(2);
if (!out || !["demo", "large"].includes(profile)) {
  console.error("usage: node tools/fixture.ts demo|large <out-dir> [--runs N] [--attempts-per-run N]");
  process.exit(2);
}
const flag = (name: string, dflt: number) => { const i = rest.indexOf(name); return i >= 0 ? Number(rest[i + 1]) : dflt; };
const t0 = Date.now();
const sim = profile === "demo" ? demoSim() : largeSim({ ...LARGE, runs: flag("--runs", LARGE.runs), attemptsPerRun: flag("--attempts-per-run", LARGE.attemptsPerRun) });
const result = profile === "demo" ? project(sim, out) : project(sim, out, { lean: true, pageRows: 500, relationRows: 500, shardRows: 1000 });
console.log(JSON.stringify({ profile, out, ...result, seconds: (Date.now() - t0) / 1000 }));
