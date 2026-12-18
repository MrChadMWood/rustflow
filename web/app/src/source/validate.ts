// Validate known fields strictly, ignore unknown ones (read model §6.5).
// Identity, references, instants, durations and envelope fields are checked
// for every record the reader accepts; a violation rejects the whole file.
import { SourceError } from "./source.ts";
import { READ_MAJOR, READ_SCHEMA, type ExportRoot } from "./types.ts";
import { isGeneration } from "./verify.ts";

const INSTANT = /^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{3}Z$/;
const SNAKE = /^[a-z][a-z0-9_]*$/;
const isObj = (v: unknown): v is Record<string, unknown> => !!v && typeof v === "object" && !Array.isArray(v);
const nativeId = (v: unknown) => typeof v === "string" && v.length > 0 && v.length <= 512;

function fail(where: string): never {
  throw new SourceError("MALFORMED", `Export record failed validation (${where}).`);
}

export function checkRef(v: unknown, where: string): void {
  if (!isObj(v) || typeof v.type !== "string" || !SNAKE.test(v.type)) fail(where + ": ref");
  if (v.type === "invocation") {
    if (!["deployment", "run", "revision", "task"].every(k => nativeId(v[k]))) fail(where + ": invocation ref");
  } else if (!nativeId(v.id) || (v.deployment !== undefined && !nativeId(v.deployment))) fail(where + ": ref id");
}

/** Generic structural checks driven by the read model's naming rules. */
export function checkRecord(v: unknown, where: string, expectType?: string, depth = 0): void {
  if (depth > 12) fail(where + ": nesting");
  if (!isObj(v)) fail(where);
  if (expectType && v.type !== expectType) fail(`${where}: expected ${expectType}`);
  for (const [k, x] of Object.entries(v)) {
    if (x === null || x === undefined) continue;
    if (k.endsWith("_at") && !(typeof x === "string" && INSTANT.test(x))) fail(`${where}.${k}: instant`);
    if (k.endsWith("_ms") && !(Number.isSafeInteger(x) && (x as number) >= 0)) fail(`${where}.${k}: duration`);
    if (k === "status" && !(typeof x === "string" && SNAKE.test(x))) fail(`${where}.status`);
    if (k === "links" && (!isObj(x))) fail(`${where}.links`);
    if (isObj(x) && typeof x.type === "string" && k !== "links" && k !== "runtime" && k !== "metadata") {
      if (x.type === "deployment" || x.id !== undefined || x.type === "invocation") checkRef(x, `${where}.${k}`);
    }
    if (isObj(x) && k !== "links") checkRecord(x, `${where}.${k}`, undefined, depth + 1);
    if (Array.isArray(x)) for (const item of x) if (isObj(item)) checkRecord(item, `${where}.${k}[]`, undefined, depth + 1);
  }
  if (depth === 0 && v.type !== undefined && !(typeof v.type === "string" && SNAKE.test(v.type))) fail(where + ".type");
}

/** The root pointer: refuse other majors with a clear message. */
export function checkRoot(body: unknown): { generation: string; root: ExportRoot } {
  if (!isObj(body)) fail("root");
  if (typeof body.schema !== "string" || !body.schema.startsWith("rustflow.read/")) {
    throw new SourceError("UNSUPPORTED", "This directory does not contain a rustflow.read export. Republish it with the current RustFlow version.");
  }
  if (body.schema !== READ_SCHEMA) {
    throw new SourceError("UNSUPPORTED", `This export uses ${body.schema}; this app reads rustflow.read/${READ_MAJOR}. Republish the export with this RustFlow version.`);
  }
  const d = body.data;
  if (body.kind !== "resource" || !isGeneration(body.generation) || !isObj(d) || d.type !== "export" || d.id !== body.generation
    || !isObj(d.format) || d.format.name !== "rustflow.read" || typeof d.format.version !== "string" || !new RegExp(`^${READ_MAJOR}\\.[0-9]+$`).test(d.format.version)
    || !isObj(d.cut) || !Array.isArray(d.cut.sources) || !isObj(d.coverage) || !isObj(d.collections) || !isObj(d.derived)
    || typeof d.captured_at !== "string" || !INSTANT.test(d.captured_at)) fail("root");
  for (const [name, listing] of Object.entries(d.collections)) {
    if (!SNAKE.test(name) || !isObj(listing) || !Number.isSafeInteger(listing.total) || (listing.total as number) < 0) fail(`root.collections.${name}`);
  }
  for (const [domain, code] of Object.entries(d.coverage)) if (typeof code !== "string" || !SNAKE.test(code)) fail(`root.coverage.${domain}`);
  checkRecord(d, "root");
  return { generation: body.generation, root: d as unknown as ExportRoot };
}
