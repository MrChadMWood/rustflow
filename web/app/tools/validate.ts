// Validate a static rustflow.read/2 export against schemas/read/2:
// every pack reachable from catalog-v1.json is decompressed and checked for
// size, SHA-256 and generation binding, every body it holds is validated
// against the schema (unknown fields allowed), and every cursor must name a
// body its pack holds.
//   node tools/validate.ts <export-dir> [--strict-reachability]
import { readFileSync, readdirSync } from "node:fs";
import { createHash } from "node:crypto";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import { gunzipSync } from "node:zlib";
import Ajv2020 from "ajv/dist/2020.js";
import addFormats from "ajv-formats";

const here = dirname(fileURLToPath(import.meta.url));
export const SCHEMA_PATH = join(here, "../../../schemas/read/2/read-model.schema.json");
const MAX_PACK_BYTES = 2 * 1024 * 1024;
const MAX_BODY_BYTES = 512 * 1024;

export function makeValidator() {
  // Node ESM loads the CommonJS class itself as the default export.
  const ajv = new (Ajv2020 as unknown as new (o: object) => import("ajv/dist/2020.js").default)({ allErrors: false, strict: true, strictRequired: false, allowUnionTypes: true });
  (addFormats as unknown as (a: unknown) => void)(ajv);
  for (const k of ["x-open", "x-known", "x-format-version"]) ajv.addKeyword(k);
  const schema = JSON.parse(readFileSync(SCHEMA_PATH, "utf8"));
  ajv.addSchema(schema);
  const at = (def: string) => ajv.getSchema(`urn:rustflow:read:2#/$defs/${def}`)!;
  return { any: ajv.getSchema("urn:rustflow:read:2")!, at, ajv };
}

type Abs = { pack: string; size: number; body: number };
const isObj = (v: unknown): v is Record<string, unknown> => !!v && typeof v === "object" && !Array.isArray(v);
const isAbs = (v: unknown): v is Abs => isObj(v) && Object.keys(v).length === 3 && typeof v.pack === "string" && typeof v.size === "number" && typeof v.body === "number";
const isSame = (v: unknown): v is { body: number } => isObj(v) && Object.keys(v).length === 1 && typeof v.body === "number";

export function validateExport(dir: string) {
  const { any, at } = makeValidator();
  const errors: string[] = [];
  const rootBytes = readFileSync(join(dir, "catalog-v1.json"));
  const root = JSON.parse(rootBytes.toString());
  if (!at("root_file")(root)) errors.push("root: " + JSON.stringify(at("root_file").errors?.slice(0, 3)));
  const gen = root.generation;
  const packs = new Map<string, { size: number; bodies: number | null }>();
  const queue: string[] = [];
  const pending: Abs[] = [];
  const kinds: Record<string, number> = {};
  let stored = 0, raw = 0, bodies = 0;
  // Collect cursors of a body; same-pack cursors are checked against `own`.
  const collect = (v: unknown, own: { pack: string; count: number } | null, where: string) => {
    if (Array.isArray(v)) v.forEach(x => collect(x, own, where));
    else if (isAbs(v)) {
      pending.push(v);
      const known = packs.get(v.pack);
      if (!known) { packs.set(v.pack, { size: v.size, bodies: null }); queue.push(v.pack); }
      else if (known.size !== v.size) errors.push(`${where}: cursor size ${v.size} differs for pack ${v.pack}`);
    } else if (isSame(v)) {
      if (!own) errors.push(`${where}: same-pack cursor outside a pack`);
      else if (v.body >= own.count) errors.push(`${where}: same-pack cursor ${v.body} beyond ${own.count} bodies`);
    } else if (isObj(v)) Object.values(v).forEach(x => collect(x, own, where));
  };
  collect(root.data, null, "root");
  while (queue.length && errors.length <= 20) {
    const sha = queue.pop()!;
    const want = packs.get(sha)!;
    const path = join(dir, "generations", gen, "packs", `${sha}.json.gz`);
    let stor: Buffer, bytes: Buffer;
    try {
      stor = readFileSync(path);
      bytes = gunzipSync(stor, { maxOutputLength: MAX_PACK_BYTES });
    } catch {
      errors.push(`unreadable pack: ${sha}`);
      continue;
    }
    stored += stor.length; raw += bytes.length;
    if (bytes.length !== want.size || createHash("sha256").update(bytes).digest("hex") !== sha) { errors.push(`integrity: ${sha}`); continue; }
    const pack = JSON.parse(bytes.toString());
    if (!at("pack_file")(pack)) { errors.push(`pack ${sha}: ${JSON.stringify(at("pack_file").errors?.slice(0, 3))}`); continue; }
    if (pack.generation !== gen) errors.push(`generation binding: ${sha}`);
    want.bodies = pack.bodies.length;
    pack.bodies.forEach((body: Record<string, unknown> & { kind: string; data?: { type?: string } }, i: number) => {
      bodies++;
      const where = `${sha}#${i}`;
      if (Buffer.byteLength(JSON.stringify(body)) > MAX_BODY_BYTES) errors.push(`${where}: body exceeds ${MAX_BODY_BYTES} bytes`);
      if (body.generation !== gen) errors.push(`generation binding: ${where}`);
      const v = at(body.kind === "page" ? "page_file" : body.kind === "derived" ? "derived_file" : "resource_file");
      if (!v(body) || !any(body)) errors.push(`${where} (${body.kind}/${body.name ?? body.collection ?? body.relation ?? body.data?.type}): ${JSON.stringify((v.errors ?? any.errors)?.slice(0, 3))}`);
      const key = body.kind + ":" + (body.name ?? body.collection ?? body.relation ?? body.data?.type);
      kinds[key] = (kinds[key] ?? 0) + 1;
      collect(body, { pack: sha, count: pack.bodies.length }, where);
    });
  }
  for (const c of pending) {
    const p = packs.get(c.pack);
    if (p?.bodies != null && c.body >= p.bodies) errors.push(`cursor ${c.pack}#${c.body} beyond ${p.bodies} bodies`);
  }
  const onDisk = readdirSync(join(dir, "generations", gen, "packs")).length;
  return { generation: gen, reachable: packs.size, onDisk, unreachable: onDisk - packs.size, bodies, storedBytes: stored, rawBytes: raw, kinds, errors };
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const dir = process.argv[2];
  const r = validateExport(dir);
  console.log(JSON.stringify(r, null, 1));
  const strict = process.argv.includes("--strict-reachability");
  process.exit(r.errors.length || (strict && r.unreachable) ? 1 : 0);
}
