// Validate a static rustflow.read/1 export against schemas/read/1:
// every file reachable from catalog-v1.json is checked for size, SHA-256,
// generation binding and schema validity; unknown fields are allowed.
//   node tools/validate.ts <export-dir> [--strict-reachability]
import { readFileSync, readdirSync } from "node:fs";
import { createHash } from "node:crypto";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import Ajv2020 from "ajv/dist/2020.js";
import addFormats from "ajv-formats";

const here = dirname(fileURLToPath(import.meta.url));
export const SCHEMA_PATH = join(here, "../../../schemas/read/1/read-model.schema.json");

export function makeValidator() {
  // Node ESM loads the CommonJS class itself as the default export.
  const ajv = new (Ajv2020 as unknown as new (o: object) => import("ajv/dist/2020.js").default)({ allErrors: false, strict: true, strictRequired: false, allowUnionTypes: true });
  (addFormats as unknown as (a: unknown) => void)(ajv);
  for (const k of ["x-open", "x-known", "x-format-version"]) ajv.addKeyword(k);
  const schema = JSON.parse(readFileSync(SCHEMA_PATH, "utf8"));
  ajv.addSchema(schema);
  const at = (def: string) => ajv.getSchema(`urn:rustflow:read:1#/$defs/${def}`)!;
  return { any: ajv.getSchema("urn:rustflow:read:1")!, at, ajv };
}

type Ref = { path: string; sha256: string; size: number };
const isRef = (v: unknown): v is Ref => !!v && typeof v === "object" && typeof (v as Ref).path === "string" && typeof (v as Ref).sha256 === "string" && typeof (v as Ref).size === "number" && Object.keys(v as object).length === 3;

export function validateExport(dir: string) {
  const { any, at } = makeValidator();
  const errors: string[] = [];
  const rootBytes = readFileSync(join(dir, "catalog-v1.json"));
  const root = JSON.parse(rootBytes.toString());
  if (!at("root_file")(root)) errors.push("root: " + JSON.stringify(at("root_file").errors?.slice(0, 3)));
  const gen = root.generation;
  const seen = new Set<string>();
  const queue: Ref[] = [];
  const collect = (v: unknown) => {
    if (Array.isArray(v)) v.forEach(collect);
    else if (isRef(v)) { if (!seen.has(v.path)) { seen.add(v.path); queue.push(v); } }
    else if (v && typeof v === "object") Object.values(v).forEach(collect);
  };
  collect(root.data);
  const kinds: Record<string, number> = {};
  while (queue.length) {
    const ref = queue.pop()!;
    if (!ref.path.startsWith(`generations/${gen}/pages/`)) { errors.push(`foreign generation: ${ref.path}`); continue; }
    const bytes = readFileSync(join(dir, ref.path));
    if (bytes.length !== ref.size || createHash("sha256").update(bytes).digest("hex") !== ref.sha256) { errors.push(`integrity: ${ref.path}`); continue; }
    const body = JSON.parse(bytes.toString());
    if (body.generation !== gen) errors.push(`generation binding: ${ref.path}`);
    const v = at(body.kind === "page" ? "page_file" : body.kind === "derived" ? "derived_file" : "resource_file");
    if (!v(body) || !any(body)) errors.push(`${ref.path} (${body.kind}/${body.name ?? body.collection ?? body.relation ?? body.data?.type}): ${JSON.stringify((v.errors ?? any.errors)?.slice(0, 3))}`);
    const key = body.kind + ":" + (body.name ?? body.collection ?? body.relation ?? body.data?.type);
    kinds[key] = (kinds[key] ?? 0) + 1;
    collect(body);
    if (errors.length > 20) break;
  }
  const onDisk = readdirSync(join(dir, "generations", gen, "pages")).length;
  return { generation: gen, reachable: seen.size, onDisk, unreachable: onDisk - seen.size, kinds, errors };
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const dir = process.argv[2];
  const r = validateExport(dir);
  console.log(JSON.stringify(r, null, 1));
  const strict = process.argv.includes("--strict-reachability");
  process.exit(r.errors.length || (strict && r.unreachable) ? 1 : 0);
}
