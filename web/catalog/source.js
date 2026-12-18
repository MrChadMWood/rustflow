// Static GET adapter. Root is trusted as the publisher's pointer, not a signature.
const FORMAT = "rustflow.static-catalog/1";
const LIMIT = 65536;
const KINDS = ["asset", "run", "observed"];
const READ_SCHEMA_MAJOR = "rustflow.read/1";
const generation = s => typeof s === "string" && s.length > 0 && s.length <= 48 && !/[^a-z0-9-]/.test(s);
export const entityId = s => typeof s === "string" && s.length > 0 && s.length <= 160 && !/[^a-zA-Z0-9_.:/-]/.test(s);
const text = s => typeof s === "string" && s.trim().length > 0 && s.length <= 2048;
const uint = n => Number.isSafeInteger(n) && n >= 0;
const nullable = (test, v) => v === null || test(v);
const list = (v, max, test) => Array.isArray(v) && v.length <= max && v.every(test);
const shape = (v, ...keys) => v !== null && typeof v === "object" && !Array.isArray(v)
    && Object.keys(v).length === keys.length && keys.every(k => Object.hasOwn(v, k));
const hex = s => s.length === 64 && !/[^0-9a-f]/.test(s);
const digest = s => typeof s === "string" && s.startsWith("sha256:") && hex(s.slice(7));
const decimal = s => typeof s === "string" && s.length > 0 && s.length <= 20
    && !/[^0-9]/.test(s) && (s === "0" || s[0] !== "0") && (s.length < 20 || s <= "18446744073709551615");
const nativeKey = s => typeof s === "string" && s.length > 0 && s.length <= 128 && !/[^a-zA-Z0-9_.:-]/.test(s);
const invocationId = v => shape(v, "run", "revision", "task") && Object.values(v).every(nativeKey);
const positiveI64 = s => decimal(s) && s !== "0" && s.length <= 19
    && (s.length < 19 || s <= "9223372036854775807");
const nonnegativeI64 = s => s === "0" || positiveI64(s);
const cmpDecimal = (a, b) => a.length - b.length || (a < b ? -1 : a > b ? 1 : 0);
const contentRef = (s, domain) => typeof s === "string" && s.startsWith(`${domain}:`)
    && digest(s.slice(domain.length + 1));
async function sha256(bytes) {
    const hash = new Uint8Array(await crypto.subtle.digest("SHA-256", bytes));
    return Array.from(hash, b => b.toString(16).padStart(2, "0")).join("");
}
const receipt = v => shape(v, "intent_id", "record_id", "committed_sequence")
    && entityId(v.intent_id) && entityId(v.record_id) && decimal(v.committed_sequence);
const check = (ok, message = "Invalid catalog data") => { if (!ok) throw new Error(message); };

const transformPin = p => shape(p, "target", "occurrence", "payload_digest", "receipt")
    && typeof p.target === "string" && p.target.startsWith("ol:") && digest(p.target.slice(3))
    && digest(p.occurrence) && digest(p.payload_digest) && receipt(p.receipt);

function observedTransform(detail, cut) {
    const v = detail.transform;
    const bounded = (s, max) => typeof s === "string" && s.trim().length > 0 && new TextEncoder().encode(s).length <= max;
    const kind = s => ["DIRECT", "INDIRECT"].includes(s);
    const field = s => bounded(s, 256);
    if (!shape(v, "as_of_cut", "pin", "body") || v.as_of_cut !== cut.as_of_cut
        || !transformPin(v.pin) || canonical(v.pin) !== canonical(cut.transform)) return false;
    const b = v.body;
    return shape(b, "event_time", "sql", "before", "after", "edges", "merge")
        && bounded(b.event_time, 64) && shape(b.sql, "query", "dialect")
        && bounded(b.sql.query, 4096) && nullable(s => bounded(s, 128), b.sql.dialect)
        && field(b.before) && field(b.after)
        && detail.lineage.some(edge => edge.evidence_id === v.pin.occurrence && edge.at === b.event_time
            && edge.confidence === "reported")
        && list(b.edges, 32, edge => shape(edge, "from", "to_field", "relation", "evidence", "subtypes")
            && Array.isArray(edge.from) && edge.from.length === 4 && bounded(edge.from[0], 16)
            && field(edge.from[1]) && field(edge.from[2]) && nullable(field, edge.from[3]) && nullable(field, edge.to_field)
            && ["DIRECT", "INDIRECT", "DIRECT_AND_INDIRECT", "UNSPECIFIED"].includes(edge.relation)
            && ["EXPLICIT_LINEAGE", "COLUMN_LINEAGE"].includes(edge.evidence)
            && list(edge.subtypes, 16, pair => Array.isArray(pair) && pair.length === 2
                && kind(pair[0]) && [pair[0], "DIRECT_AND_INDIRECT"].includes(edge.relation) && bounded(pair[1], 64)))
        && b.edges.length > 0
        && nullable(m => shape(m, "operation", "match_predicate", "capture_method", "branches")
            && m.operation === "MERGE" && bounded(m.match_predicate, 1024)
            && ["declared", "parsed", "observed"].includes(m.capture_method)
            && list(m.branches, 8, branch => shape(branch, "when", "action", "predicate", "assignments")
                && field(branch.when) && field(branch.action) && nullable(s => bounded(s, 1024), branch.predicate)
                && list(branch.assignments, 16, pair => Array.isArray(pair) && pair.length === 2
                    && field(pair[0]) && bounded(pair[1], 1024))) && m.branches.length > 0, b.merge);
}

function reference(v, gen, directory, cap) {
    const prefix = `generations/${gen}/${directory}/`;
    return shape(v, "path", "sha256", "size") && typeof v.path === "string" && v.path.startsWith(prefix)
        && typeof v.sha256 === "string" && hex(v.sha256) && v.path === `${prefix}${v.sha256}.json`
        && uint(v.size) && v.size > 0 && v.size <= cap;
}

function archivePin(v, prefix, suffix, cap) {
    return shape(v, "path", "sha256", "size") && digest(v.sha256)
        && v.path === `${prefix}${v.sha256.slice(7)}${suffix}`
        && uint(v.size) && v.size > 0 && v.size <= cap;
}

async function readJson(url, ref = null) {
    const cap = ref?.size ?? LIMIT;
    const response = await fetch(url, {
        method: "GET", mode: "same-origin", credentials: "omit", redirect: "error",
        cache: ref ? "default" : "no-store", signal: AbortSignal.timeout(10000),
    });
    check(response.status === 200 && response.body, "Catalog file unavailable");
    const buffer = new Uint8Array(cap);
    let used = 0;
    const stream = response.body.getReader();
    try {
        for (;;) {
            const {done, value} = await stream.read();
            if (done) break;
            check(value.length <= cap - used, "Catalog file exceeds byte limit");
            buffer.set(value, used);
            used += value.length;
        }
    } catch (err) {
        void stream.cancel().catch(() => {});
        throw err;
    } finally {
        stream.releaseLock();
    }
    const bytes = buffer.subarray(0, used);
    if (ref) {
        check(used === ref.size, "Catalog file size mismatch");
        check(await sha256(bytes) === ref.sha256, "Catalog file digest mismatch");
    }
    return JSON.parse(new TextDecoder("utf-8", {fatal: true}).decode(bytes));
}

async function verifyArchiveManifest(root, base, ref) {
    check(reference(ref, root.generation, "manifests", LIMIT));
    const manifest = await readJson(new URL(ref.path, base), ref);
    check(shape(manifest, "format", "batch_id", "namespace", "reserved_incarnation", "member_ids", "parquet")
        && manifest.format === "rustflow.native-outcome-batch.v1" && digest(manifest.batch_id)
        && manifest.namespace === root.native.workspace && nativeKey(manifest.reserved_incarnation)
        && archivePin(manifest.parquet, "outcomes-", ".parquet", 1024 * 1024)
        && list(manifest.member_ids, 256, nativeKey) && manifest.member_ids.length > 0
        && manifest.member_ids.every((id, index, ids) => index === 0 || ids[index - 1] < id));
    return manifest;
}

async function suppliedInputs(asset, root, base) {
    const v = asset.supplied_inputs;
    const edge = e => shape(e, "consumer", "consumer_attempt", "consumer_commit", "input",
        "upstream", "upstream_attempt", "upstream_commit", "upstream_outcome")
        && nativeKey(e.consumer) && nativeKey(e.consumer_attempt) && nativeKey(e.consumer_commit)
        && nativeKey(e.input) && nativeKey(e.upstream) && nativeKey(e.upstream_attempt)
        && nativeKey(e.upstream_commit) && digest(e.upstream_outcome);
    if (!(root.mode === "export" && root.native.cut_kind === "selected-native-sha256"
        && !root.packed_layout && root.observation === null
        && (root.archives.length === 0 || (root.coverage.archive === "partial"
            && root.coverage.archive_watermark === null
            && list(root.archives, 8, ref => reference(ref, root.generation, "manifests", LIMIT))))
        && shape(v, "run", "revision", "materialization", "commit", "edges")
        && v.run === "local-materialization-v1" && digest(v.revision)
        && root.indexes.run.length === 1 && root.indexes.run[0].first === v.run
        && root.indexes.run[0].last === v.run
        && root.indexes.asset.length === 1 && root.indexes.asset[0].first === asset.id
        && root.indexes.asset[0].last === asset.id
        && contentRef(v.materialization, "materialization") && nativeKey(v.commit)
        && list(v.edges, 2, edge) && v.edges.length === 2
        && asset.source_url === null && asset.lineage === null && asset.partitions?.length === 1
        && asset.partitions[0].key === "unpartitioned" && asset.partitions[0].version === v.materialization
        && asset.partitions[0].schema === null && asset.partitions[0].checks === null)) return false;
    const [first, second] = v.edges;
    if (!(first.consumer === second.upstream && first.consumer_attempt === second.upstream_attempt
        && first.consumer_commit === second.upstream_commit && second.consumer_commit === v.commit
        && new Set([first.upstream, first.consumer, second.consumer]).size === 3
        && new Set([first.upstream_attempt, first.consumer_attempt, second.consumer_attempt]).size === 3
        && new Set([first.upstream_commit, first.consumer_commit, second.consumer_commit]).size === 3)) return false;
    if (!root.archives.length) return true;
    const members = new Set();
    let previous = "";
    for (const ref of root.archives) {
        const manifest = await verifyArchiveManifest(root, base, ref);
        if (manifest.batch_id <= previous) return false;
        previous = manifest.batch_id;
        for (const id of manifest.member_ids) {
            if (members.has(id)) return false;
            members.add(id);
        }
        if (members.size > 64) return false;
    }
    return members.has(v.commit);
}

async function linkedNamedAncestry(run, cut) {
    const v = run.ordinary_ancestry;
    const parent = v.parent;
    const key = s => nativeKey(s) && s.length <= 64 && /^[A-Za-z_][A-Za-z0-9_]*$/.test(s);
    const localReceipt = r => nativeKey(r.attempt) && nativeKey(r.commit)
        && r.commit === `local:${r.attempt}` && digest(r.outcome);
    const sameDeployment = (a, b) => shape(a, "namespace", "incarnation")
        && a.namespace === b.namespace && a.incarnation === b.incarnation;
    const parentReceipt = r => shape(r, "invocation", "deployment", "attempt", "epoch", "commit", "outcome")
        && invocationId(r.invocation) && r.invocation.run === run.id && r.invocation.revision === parent.revision
        && key(r.invocation.task) && sameDeployment(r.deployment, parent.deployment)
        && r.epoch === 1 && localReceipt(r);
    if (!(shape(parent, "deployment", "revision", "nodes", "original_failure")
        && shape(parent.deployment, "namespace", "incarnation")
        && parent.deployment.namespace === v.deployment.namespace && nativeKey(parent.deployment.incarnation)
        && parent.deployment.incarnation !== v.deployment.incarnation
        && digest(parent.revision) && parent.revision !== v.root.revision
        && list(parent.nodes, 1, parentReceipt) && parent.nodes.length === 1
        && parentReceipt(parent.original_failure) && parent.original_failure.invocation.task === v.root.task
        && Array.isArray(v.nodes) && v.nodes.length === 1
        && Array.isArray(v.edges) && v.edges.length === 1 && run.attempts.length === 1)) return false;
    const [target] = v.nodes;
    const [producer] = parent.nodes;
    const [edge] = v.edges;
    const [attempt] = run.attempts;
    if (!(shape(target, "task", "attempt", "commit", "outcome", "control_only", "deployment")
        && target.task === v.root.task && localReceipt(target)
        && sameDeployment(target.deployment, v.deployment) && list(target.control_only, 0, nativeKey)
        && attempt.id === target.attempt && attempt.status === `accepted success (task ${target.task})`
        && new Set([target.attempt, producer.attempt, parent.original_failure.attempt]).size === 3
        && shape(edge, "consumer", "input", "upstream", "upstream_scope", "upstream_slot")
        && edge.consumer === target.task && edge.upstream === producer.invocation.task && edge.upstream !== edge.consumer
        && edge.upstream_scope === "retained-parent" && key(edge.input) && key(edge.upstream_slot)
        && edge.upstream_slot !== "result")) return false;
    const receipts = [[v.root.revision, target.task, target.commit, target.outcome, "Succeeded"]];
    // Both publishers seal the same typed receipt tuple, under distinct
    // domains. The trusted head must match one of those exact native cuts.
    const selections = ["sqlite", "postgres"].map(backend =>
        [`rustflow.${backend}-accepted-catalog/1`, v.deployment, run, receipts, [], []]);
    const cuts = await Promise.all(selections.map(selection => sha256(new TextEncoder().encode(canonical(selection)))));
    return cuts.includes(cut);
}

async function linkedCaptureAncestry(run, cut) {
    const v = run.ordinary_ancestry;
    const parent = v.parent;
    const capture = parent.capture;
    const key = s => nativeKey(s) && /^[A-Za-z_][A-Za-z0-9_]{0,63}$/.test(s);
    const sameDeployment = (a, b) => shape(a, "namespace", "incarnation")
        && a.namespace === b.namespace && a.incarnation === b.incarnation;
    if (!(shape(parent, "deployment", "revision", "nodes", "capture")
        && shape(parent.deployment, "namespace", "incarnation")
        && entityId(parent.deployment.namespace) && parent.deployment.namespace !== v.deployment.namespace
        && nativeKey(parent.deployment.incarnation)
        && digest(parent.revision) && parent.revision !== v.root.revision
        && Array.isArray(parent.nodes) && parent.nodes.length === 1
        && shape(capture, "alias", "source", "cursor_revision", "next_cursor", "window", "schema",
            "asset", "binding", "coordinate", "materialization", "blob_digest")
        && key(capture.alias) && capture.source === "sample-orders-v1"
        && positiveI64(capture.cursor_revision)
        && [capture.next_cursor, capture.window, capture.schema, capture.blob_digest].every(digest)
        && contentRef(capture.asset, "landing") && contentRef(capture.binding, "asset_binding")
        && contentRef(capture.coordinate, "asset_coordinate")
        && contentRef(capture.materialization, "materialization"))) return false;
    const [producer] = parent.nodes;
    const sourceRun = `ordinary-orders-capture-v1:${BigInt(capture.cursor_revision) - 1n}`;
    if (!(shape(producer, "invocation", "deployment", "attempt", "epoch", "commit", "outcome")
        && invocationId(producer.invocation) && producer.invocation.run === sourceRun
        && producer.invocation.task === "extract-orders" && digest(producer.invocation.revision)
        && sameDeployment(producer.deployment, parent.deployment)
        && producer.epoch === 1 && nativeKey(producer.attempt)
        && producer.commit === `${sourceRun}:accepted` && digest(producer.outcome)
        && list(v.nodes, 64, n => shape(n, "task", "attempt", "commit", "outcome", "control_only", "deployment",
            ...(n != null && Object.hasOwn(n, "retained_control_only") ? ["retained_control_only"] : []))
            && key(n.task) && n.task !== capture.alias && nativeKey(n.attempt)
            && n.commit === `local:${n.attempt}` && digest(n.outcome)
            && list(n.control_only, 64, k => key(k) && k !== capture.alias && k !== n.task)
            && (!Object.hasOwn(n, "retained_control_only") || (Array.isArray(n.retained_control_only)
                && n.retained_control_only.length === 1 && n.retained_control_only[0] === capture.alias))
            && sameDeployment(n.deployment, v.deployment))
        && v.nodes[0]?.task === v.root.task
        && list(v.edges, 512, e => shape(e, "consumer", "input", "upstream", "upstream_scope")
            && [e.consumer, e.input, e.upstream].every(key))
        && run.attempts.length === v.nodes.length)) return false;
    const nodes = new Map(v.nodes.map(n => [n.task, n]));
    const inputs = new Map(v.nodes.map(n => [n.task, new Map()]));
    if (nodes.size !== v.nodes.length || new Set(v.nodes.map(n => n.attempt)).size !== nodes.size) return false;
    for (const e of v.edges) {
        const bindings = inputs.get(e.consumer);
        if (!bindings || bindings.has(e.input) || nodes.get(e.consumer).control_only.includes(e.upstream)
            || nodes.get(e.consumer).retained_control_only?.includes(e.upstream)
            || !(e.upstream_scope === "retained-parent" ? e.upstream === capture.alias
                : e.upstream_scope === "target" && nodes.has(e.upstream))) return false;
        bindings.set(e.input, e.upstream);
    }
    const retained = v.retained_upstream;
    if (Object.hasOwn(v, "retained_upstream") && !(shape(retained, "root", "input")
        && shape(retained.root, "path", "sha256", "size")
        && typeof retained.root.path === "string"
        && /^generations\/native-[0-9a-f]{32}\/root\.json$/.test(retained.root.path)
        && digest(retained.root.sha256) && uint(retained.root.size)
        && retained.root.size > 0 && retained.root.size <= LIMIT
        && key(retained.input)
        && v.edges.some(e => e.consumer === v.root.task && e.input === retained.input
            && e.upstream_scope === "target"))) return false;
    const visited = new Set();
    const pending = new Set();
    function visit(task) {
        if (pending.has(task)) return false;
        if (visited.has(task)) return true;
        pending.add(task);
        if (task !== capture.alias && !Array.from(inputs.get(task).values()).every(visit)) return false;
        pending.delete(task);
        visited.add(task);
        return true;
    }
    if (!(visit(v.root.task) && visited.has(capture.alias) && visited.size === nodes.size + 1)) return false;
    const sorted = [...v.nodes].sort((a, b) => a.task < b.task ? -1 : 1);
    if (!sorted.every((n, i) => run.attempts[i].id === n.attempt
        && run.attempts[i].status === `accepted success (task ${n.task})`)) return false;
    const materialization = await sha256(new TextEncoder().encode(
        `rustflow/native-materialization/v1\0${parent.deployment.namespace}\0${producer.commit}\0${capture.coordinate}`));
    if (capture.materialization !== `materialization:sha256:${materialization}`) return false;
    const receipts = sorted.map(n => [v.root.revision, n.task, n.commit, n.outcome, "Succeeded"]);
    const selection = ["rustflow.sqlite-accepted-catalog/1", v.deployment, run, receipts, [], []];
    return await sha256(new TextEncoder().encode(canonical(selection))) === cut;
}

async function ordinaryAncestry(run, root) {
    const v = run.ordinary_ancestry;
    const {native, indexes} = root;
    const fields = ["deployment", "root", "nodes", "edges"];
    const passive = v != null && Object.hasOwn(v, "receipt_origin");
    const linked = v != null && Object.hasOwn(v, "parent");
    const inactiveLinked = v != null && Object.hasOwn(v, "inactive_linked");
    const inactivePlaced = v != null && Object.hasOwn(v, "inactive_placed_named");
    const retainedUpstream = v != null && Object.hasOwn(v, "retained_upstream");
    if (passive) fields.push("receipt_origin");
    if (linked) fields.push("parent");
    if (inactiveLinked) fields.push("inactive_linked");
    if (inactivePlaced) fields.push("inactive_placed_named");
    if (retainedUpstream) fields.push("retained_upstream");
    const placed = Array.isArray(v?.nodes)
        && v.nodes.some(n => n != null && Object.hasOwn(n, "placement_revision"));
    const nodeFields = ["task", "attempt", "commit", "outcome", "control_only"];
    if (placed) nodeFields.push("placement_revision");
    const node = n => shape(n, ...nodeFields)
        && [n.task, n.attempt, n.commit].every(nativeKey) && digest(n.outcome)
        && list(n.control_only, 64, nativeKey)
        && (!placed || (positiveI64(n.placement_revision) && n.commit === `local:${n.attempt}`));
    const edge = e => (shape(e, "consumer", "input", "upstream")
        || shape(e, "consumer", "input", "upstream", "upstream_slot"))
        && Object.values(e).every(nativeKey);
    if (!(root.mode === "export" && native.cut_kind === "selected-native-sha256"
        && root.observation === null && !root.archives.length && !indexes.asset.length
        && indexes.run.length === 1 && indexes.run[0].first === run.id && indexes.run[0].last === run.id
        && run.id === "local-preview-v1" && run.lineage === null && run.source_url === null
        && shape(v, ...fields)
        && shape(v.deployment, "namespace", "incarnation")
        && v.deployment.namespace === native.workspace && v.deployment.incarnation === native.incarnation
        && invocationId(v.root) && v.root.run === run.id && digest(v.root.revision)
        && Array.isArray(run.attempts)
        && (!retainedUpstream || (linked && v.parent?.capture && !inactiveLinked
            && v.retained_upstream?.root?.path !== `generations/${root.generation}/root.json`))
        && (!inactiveLinked || (linked && v.inactive_linked === true))
        && (!inactivePlaced || (placed && !linked && !passive && v.inactive_placed_named === true)))) return false;
    if (linked) {
        if (passive || !v.parent || typeof v.parent !== "object") return false;
        return Object.hasOwn(v.parent, "capture")
            ? !inactiveLinked && await linkedCaptureAncestry(run, native.read_cut)
            : await linkedNamedAncestry(run, native.read_cut);
    }
    if (!(list(v.nodes, 64, node) && v.nodes[0]?.task === v.root.task
        && list(v.edges, 512, edge) && v.edges.some(e => e.consumer === v.root.task))) return false;
    const named = v.edges.some(e => Object.hasOwn(e, "upstream_slot"));
    if (placed && (!named || passive)) return false;
    if (passive && !(named && shape(v.receipt_origin, "namespace", "incarnation")
        && v.receipt_origin.namespace === native.workspace && nativeKey(v.receipt_origin.incarnation)
        && v.receipt_origin.incarnation !== native.incarnation)) return false;
    if (named && !(v.edges.length === 1 && v.nodes.length === 2
        && v.edges[0].consumer === v.root.task && v.edges[0].upstream === v.nodes[1].task
        && v.nodes.every(n => n.control_only.length === 0))) return false;
    const nodes = new Map(v.nodes.map(n => [n.task, n]));
    const attempts = new Map(run.attempts.map(a => [a.id, a.status]));
    return nodes.size === v.nodes.length
        && new Set(v.nodes.map(n => n.attempt)).size === v.nodes.length
        && v.nodes.every(n => attempts.get(n.attempt) === `accepted success (task ${n.task})`)
        && new Set(v.edges.map(e => `${e.consumer}/${e.input}`)).size === v.edges.length
        && v.edges.every(e => nodes.has(e.consumer) && nodes.has(e.upstream)
            && e.upstream !== e.consumer && !nodes.get(e.consumer).control_only.includes(e.upstream));
}

function rootSchema(v) {
    const fields = ["format", "generation", "mode", "native", "freshness", "coverage", "archives", "indexes", "observation"];
    if (v != null && Object.hasOwn(v, "packed_layout")) fields.push("packed_layout");
    if (v != null && Object.hasOwn(v, "postgres_archive_retention")) fields.push("postgres_archive_retention");
    check(shape(v, ...fields)
        && v.format === FORMAT && generation(v.generation) && ["fixture", "export"].includes(v.mode));
    const {generation: gen, native: n, freshness: f, coverage: c, indexes: i} = v;
    check(shape(n, "workspace", "incarnation", "read_cut", "cut_kind") && entityId(n.workspace) && entityId(n.incarnation)
        && typeof n.read_cut === "string");
    check(n.cut_kind === "selected-native-sha256" ? hex(n.read_cut) : n.cut_kind === "sequence" && decimal(n.read_cut));
    check(shape(f, "captured_at", "stale_after_seconds") && uint(f.captured_at) && f.captured_at <= 253402300799
        && nullable(n => uint(n) && n > 0, f.stale_after_seconds));
    const coverage = x => ["complete", "partial", "unknown"].includes(x);
    check(shape(c, "native", "archive", "observed", "archive_watermark", "observed_watermark", "note")
        && [c.native, c.archive, c.observed].every(coverage) && text(c.note)
        && nullable(text, c.archive_watermark) && nullable(text, c.observed_watermark));
    check(list(v.archives, 32, r => reference(r, gen, "manifests", Number.MAX_SAFE_INTEGER))
        && new Set(v.archives.map(r => r.path)).size === v.archives.length);
    const kinds = KINDS;
    for (const kind of kinds) {
        check(list(i[kind], 32, p => shape(p, "first", "last", "ref") && entityId(p.first) && entityId(p.last)
            && p.first <= p.last && reference(p.ref, gen, "pages", LIMIT)));
        check(i[kind].every((p, k, a) => k === 0 || a[k - 1].last < p.first), "Overlapping catalog ranges");
    }
    const o = v.observation;
    if (Object.hasOwn(v, "postgres_archive_retention")) {
        // The pointer carries an owner-side retention witness. The static
        // browser does not follow it or verify live acknowledgments.
        const link = v.postgres_archive_retention;
        const rootPin = p => shape(p, "path", "sha256", "size")
            && typeof p.path === "string" && /^generations\/native-[0-9a-f]{32}\/root\.json$/.test(p.path)
            && p.path !== `generations/${gen}/root.json` && digest(p.sha256)
            && uint(p.size) && p.size > 0 && p.size <= LIMIT;
        check(v.mode === "export" && n.cut_kind === "selected-native-sha256"
            && o === null && c.archive === "partial"
            && i.asset.length === 0 && i.run.length === 1
            && shape(link, "binding", "run", "previous") && digest(link.binding) && nativeKey(link.run)
            && i.run[0].first === link.run && i.run[0].last === link.run
            && v.archives.length > 0 && v.archives.length <= 8
            && nullable(rootPin, link.previous));
    }
    if (Object.hasOwn(v, "packed_layout")) {
        check(v.mode === "export" && n.cut_kind === "selected-native-sha256"
            && archivePin(v.packed_layout, "layout-", ".json", 256 * 1024)
            && c.native === "partial" && c.archive === "partial" && c.observed === "unknown"
            && c.archive_watermark === null && c.observed_watermark === null
            && o === null && i.asset.length === 0 && i.run.length === 1
            && i.run[0].first === i.run[0].last && nativeKey(i.run[0].first)
            && v.archives.length >= 2 && list(v.archives, 4, r => reference(r, gen, "manifests", LIMIT)));
    }
    const paired = Array.isArray(o);
    const cuts = paired ? o : o === null ? [] : [o];
    if (paired) check(cuts.length === 2 && v.mode === "export");
    if (!cuts.length) check(i.observed.length === 0);
    for (const cut of cuts) {
        const keys = ["scope", "as_of_cut", "applied_progress", "latest_source_turn"];
        const hasTransform = cut != null && Object.hasOwn(cut, "transform");
        if (hasTransform) keys.push("transform");
        check(shape(cut, ...keys) && decimal(cut.as_of_cut)
            && shape(cut.scope, "workspace_id", "incarnation", "catalog_intent", "source_intent", "source_id", "source_registration_record_id")
            && Object.values(cut.scope).every(text) && c.observed === "partial" && c.observed_watermark === null);
        const a = cut.applied_progress;
        const latest = cut.latest_source_turn;
        check(nullable(t => shape(t, "receipt", "status") && receipt(t.receipt) && text(t.status), latest));
        if (paired) check(a !== null && ["APPLIED", "UNCHANGED", "CLOSED"].includes(latest?.status));
        if (a === null) check(i.observed.length === 0);
        else {
            check(shape(a, "receipt", "applied_input_cut", "progress") && receipt(a.receipt) && digest(a.applied_input_cut)
                && shape(a.progress, "manifest_digest", "publication_sequence", "next_segment", "closed")
                && digest(a.progress.manifest_digest) && decimal(a.progress.publication_sequence)
                && decimal(a.progress.next_segment) && typeof a.progress.closed === "boolean");
        }
        if (hasTransform) check(!paired && v.mode === "export" && a !== null && transformPin(cut.transform)
            && cmpDecimal(cut.transform.receipt.committed_sequence, a.receipt.committed_sequence) <= 0
            && (cut.transform.receipt.committed_sequence !== a.receipt.committed_sequence
                || canonical(cut.transform.receipt) === canonical(a.receipt))
            && cmpDecimal(a.receipt.committed_sequence, cut.as_of_cut) <= 0
            && i.observed.some(range => range.first <= cut.transform.target && cut.transform.target <= range.last));
    }
    if (paired) {
        const [a, b] = cuts;
        check(a.as_of_cut === b.as_of_cut
            && ["workspace_id", "incarnation", "catalog_intent"].every(key => a.scope[key] === b.scope[key])
            && ["source_intent", "source_id", "source_registration_record_id"].every(key => a.scope[key] !== b.scope[key]));
    }
    return v;
}

async function verifyPackedHistory(detail, run, root, base) {
    const groups = detail.packed_history;
    const postgres = root.postgres_archive_retention;
    const row = v => shape(v, "event_id", "invocation", "epoch", "succeeded", "outcome_digest")
        && nativeKey(v.event_id) && invocationId(v.invocation) && v.invocation.run === run
        && positiveI64(v.epoch) && typeof v.succeeded === "boolean" && digest(v.outcome_digest);
    check(list(groups, 4, g => shape(g, "batch_id", "outcomes") && digest(g.batch_id)
        && list(g.outcomes, 64, row) && g.outcomes.length > 0
        && g.outcomes.every((v, i, a) => i === 0 || a[i - 1].event_id < v.event_id))
        && groups.length === root.archives.length
        && groups.every((g, i, a) => i === 0 || a[i - 1].batch_id < g.batch_id));
    const ids = groups.flatMap(g => g.outcomes.map(v => v.event_id));
    check(ids.length <= 64 && new Set(ids).size === ids.length);
    const acks = [];
    for (const [i, group] of groups.entries()) {
        const ref = root.archives[i];
        const manifest = await verifyArchiveManifest(root, base, ref);
        check(manifest.batch_id === group.batch_id && manifest.member_ids.length === group.outcomes.length
            && (!postgres || manifest.reserved_incarnation === root.native.incarnation)
            && manifest.member_ids.every((id, index) => id === group.outcomes[index].event_id));
        acks.push([group.batch_id, {
            path: `batch-${group.batch_id.slice(7)}.json`, sha256: `sha256:${ref.sha256}`, size: ref.size,
        }]);
    }
    const deployment = {namespace: root.native.workspace, incarnation: root.native.incarnation};
    const selection = postgres
        ? ["rustflow.postgres-packed-static-selection/1", deployment, postgres.binding,
            root.packed_layout, detail, acks]
        : ["rustflow.sqlite-packed-static-selection/1", deployment, run, acks];
    check(await sha256(new TextEncoder().encode(canonical(selection))) === root.native.read_cut);
}

// This is the typed native point projection, not an interpretation of attempt
// labels. Only accept it under the requested run and the pinned native capture.
function invocationPoint(p, run, root) {
    const namespace = root.native.workspace;
    const accepted = a => shape(a, "commit", "status", "outcome_digest", "namespace", "attempt_incarnation", "attempt", "epoch")
        && nativeKey(a.commit) && ["succeeded", "failed"].includes(a.status) && digest(a.outcome_digest)
        && nativeKey(a.namespace) && a.namespace === namespace && nativeKey(a.attempt_incarnation)
        && nativeKey(a.attempt) && positiveI64(a.epoch);
    const scope = s => shape(s, "kind", "name") && s.kind === "resource" && nativeKey(s.name)
        || shape(s, "kind", "asset", "partition") && s.kind === "asset" && nativeKey(s.asset) && nullable(nativeKey, s.partition);
    const hold = h => {
        const common = ["kind", "attempt", "epoch", "reason"];
        const scoped = shape(h, ...common, "reservation_generation", "namespace", "declared_write_scopes")
            && h.kind === "scoped" && positiveI64(h.reservation_generation) && nativeKey(h.namespace) && h.namespace === namespace
            && list(h.declared_write_scopes, 256, scope) && h.declared_write_scopes.length > 0
            && new Set(h.declared_write_scopes.map(s => s.kind === "asset"
                ? `asset/${s.asset}/${s.partition ?? ""}` : `resource/${s.name}`)).size === h.declared_write_scopes.length;
        return (scoped || shape(h, ...common) && h.kind === "unscoped")
            && nativeKey(h.attempt) && positiveI64(h.epoch)
            && (shape(h.reason, "kind") && ["prior_dispatch_unresolved", "cancelled_after_admission"].includes(h.reason.kind)
                || scoped && shape(h.reason, "kind", "commit") && h.reason.kind === "accepted_failure" && nativeKey(h.reason.commit));
    };
    if (!shape(p, "invocation", "found", "captured_at", "accepted", "recovery_hold")) return false;
    const {invocation: id, accepted: a, recovery_hold: h} = p;
    if (!shape(id, "run", "revision", "task") || !Object.values(id).every(nativeKey) || id.run !== run) return false;
    if (p.found === false) return p.captured_at === null && a === null && h === null;
    if (p.found !== true || p.captured_at !== root.freshness.captured_at
        || !nullable(accepted, a) || !nullable(hold, h)) return false;
    if (h?.reason.kind === "accepted_failure") {
        return a?.status === "failed" && a.commit === h.reason.commit && a.attempt === h.attempt && a.epoch === h.epoch;
    }
    return h === null || a === null;
}

function invocationEvidence(v, run, root) {
    return shape(v, "format", "points") && v.format === "rustflow.catalog-invocation-evidence/1"
        && list(v.points, 64, p => invocationPoint(p, run, root))
        && new Set(v.points.map(({invocation: i}) => `${i.revision}/${i.task}`)).size === v.points.length;
}

// Selected singleton from the native read, never inferred from task
// success, a missing row, or data read independently from another cut.
function consumptionEvidence(v, root) {
    return root.mode === "export" && root.native.cut_kind === "selected-native-sha256"
        && shape(v, "format", "source", "source_revision_cut", "scope_digest", "input_selection_digest",
            "producer_commit", "materialization", "binding", "coordinate", "consumer_invocation",
            "operation", "retained_confirmation")
        && v.format === "rustflow.catalog-consumption-evidence/1"
        && nativeKey(v.source) && positiveI64(v.source_revision_cut)
        && digest(v.scope_digest) && digest(v.input_selection_digest)
        && nativeKey(v.producer_commit) && contentRef(v.materialization, "materialization")
        && contentRef(v.binding, "asset_binding") && contentRef(v.coordinate, "asset_coordinate")
        && shape(v.consumer_invocation, "run", "revision", "task") && Object.values(v.consumer_invocation).every(nativeKey)
        && nativeKey(v.operation)
        && nullable(c => shape(c, "commit", "outcome_digest") && nativeKey(c.commit) && digest(c.outcome_digest),
            v.retained_confirmation);
}

async function consumptionScope(scope, root) {
    if (!(shape(scope, "consumer", "target", "target_incarnation", "generation", "digest")
        && [scope.consumer, scope.target, scope.target_incarnation].every(nativeKey)
        && decimal(scope.generation) && scope.generation !== "0" && digest(scope.digest))) return false;
    const bytes = new TextEncoder().encode(["rustflow/consumption-scope/v1", root.native.workspace,
        scope.consumer, scope.target, scope.target_incarnation, scope.generation].join("\0"));
    return scope.digest === `sha256:${await sha256(bytes)}`;
}

// Check the retained one-day framing and its source position. The root still
// comes from the trusted publisher; these digests are not an authority grant.
async function sealedJsonOccurrence(v, root, source, revision, commit) {
    if (!(shape(v, "format", "trigger", "evaluation", "request", "target_cut", "schedule_pin",
        "admission_pin", "due_utc", "observed_utc") && v.format === "rustflow.catalog-sealed-json-occurrence/1"
        && source.startsWith("sealed-json:") && source !== "sealed-json:" && positiveI64(revision)
        && nativeKey(v.trigger) && nativeKey(v.evaluation) && nativeKey(v.request)
        && v.request.startsWith("schedule-tick-v1:")
        && [v.target_cut, v.schedule_pin, v.admission_pin].every(digest))) return false;
    const signed = s => {
        if (typeof s !== "string" || s.length > 20 || !/^(0|-?[1-9][0-9]*)$/.test(s)) return null;
        const value = BigInt(s);
        return BigInt.asIntN(64, value) === value && String(value) === s ? value : null;
    };
    const tick = signed(v.request.slice("schedule-tick-v1:".length));
    const due = signed(v.due_utc);
    const observed = signed(v.observed_utc);
    if (tick === null || due === null || observed === null || due > observed
        || v.trigger !== `scheduled-sealed-json-v1:${await framedDigest(source, String(BigInt(revision) - 1n))}`) return false;
    const encode = s => new TextEncoder().encode(s);
    const i64 = n => {
        const bytes = new Uint8Array(8);
        new DataView(bytes.buffer).setBigInt64(0, n);
        return bytes;
    };
    // nativeKey above limits these keys to 128 ASCII bytes.
    const key = v => [v.length, ...encode(v)];
    const run = await sha256(new Uint8Array([...encode("rustflow/native/trigger-run/v1\0"),
        ...key(root.native.workspace), ...key(v.trigger), ...key(v.request)]));
    if (commit !== `trigger-run-v1:sha256:${run}:accepted`) return false;

    // Match Rust's Euclidean day division, including days before the epoch.
    const day = (tick - ((tick % 86400n + 86400n) % 86400n)) / 86400n;
    const pin = v.schedule_pin.slice(7).match(/../g).map(byte => parseInt(byte, 16));
    const cursor = [...encode("rustflow/daily-civil-cursor/v1\0"), ...pin,
        ...i64(observed), ...i64(day), 2, ...i64(due)];
    const evaluation = await sha256(new Uint8Array([...i64(0n), ...cursor]));
    if (v.evaluation !== `schedule-eval-v1:sha256:${evaluation}`) return false;
    const payload = [...encode("rustflow/daily-civil-request/v1\0"), ...pin,
        ...i64(tick), ...i64(due), ...encode(v.target_cut)];
    const fields = [encode(root.native.workspace), encode(v.trigger), pin, encode(v.target_cut),
        encode(v.evaluation), encode(v.request), cursor, encode(v.request), payload];
    const admission = new Uint8Array([...encode("rustflow/daily-schedule-admission/v1\0"),
        ...i64(1n), ...i64(0n), ...fields.flatMap(bytes => [...i64(BigInt(bytes.length)), ...bytes])]);
    return v.admission_pin === `sha256:${await sha256(admission)}`;
}

// One source cut with two separate native selectors. No inference from run
// status, asset partitions, pending absence, or a newer/older generation.
async function captureWindow(v, root) {
    const materialization = id => contentRef(id, "materialization");
    const batch = b => shape(b, "revision", "commit", "window", "source_schema", "reader", "materializations")
        && positiveI64(b.revision) && nativeKey(b.commit) && [b.window, b.source_schema, b.reader].every(digest)
        && list(b.materializations, 64, materialization) && b.materializations.length > 0;
    if (!(root.mode === "export" && root.native.cut_kind === "selected-native-sha256"
        && nativeKey(root.native.workspace) && nativeKey(root.native.incarnation)
        && shape(v, "format", "source", "source_revision_cut", "original", "completed_empty", "pending",
            ...(Object.hasOwn(v, "bound_check") ? ["bound_check"] : []),
            ...(Object.hasOwn(v, "capture_recency") ? ["capture_recency"] : []))
        && v.format === "rustflow.catalog-capture-window/1"
        && nativeKey(v.source) && positiveI64(v.source_revision_cut))) return false;
    const {source_revision_cut: cut, original, completed_empty: empty, pending: p} = v;
    if (!(shape(original, "batch", "outcome_digest", "selection_digest",
        ...(Object.hasOwn(original, "occurrence") ? ["occurrence"] : [])) && batch(original.batch)
        && original.batch.materializations.length === 1 && digest(original.outcome_digest)
        && digest(original.selection_digest) && cmpDecimal(original.batch.revision, cut) < 0
        && shape(empty, "status", "commit", "window", "source_schema", "outcome_digest", "landing_materialization",
            ...(Object.hasOwn(empty, "occurrence") ? ["occurrence"] : []))
        && empty.status === "completed_empty" && empty.landing_materialization === null
        && nativeKey(empty.commit) && empty.commit !== original.batch.commit
        && [empty.window, empty.source_schema, empty.outcome_digest].every(digest)
        && shape(p, "scope", "policy_digest", "selection_digest", "after", "limit", "next_after", "batches", "gaps")
        && digest(p.policy_digest) && digest(p.selection_digest)
        && nonnegativeI64(p.after) && cmpDecimal(p.after, cut) <= 0 && uint(p.limit) && p.limit >= 1 && p.limit <= 32
        && nullable(n => positiveI64(n) && cmpDecimal(p.after, n) < 0 && cmpDecimal(n, cut) < 0, p.next_after)
        && list(p.batches, p.limit, batch))) return false;
    const {batch: older} = original;
    if (Object.hasOwn(original, "occurrence")
        && !await sealedJsonOccurrence(original.occurrence, root, v.source, older.revision, older.commit)) return false;
    if (Object.hasOwn(empty, "occurrence")
        && !await sealedJsonOccurrence(empty.occurrence, root, v.source, cut, empty.commit)) return false;
    const inputs = new Map();
    const commits = new Set([empty.commit]);
    let previous = p.after;
    for (const b of p.batches) {
        if (cmpDecimal(previous, b.revision) >= 0 || cmpDecimal(b.revision, cut) >= 0
            || (p.next_after !== null && cmpDecimal(b.revision, p.next_after) > 0) || commits.has(b.commit)) return false;
        if (b.revision === older.revision
            ? ["commit", "window", "source_schema"].some(k => older[k] !== b[k])
            : b.commit === older.commit || b.materializations.includes(older.materializations[0])) return false;
        commits.add(b.commit);
        previous = b.revision;
        for (const id of b.materializations) {
            if (inputs.has(id) || inputs.size === 64) return false;
            inputs.set(id, {commit: b.commit, index: inputs.size});
        }
    }
    let gapIndex = -1;
    if (!list(p.gaps, inputs.size, g => {
        if (!(shape(g, "materialization", "capture_commit", "actor", "decision_digest", "recorded_ms")
            && nativeKey(g.actor) && digest(g.decision_digest) && nonnegativeI64(g.recorded_ms))) return false;
        const input = inputs.get(g.materialization);
        if (!input || input.commit !== g.capture_commit || input.index <= gapIndex) return false;
        gapIndex = input.index;
        return true;
    })) return false;
    return consumptionScope(p.scope, root);
}

function captureRecency(v, batch) {
    if (!(shape(v, "basis", "commit", "materialization", "at_ms", "max_age_ms",
        "accepted_ms", "fresh_until_ms", "status") && v.basis === "native_materialization_recency"
        && v.commit === batch.commit && v.materialization === batch.materializations[0]
        && nonnegativeI64(v.at_ms) && [v.max_age_ms, v.accepted_ms, v.fresh_until_ms].every(positiveI64)))
        return false;
    const [at, age, accepted, deadline] = [v.at_ms, v.max_age_ms, v.accepted_ms, v.fresh_until_ms].map(BigInt);
    // Check the sealed values agree; the assessment never uses a browser clock.
    return deadline === accepted + age
        && v.status === (at < accepted ? "unknown" : at < deadline ? "fresh" : "stale");
}

function attestedCapture(point, run, root) {
    if (!shape(point, "event_time", "acceptance_clock")
        || !shape(point.acceptance_clock, "accepted_ms")
        || !positiveI64(point.acceptance_clock.accepted_ms)
        || run.id !== "local-preview-inbox-capture-v1"
        || root.native?.cut_kind !== "selected-native-sha256"
        || root.archives.length !== 1 || root.observation !== null
        || root.indexes.asset.length || root.indexes.observed.length
        || root.indexes.run.length !== 1
        || root.indexes.run[0].first !== run.id || root.indexes.run[0].last !== run.id
        || run.source_url !== null || run.lineage !== null) return false;
    const report = point.event_time;
    const second = value => uint(value) && value <= 253402300799;
    if (!shape(report, "version", "basis", "evaluated_at", "evidence", "freshness")
        || report.version !== 1 || report.basis !== "owner_attested_event_time_prefix"
        || !second(report.evaluated_at)) return false;
    const {evidence: e, freshness: f, evaluated_at: evaluatedAt} = report;
    if (!shape(e, "source", "revision", "schema", "window", "cursor", "materialization",
        "result", "receipt", "closure_commitment")
        || e.source !== "timestamped-sample-orders-v1" || e.revision !== "1"
        || ![e.schema, e.window, e.cursor, e.closure_commitment].every(digest)
        || !contentRef(e.materialization, "materialization") || !contentRef(e.result, "result")
        || !shape(e.receipt, "completion")) return false;
    const c = e.receipt.completion;
    if (!shape(c, "fence", "commit", "status", "outcome") || c.status !== "Succeeded"
        || !digest(c.outcome)
        || !shape(c.fence, "deployment", "invocation", "worker_incarnation", "attempt", "epoch")) return false;
    const {deployment, invocation, attempt, epoch, worker_incarnation: worker} = c.fence;
    if (!shape(deployment, "namespace", "incarnation")
        || deployment.namespace !== root.native.workspace || deployment.incarnation !== root.native.incarnation
        || !invocationId(invocation) || invocation.run !== run.id || invocation.task !== "poll-attested"
        || !digest(invocation.revision) || c.commit !== `${run.id}:${invocation.revision}`
        || !nativeKey(attempt) || !nativeKey(worker) || !uint(epoch) || !epoch
        || run.attempts?.length !== 1 || run.attempts[0].id !== attempt
        || run.attempts[0].status !== "accepted success (task poll-attested)") return false;
    if (!shape(f, "assessment", "snapshot_sha256", "attestation_sha256", "policy_sha256",
        "observed_at", "complete_before", "required_before", "expires_at")
        || ![f.snapshot_sha256, f.attestation_sha256, f.policy_sha256].every(digest)
        || ![f.observed_at, f.complete_before, f.required_before, f.expires_at].every(second)
        || f.complete_before > f.observed_at || f.required_before >= f.expires_at) return false;
    const a = f.assessment;
    if (evaluatedAt < f.observed_at || f.observed_at >= f.expires_at) {
        return shape(a, "status", "reason") && a.status === "UNKNOWN"
            && a.reason === "OBSERVATION_OUTSIDE_EVALUATION_WINDOW";
    }
    const reaches = f.complete_before >= f.required_before;
    return shape(a, "status", "reaches_horizon") && a.reaches_horizon === reaches
        && a.status === (evaluatedAt >= f.expires_at ? "EXPIRED" : reaches ? "FRESH" : "SHORT");
}

function captureCheck(c, confirmation) {
    return shape(c, "scope_digest", "subject_commit", "subject", "evaluator", "evaluation_commit",
        "contract", "verdict", "outcome_digest", "report_digest", "scope_check_pin")
        && c.scope_digest === confirmation.scope_digest
        && nativeKey(c.subject_commit)
        && shape(c.subject, "materialization_id", "result_id")
        && contentRef(c.subject.materialization_id, "materialization")
        && contentRef(c.subject.result_id, "result")
        && invocationId(c.evaluator)
        && c.evaluator.run === "local-preview-materialization-check-v1"
        && nativeKey(c.evaluation_commit)
        && c.evaluation_commit !== confirmation.retained_confirmation.commit
        && contentRef(c.contract, "contract") && ["PASS", "FAIL"].includes(c.verdict)
        && [c.outcome_digest, c.report_digest, c.scope_check_pin].every(digest);
}

function boundCaptureCheck(c, window, confirmation, delivery) {
    return captureCheck(c, confirmation) && [window.original.batch, ...window.pending.batches].some(b =>
        b.commit === c.subject_commit && b.materializations.includes(c.subject.materialization_id))
        && ![window.original.batch.commit, window.completed_empty.commit, delivery.held_producer_commit]
            .includes(c.evaluation_commit);
}

function orderedPass(v, point, run, root) {
    if (!(point.retained_confirmation !== null && point.consumer_invocation.run === run
        && root.archives.length === 1
        && shape(v, "format", "role", "check", "trigger", "admission", "observations")
        && v.format === "rustflow.catalog-ordered-pass/1" && v.role === "required_for_admission"
        && captureCheck(v.check, point) && v.check.verdict === "PASS"
        && v.check.subject_commit === point.producer_commit
        && v.check.subject.materialization_id === point.materialization
        && v.check.evaluation_commit !== point.producer_commit
        && nativeKey(v.trigger) && v.trigger.startsWith("ordered-capture-sensor:")
        && v.trigger !== "ordered-capture-sensor:"
        && shape(v.admission, "invocation", "evaluation", "request", "revision")
        && invocationId(v.admission.invocation)
        && ["run", "revision", "task"].every(k => v.admission.invocation[k] === point.consumer_invocation[k])
        && digest(v.admission.evaluation) && v.admission.request === point.operation
        && [1, 2].includes(v.admission.revision))) return false;
    const o = v.observations;
    return shape(o, "completed_empty", "pending", "destination")
        && o.completed_empty === "not_selected" && o.pending === "not_selected" && o.destination === "not_observed";
}

// A sealed delivery join may carry one hold from another run. The ordinary
// invocation-evidence list stays scoped to its own run.
function crossRunDelivery(v, run, root, confirmation, window) {
    if (!(shape(v, "format", "producer_run", "empty_run", "held_producer_run", "held_producer_commit", "held")
        && v.format === "rustflow.catalog-cross-run-delivery-evidence/1"
        && [v.producer_run, v.empty_run, v.held_producer_run, v.held_producer_commit].every(nativeKey)
        && nativeKey(v.held?.invocation?.run) && v.held.invocation.run !== run
        && invocationPoint(v.held, v.held.invocation.run, root)
        && v.held.found && v.held.accepted === null && v.held.recovery_hold?.kind === "scoped")) return false;
    const original = window.original.batch;
    return confirmation.consumer_invocation.run === run && confirmation.retained_confirmation !== null
        && confirmation.source === window.source && confirmation.scope_digest === window.pending.scope.digest
        && cmpDecimal(confirmation.source_revision_cut, window.source_revision_cut) <= 0
        && confirmation.producer_commit === original.commit
        && confirmation.materialization === original.materializations[0]
        && window.pending.batches.some(b => b.commit === v.held_producer_commit);
}

async function independentDelivery(v, run, root) {
    if (!(shape(v, "format", "producer_run", "source_schema", "confirmed", "held", "hold")
        && v.format === "rustflow.catalog-independent-delivery/1"
        && nativeKey(v.producer_run) && digest(v.source_schema))) return false;
    for (const point of [v.held, v.confirmed]) {
        if (!(shape(point, "reader", "scope", "consumption") && digest(point.reader)
            && consumptionEvidence(point.consumption, root) && await consumptionScope(point.scope, root)
            && point.scope.digest === point.consumption.scope_digest)) return false;
    }
    const {held, confirmed, hold} = v;
    const a = held.consumption, b = confirmed.consumption;
    const id = a.consumer_invocation;
    return ["source", "source_revision_cut", "producer_commit", "materialization", "binding", "coordinate"]
        .every(key => a[key] === b[key])
        && held.reader !== confirmed.reader && held.scope.target !== confirmed.scope.target
        && ["scope_digest", "input_selection_digest", "operation"].every(key => a[key] !== b[key])
        && id.run !== run && b.consumer_invocation.run === run
        && a.retained_confirmation === null && b.retained_confirmation !== null
        && invocationPoint(hold, id.run, root) && hold.found && hold.accepted === null
        && hold.recovery_hold?.kind === "scoped"
        && hold.invocation.revision === id.revision && hold.invocation.task === id.task;
}

const jsonDigest = async value => `sha256:${await sha256(new TextEncoder().encode(JSON.stringify(value)))}`;
const framedDigest = async (...fields) => `sha256:${await sha256(new TextEncoder().encode(fields.join("\0")))}`;

async function declaredOrdersTransform(transform, pin) {
    if (transform === null) return true;
    if (!(digest(pin) && shape(transform, "confidence", "event") && transform.confidence === "reported")) return false;
    const e = transform.event;
    const fields = e?.outputs?.[0]?.facets?.columnLineage?.fields?.body?.inputFields;
    if (!(shape(e, "schemaURL", "producer", "eventTime", "job", "inputs", "outputs")
        && e.schemaURL === "https://openlineage.io/spec/2-0-2/OpenLineage.json"
        && shape(e.job, "namespace", "name")
        && e.job.namespace === "rustflow.orders-merge" && e.job.name === "initial-load"
        && list(fields, 3, f => shape(f, "namespace", "name", "field", "transformations")
            && ["order", "quantity", "seq"].includes(f.field))
        && fields.length > 0 && fields.every((f, i) => i === 0 || fields[i - 1].field < f.field))) return false;
    return pin === `sha256:${await sha256(new TextEncoder().encode(canonical(e)))}`;
}

async function historicalOrdersTarget(target, definition, confirmation, scope, root) {
    if (!shape(target, "version", "schema", "declared_transform", "observation")) return false;
    const observed = target.observation;
    if (observed === null) return target.version === null && target.schema === null && target.declared_transform === null;
    const pinFields = Object.hasOwn(observed, "declaration_digest") ? ["declaration_digest"] : [];
    if (!(shape(observed, "identity", "receipt_digest", "changed_rows", ...pinFields)
        && (!pinFields.length || digest(observed.declaration_digest))
        && digest(observed.identity) && digest(observed.receipt_digest) && digest(target.version)
        && [0, 1].includes(observed.changed_rows))) return false;
    const ddl = "CREATE TABLE orders (id INTEGER PRIMARY KEY, body BLOB NOT NULL) STRICT";
    if (target.schema !== `sha256:${await sha256(new TextEncoder().encode(ddl))}`) return false;
    const subject = [definition,
        confirmation.operation, confirmation.input_selection_digest, observed.changed_rows,
        observed.identity, target.schema, target.version];
    const receipt = pinFields.length
        ? ["rustflow/orders-target-receipt/v2", subject, observed.declaration_digest]
        : ["rustflow/orders-target-receipt/v1", ...subject];
    if (observed.receipt_digest !== await jsonDigest(receipt)
        || !await declaredOrdersTransform(target.declared_transform, observed.declaration_digest)) return false;
    return confirmation.retained_confirmation.outcome_digest
        === await confirmationOutcome(root, scope, confirmation, observed.receipt_digest, observed.changed_rows);
}

// Retain a u64 generation as a validated decimal token rather than rounding
// it through a JS number when reconstructing Rust's receipt inputs.
function confirmationScopeJson(root, scope) {
    const scopeFields = JSON.stringify({
        namespace: root.native.workspace, consumer: scope.consumer,
        target: scope.target, target_incarnation: scope.target_incarnation,
    });
    return `${scopeFields.slice(0, -1)},"generation":${scope.generation}}`;
}

async function confirmationOutcome(root, scope, point, receiptDigest, changedRows) {
    const nativeScope = confirmationScopeJson(root, scope);
    const fields = JSON.stringify([point.operation, point.input_selection_digest,
        receiptDigest, [point.materialization], changedRows]);
    const outcome = `["rustflow/consumption-confirmation/v1",${nativeScope},${fields.slice(1)}`;
    return `sha256:${await sha256(new TextEncoder().encode(outcome))}`;
}

async function ordersMergeObservation(root, scope, input, effect) {
    const observed = effect.target_observation;
    if (!shape(observed, "target_schema", "target_version", "prior_target_version",
        "source_schema", "reader", "branch", "transform")) return false;
    const {target_schema, target_version, prior_target_version, source_schema, reader, branch, transform} = observed;
    if (![target_schema, target_version, source_schema, reader].every(digest)
        || !nullable(digest, prior_target_version)
        || effect.changed_rows !== Number(prior_target_version !== target_version)
        || branch !== (prior_target_version === null ? "insert"
            : effect.changed_rows === 0 ? "retain" : "update")
        || !shape(transform, "implementation", "dialect", "sql",
            "match_influences", "filter_influences", "write_derivations")) return false;

    const hash = async text => `sha256:${await sha256(new TextEncoder().encode(text))}`;
    const {implementation, dialect, sql, match_influences, filter_influences, write_derivations} = transform;
    // Pin the fixed format-4 recipe exported by the v1 implementation in
    // flow-store's destination_inbox/orders/merge.rs. The text is never parsed
    // for lineage, and the publisher cannot attach a different recipe to v1.
    const recipeDigest = branch === "retain"
        ? "sha256:14b8e67a4cd25238c3ad0c620ace677fd6daeb95193ee91d86bf1cf6606241e2"
        : "sha256:97601b58240d8e73719c05e887345975dcc6acbfa14c5f534fffcadf8f611df3";
    if (implementation !== "rustflow/inbox-orders-merge-effect/v1"
        || await hash(JSON.stringify([implementation, dialect, sql, match_influences,
            filter_influences, write_derivations])) !== recipeDigest) return false;

    const version = await hash(JSON.stringify([implementation, input.operation, source_schema,
        reader, target_schema, prior_target_version, target_version, effect.changed_rows]));
    const fields = JSON.stringify({operation: input.operation,
        selection: input.input_selection_digest, inputs: [input.materialization]});
    const intent = `{"scope":${confirmationScopeJson(root, scope)},${fields.slice(1)}`;
    const intentDigest = await hash(`["rustflow/protected-consumption-intent/v1",${intent}]`);
    const retainedIntent = `${intent.slice(0, -1)},"digest":"${intentDigest}"}`;
    const writes = JSON.stringify([root.native.workspace, [["resource", scope.target, null]]]);
    return effect.receipt_digest === await hash(JSON.stringify([
        "rustflow/destination-inbox/orders-merge-receipt/v1", scope.digest, writes, retainedIntent, version,
    ]));
}

async function postgresOrdered(v, run, root) {
    if (!(shape(v, "format", "original", "audit", "changed", "completed_empty")
        && v.format === "rustflow.catalog-postgres-ordered/1"
        && run === "local-postgres-stock-orders-merge-v1")) return false;
    const {original, audit, changed, completed_empty: empty} = v;
    for (const point of [original, audit, ...(changed === null ? [] : [changed])]) {
        if (!(shape(point, "scope", "input", "attempt", "epoch", "hold_generation", "effect")
            && consumptionEvidence(point.input, root) && await consumptionScope(point.scope, root)
            && point.scope.digest === point.input.scope_digest
            && point.scope.target === point.scope.consumer
            && point.scope.target === point.input.consumer_invocation.run
            && nativeKey(point.attempt) && decimal(point.epoch) && point.epoch !== "0")) return false;
        const {effect, input} = point;
        if (effect === null) {
            if (input.retained_confirmation !== null
                || !decimal(point.hold_generation) || point.hold_generation === "0") return false;
        } else {
            const hasObservation = Object.hasOwn(effect, "target_observation");
            const fields = hasObservation ? ["target_observation"] : [];
            if (!(point.hold_generation === null && input.retained_confirmation
                && shape(effect, "receipt_digest", "changed_rows", "output_materialization", ...fields)
                && digest(effect.receipt_digest) && uint(effect.changed_rows)
                && effect.output_materialization === null
                && input.retained_confirmation.outcome_digest
                    === await confirmationOutcome(root, point.scope, input, effect.receipt_digest, effect.changed_rows))) return false;
            if (hasObservation && (point === audit || !await ordersMergeObservation(root, point.scope, input, effect))) return false;
        }
    }
    const input = original.input;
    return original.scope.target === run && (!original.effect || original.effect.changed_rows === 0)
        && audit.scope.target === "local-postgres-stock-orders-inbox-v1"
        && audit.scope.digest !== original.scope.digest && audit.effect !== null
        && ["source", "producer_commit", "materialization", "binding", "coordinate"].every(key => input[key] === audit.input[key])
        && (changed === null || (original.effect !== null && changed.scope.digest === original.scope.digest
            && changed.input.source === input.source && changed.input.materialization !== input.materialization
            && changed.input.producer_commit !== input.producer_commit && changed.effect?.changed_rows === 1
            && !!original.effect.target_observation === !!changed.effect.target_observation))
        && (empty === null || (shape(empty, "revision", "commit", "window", "schema")
            && positiveI64(empty.revision) && nativeKey(empty.commit) && empty.commit !== input.producer_commit
            && digest(empty.window) && digest(empty.schema)));
}

async function captureLineage(v, confirmation, window, delivery, root) {
    if (!shape(v, "format", "source", "landing", "producer", "consumer", "target")
        || v.format !== "rustflow.catalog-orders-capture-lineage/1") return false;
    const {source: s, landing: l, producer: p, consumer: c, target: t} = v;
    const original = window.original.batch;
    const invocation = i => shape(i, "run", "revision", "task") && Object.values(i).every(nativeKey);
    const columns = (value, expected) => list(value, 3, column => list(column, 2, nativeKey) && column.length === 2)
        && JSON.stringify(value) === expected;
    if (!(shape(s, "revision", "commit", "window", "snapshot_digest", "schema", "columns")
        && s.revision === "1" && s.revision === original.revision && s.commit === original.commit
        && s.window === original.window && s.schema === original.source_schema && digest(s.snapshot_digest)
        && columns(s.columns, '[["seq","uint64"],["order","string"],["quantity","uint32"]]')
        && shape(l, "materialization", "artifact_digest", "schema", "columns")
        && l.materialization === confirmation.materialization && digest(l.artifact_digest) && digest(l.schema)
        && columns(l.columns, '[["order","string"],["quantity","integer"],["seq","integer"]]')
        && shape(p, "invocation", "definition") && invocation(p.invocation)
        && p.invocation.run === delivery.producer_run && digest(p.definition)
        && shape(c, "invocation", "definition", "confirmation_commit") && invocation(c.invocation)
        && Object.keys(c.invocation).every(key => c.invocation[key] === confirmation.consumer_invocation[key])
        && c.confirmation_commit === confirmation.retained_confirmation.commit && digest(c.definition))) return false;
    // The confirmation commits to the supplied materialization, not to a
    // free-standing asset label. Check the writer's stock slot and native ID.
    const owner = "local-preview-inbox-capture-v1";
    const coordinate = `asset_coordinate:${await framedDigest(owner, "landing", confirmation.source)}`;
    const materialization = await framedDigest("rustflow/native-materialization/v1",
        root.native.workspace, confirmation.producer_commit, coordinate);
    return confirmation.binding === `asset_binding:${await framedDigest(owner)}`
        && confirmation.coordinate === coordinate
        && confirmation.materialization === `materialization:${materialization}`
        && s.schema === await jsonDigest(["fixture-order-columns-v1", s.columns])
        && l.schema === await jsonDigest(["json-row-shape-v1", l.columns])
        && await historicalOrdersTarget(t, c.definition, confirmation, window.pending.scope, root);
}

// This version hashes the whole run detail using sorted object keys (the
// publisher's serde_json Value ordering). Only bounded ASCII identifiers
// and exact JSON integers are admitted by this projection's schema.
function canonical(v) {
    if (Array.isArray(v)) return `[${v.map(canonical).join(",")}]`;
    if (v !== null && typeof v === "object") {
        return `{${Object.keys(v).sort().map(k => `${JSON.stringify(k)}:${canonical(v[k])}`).join(",")}}`;
    }
    return JSON.stringify(v);
}

async function reconciledSensor(run, id, root) {
    const v = run.reconciled_sensor;
    const n = root.native;
    const [range] = root.indexes.run;
    if (!(root.mode === "export" && n.cut_kind === "selected-native-sha256"
        && root.coverage.native === "partial" && root.coverage.archive === "unknown"
        && root.coverage.observed === "unknown" && root.coverage.archive_watermark === null
        && root.coverage.observed_watermark === null && !root.archives.length && root.observation === null
        && !root.indexes.asset.length && root.indexes.run.length === 1 && range.first === id && range.last === id
        && run.label === id && run.attempts === null && run.source_url === null && run.lineage === null
        && run.status === "One selected reconciled load; overall run state not evaluated"
        && shape(v, "format", "deployment", "captured_ms", "original", "attached_pass", "reconciliation",
            "independent_pending", "correction", "completed_empty")
        && v.format === "rustflow.catalog-reconciled-sensor/1" && v.completed_empty === "not_selected"
        && shape(v.deployment, "namespace", "incarnation") && Object.values(v.deployment).every(nativeKey)
        && v.deployment.namespace === n.workspace && v.deployment.incarnation === n.incarnation
        && positiveI64(v.captured_ms) && BigInt(v.captured_ms) / 1000n === BigInt(root.freshness.captured_at)
        && root.freshness.stale_after_seconds === null)) return false;
    const captured = c => shape(c, "producer", "commit", "outcome_digest", "source", "cut", "revision", "window",
        "source_schema", "reader", "selection_digest", "materialization", "result")
        && invocationId(c.producer) && nativeKey(c.commit) && nativeKey(c.source)
        && [c.outcome_digest, c.window, c.source_schema, c.reader, c.selection_digest].every(digest)
        && positiveI64(c.cut) && positiveI64(c.revision) && cmpDecimal(c.revision, c.cut) <= 0
        && contentRef(c.materialization, "materialization") && contentRef(c.result, "result");
    const {original: o, attached_pass: pass, reconciliation: a, independent_pending: p, correction: c} = v;
    if (!(captured(o)
        && shape(pass, "evaluator", "evaluation_commit", "contract", "verdict") && pass.verdict === "pass"
        && invocationId(pass.evaluator) && pass.evaluator.run !== id && pass.evaluator.run !== o.producer.run
        && nativeKey(pass.evaluation_commit) && contentRef(pass.contract, "contract")
        && shape(a, "invocation", "commit", "consumer", "scope_digest", "outcome_digest", "receipt_digest",
            "original_attempt", "hold_generation", "resolution_generation", "status", "changed_rows", "target_materialization")
        && invocationId(a.invocation) && a.invocation.run === id
        && [a.commit, a.consumer, a.original_attempt].every(nativeKey)
        && [a.scope_digest, a.outcome_digest, a.receipt_digest].every(digest)
        && positiveI64(a.hold_generation) && positiveI64(a.resolution_generation)
        && cmpDecimal(a.hold_generation, a.resolution_generation) < 0
        && a.status === "reconciled_noop" && a.changed_rows === 0 && a.target_materialization === null
        && shape(p, "consumer", "scope_digest", "policy_digest", "selection_digest", "materialization", "after", "limit", "next_after")
        && nativeKey(p.consumer) && p.consumer !== a.consumer && p.scope_digest !== a.scope_digest
        && [p.scope_digest, p.policy_digest, p.selection_digest].every(digest)
        && p.selection_digest !== o.selection_digest
        && p.materialization === o.materialization && nonnegativeI64(p.after) && cmpDecimal(p.after, o.revision) < 0
        && uint(p.limit) && p.limit >= 1 && p.limit <= 32
        && nullable(s => positiveI64(s) && cmpDecimal(s, o.revision) >= 0 && cmpDecimal(s, o.cut) < 0, p.next_after)
        && shape(c, "capture", "check", "consumption") && c.check === "unknown" && c.consumption === "unknown"
        && captured(c.capture) && c.capture.source === o.source && cmpDecimal(c.capture.revision, o.cut) > 0
        && c.capture.materialization !== o.materialization
        && new Set([o.commit, pass.evaluation_commit, a.commit, c.capture.commit]).size === 4)) return false;
    const selected = canonical(["rustflow.sqlite-reconciled-sensor-catalog/1", run]);
    return n.read_cut === await sha256(new TextEncoder().encode(selected));
}

const lineagePin = v => shape(v, "task", "attempt", "commit", "outcome")
    && nativeKey(v.task) && nativeKey(v.attempt) && nativeKey(v.commit)
    && v.commit === `local:${v.attempt}` && digest(v.outcome);

function receiptDirectory(run, root, isPage) {
    const v = run.receipt_lineage;
    return root.mode === "export" && root.native.cut_kind === "selected-native-sha256"
        && root.observation === null && !root.archives.length && !root.indexes.asset.length
        && root.indexes.run.length === 1 && root.indexes.run[0].first === run.id
        && root.indexes.run[0].last === run.id && run.id === "local-preview-v1"
        && run.source_url === null && run.lineage === null
        && shape(v, "format", "revision", "entries")
        && v.format === "rustflow.catalog-receipt-lineage/1" && digest(v.revision)
        && list(v.entries, 64, entry => shape(entry, "pin", "label", "detail")
            && lineagePin(entry.pin) && text(entry.label) && isPage(entry.detail))
        && v.entries.length > 0 && v.entries.length === run.attempts?.length
        && new Set(v.entries.map(e => e.pin.attempt)).size === v.entries.length
        && v.entries.every(({pin}, i, entries) => (!i || entries[i - 1].pin.task < pin.task)
            && run.attempts[i].id === pin.attempt
            && run.attempts[i].status === `accepted success (task ${pin.task})`);
}

export async function openCatalog() {
    check(globalThis.isSecureContext && globalThis.crypto?.subtle, "Use HTTPS or localhost for catalog verification");
    const base = new URL("./", location.href);
    const root = await readJson(new URL("catalog-v1.json", base));
    if (typeof root?.schema === "string" && root.schema.startsWith("rustflow.read/")) {
        check(root.schema === READ_SCHEMA_MAJOR,
            "Unsupported read-model major version; republish with this RustFlow version");
        return readModelAt(root, base);
    }
    return catalogAt(rootSchema(root), base);
}

function catalogAt(root, base) {
    const gen = root.generation;
    const isPage = r => reference(r, gen, "pages", LIMIT);
    const page = async (ref, type, kind) => {
        check(KINDS.includes(kind) && isPage(ref),
            "Invalid catalog page reference");
        const envelope = await readJson(new URL(ref.path, base), ref);
        check(shape(envelope, "format", "generation", "type", "kind", "data") && envelope.format === FORMAT
            && envelope.generation === gen && envelope.type === type && envelope.kind === kind,
        "Catalog page does not match this generation or view");
        return envelope.data;
    };
    const summary = v => shape(v, "id", "label", "detail") && entityId(v.id) && text(v.label) && isPage(v.detail);
    const evidence = v => shape(v, "kind", "source", "evidence_id", "at", "confidence", "mapping", "target")
        && ["declared", "supplied", "execution", "observed", "attested"].includes(v.kind) && text(v.source)
        && nullable(text, v.evidence_id) && nullable(text, v.at) && ["reported", "verified", "unknown", "conflicting"].includes(v.confidence)
        && nullable(text, v.mapping) && nullable(entityId, v.target);
    const partition = v => {
        const hasSourceSchema = v !== null && typeof v === "object" && Object.hasOwn(v, "source_schema");
        return shape(v, "key", "version", "schema", "checks", ...(hasSourceSchema ? ["source_schema"] : []))
            && text(v.key) && nullable(text, v.version) && nullable(text, v.schema)
            && nullable(a => list(a, 32, text), v.checks)
            && (!hasSourceSchema || root.native?.cut_kind === "selected-native-sha256"
                && contentRef(v.key, "asset_coordinate") && contentRef(v.version, "materialization")
                && digest(v.source_schema) && v.schema === null);
    };
    const attempt = v => shape(v, "id", "status") && entityId(v.id) && text(v.status);
    const directories = new WeakMap();
    return Object.freeze({
        root: freeze(root),
        async retainedUpstream(detail) {
            const current = detail.ordinary_ancestry;
            const link = current.retained_upstream;
            const pin = {...link.root, sha256: link.root.sha256.slice(7)};
            const priorRoot = rootSchema(await readJson(new URL(pin.path, base), pin));
            check(pin.path === `generations/${priorRoot.generation}/root.json`
                && priorRoot.generation !== gen && priorRoot.native.workspace === root.native.workspace
                && priorRoot.native.incarnation === root.native.incarnation && priorRoot.indexes.run.length === 1);
            const priorCatalog = catalogAt(priorRoot, base);
            const [row] = await priorCatalog.discovery("run", 0);
            check(row?.id === detail.id);
            const previous = await priorCatalog.detail("run", row.id, row.detail);
            const prior = previous.ordinary_ancestry;
            const edge = current.edges.find(e => e.consumer === current.root.task && e.input === link.input
                && e.upstream_scope === "target");
            const receipt = current.nodes.find(n => n.task === edge?.upstream);
            check(prior?.root?.task === edge?.upstream && prior.root.revision === current.root.revision
                && prior.root.run === current.root.run && canonical(prior.parent) === canonical(current.parent)
                && receipt && canonical(receipt) === canonical(prior.nodes[0]), "Crossed retained receipt");
            return {catalog: priorCatalog, detail: previous};
        },
        async discovery(kind, index) {
            const range = root.indexes[kind]?.[index];
            check(range, "No such catalog range");
            const rows = await page(range.ref, "index", kind);
            check(list(rows, 64, summary) && rows.length > 0 && rows[0].id === range.first
                && rows.at(-1).id === range.last && rows.every((r, k) => k === 0 || rows[k - 1].id < r.id));
            return rows;
        },
        async receiptPoint(run, task, via = null) {
            const index = directories.get(run);
            const entry = index?.get(task);
            check(entry, "Receipt not in this pinned directory");
            const v = await page(entry.detail, "receipt-lineage", "run");
            const edge = e => shape(e, "task", "input") && e.task !== task && index.has(e.task)
                && nativeKey(e.input);
            check(shape(v, "invocation", "pin", "upstream", "downstream")
                && invocationId(v.invocation) && v.invocation.run === run.id
                && v.invocation.revision === run.receipt_lineage.revision && v.invocation.task === task
                && lineagePin(v.pin) && canonical(v.pin) === canonical(entry.pin)
                && list(v.upstream, 512, edge) && list(v.downstream, 512, edge)
                && v.upstream.every((e, i, a) => !i || a[i - 1].input < e.input)
                && v.downstream.every((e, i, a) => !i || a[i - 1].task < e.task
                    || a[i - 1].task === e.task && a[i - 1].input < e.input),
            "Invalid receipt lineage page");
            if (via) {
                const reverse = via.direction === "upstream" ? v.downstream : v.upstream;
                check(reverse.some(e => e.task === via.from && e.input === via.input),
                    "Supplied edge does not match at both endpoints");
            }
            return v;
        },
        async detail(kind, id, ref) {
            const v = await page(ref, "detail", kind);
            const runField = key => kind === "run" && v !== null && typeof v === "object" && Object.hasOwn(v, key);
            const hasInvocationEvidence = runField("invocation_evidence");
            const hasConsumptionEvidence = runField("consumption_evidence");
            const hasCaptureWindow = runField("capture_window");
            const hasCrossRunDelivery = runField("cross_run_delivery");
            const hasIndependentDelivery = runField("independent_delivery");
            const hasCaptureLineage = runField("capture_lineage");
            const hasReconciledSensor = runField("reconciled_sensor");
            const hasOrderedPass = runField("ordered_pass");
            const hasPostgresOrdered = runField("postgres_ordered");
            const hasPackedHistory = runField("packed_history");
            const hasOrdinaryAncestry = runField("ordinary_ancestry");
            const hasReceiptLineage = runField("receipt_lineage");
            const hasAttestedCapture = runField("attested_capture");
            const hasSuppliedInputs = kind === "asset" && v !== null && typeof v === "object"
                && Object.hasOwn(v, "supplied_inputs");
            const fields = ["id", "label", "source_url", kind === "run" || kind === "task" ? "attempts" : "partitions", "status", "lineage"];
            if (kind === "task") fields.push("receipt");
            if (hasInvocationEvidence) fields.push("invocation_evidence");
            if (hasConsumptionEvidence) fields.push("consumption_evidence");
            if (hasCaptureWindow) fields.push("capture_window");
            if (hasCrossRunDelivery) fields.push("cross_run_delivery");
            if (hasIndependentDelivery) fields.push("independent_delivery");
            if (hasCaptureLineage) fields.push("capture_lineage");
            if (hasReconciledSensor) fields.push("reconciled_sensor");
            if (hasOrderedPass) fields.push("ordered_pass");
            if (hasPostgresOrdered) fields.push("postgres_ordered");
            if (hasPackedHistory) fields.push("packed_history");
            if (hasOrdinaryAncestry) fields.push("ordinary_ancestry");
            if (hasReceiptLineage) fields.push("receipt_lineage");
            if (hasAttestedCapture) fields.push("attested_capture");
            const pairedObservation = kind === "observed" && Array.isArray(root.observation);
            if (pairedObservation) fields.push("observation_source");
            const hasTransform = kind === "observed" && root.observation?.transform?.target === id;
            if (hasTransform) fields.push("transform");
            if (hasSuppliedInputs) fields.push("supplied_inputs");
            check(shape(v, ...fields)
                && entityId(v.id) && v.id === id && text(v.label) && nullable(text, v.source_url)
                && nullable(text, v.status) && nullable(a => list(a, 64, evidence), v.lineage));
            check(kind === "run" || kind === "task" ? nullable(a => list(a, 64, attempt), v.attempts)
                : kind === "asset" ? nullable(a => list(a, 64, partition), v.partitions)
                : v.partitions === null && v.source_url === null && list(v.lineage, 64, e => evidence(e) && e.kind === "observed"));
            if (hasTransform) {
                const cut = root.observation;
                const tuple = JSON.parse(v.label);
                check(Array.isArray(tuple) && tuple.length === 5 && tuple[0] === "DATASET"
                    && text(tuple[1]) && text(tuple[2]) && tuple[3] === null && tuple[4] === null);
                const identity = ["rustflow.static-observed-endpoint/1", cut.scope, tuple];
                const target = `ol:sha256:${await sha256(new TextEncoder().encode(canonical(identity)))}`;
                check(id === target && observedTransform(v, cut), "Invalid observed transform witness");
            }
            if (pairedObservation) {
                const cut = root.observation.find(cut => cut.scope.source_intent === v.observation_source);
                check(cut, "Invalid observation source");
                const tuple = JSON.parse(v.label);
                check(tuple.length === 5 && list(tuple, 5, item => nullable(text, item))
                    && tuple.slice(0, 3).every(text));
                const identity = ["rustflow.static-observed-endpoint/1", cut.scope, tuple];
                check(id === `ol:sha256:${await sha256(new TextEncoder().encode(canonical(identity)))}`);
            }
            check(hasPackedHistory === Boolean(root.packed_layout));
            if (hasSuppliedInputs) check(await suppliedInputs(v, root, base), "Invalid supplied input detail");
            if (hasOrdinaryAncestry) check(fields.length === 7 && await ordinaryAncestry(v, root),
                "Invalid ordinary ancestry detail");
            if (hasReceiptLineage) {
                check(fields.length === 7 && receiptDirectory(v, root, isPage), "Invalid receipt lineage directory");
                freeze(v);
                directories.set(v, new Map(v.receipt_lineage.entries.map(e => [e.pin.task, e])));
            }
            if (hasPackedHistory) {
                check(fields.length === 7 && id === root.indexes.run[0].first && v.label === id
                    && v.attempts === null && v.lineage === null && v.source_url === null);
                await verifyPackedHistory(v, id, root, base);
            }
            if (hasInvocationEvidence) check(invocationEvidence(v.invocation_evidence, id, root));
            if (hasConsumptionEvidence) check(consumptionEvidence(v.consumption_evidence, root));
            if (hasCaptureWindow) check(await captureWindow(v.capture_window, root));
            if (hasCaptureWindow && (v.capture_window.original.occurrence || v.capture_window.completed_empty.occurrence)) {
                const window = v.capture_window;
                const point = v.consumption_evidence;
                check(hasConsumptionEvidence && !hasCrossRunDelivery && !hasCaptureLineage
                    && point.retained_confirmation && point.consumer_invocation.run === id
                    && point.source === window.source && point.source_revision_cut === window.source_revision_cut
                    && point.producer_commit === window.original.batch.commit
                    && point.materialization === window.original.batch.materializations[0]
                    && point.input_selection_digest === window.original.selection_digest
                    && point.scope_digest !== window.pending.scope.digest);
            }
            if (hasCrossRunDelivery) check(hasCaptureWindow && hasConsumptionEvidence && !hasInvocationEvidence
                && crossRunDelivery(v.cross_run_delivery, id, root, v.consumption_evidence, v.capture_window));
            if (hasCaptureWindow && Object.hasOwn(v.capture_window, "capture_recency")) check(hasCrossRunDelivery
                && captureRecency(v.capture_window.capture_recency, v.capture_window.original.batch));
            if (hasCaptureWindow && Object.hasOwn(v.capture_window, "bound_check")) check(hasCrossRunDelivery
                && boundCaptureCheck(v.capture_window.bound_check, v.capture_window, v.consumption_evidence, v.cross_run_delivery));
            if (hasCaptureLineage) check(hasCrossRunDelivery
                && await captureLineage(v.capture_lineage, v.consumption_evidence, v.capture_window, v.cross_run_delivery, root));
            if (hasReconciledSensor) check(!hasInvocationEvidence && !hasConsumptionEvidence && !hasCaptureWindow
                && !hasCrossRunDelivery && await reconciledSensor(v, id, root), "Invalid reconciled sensor detail");
            if (hasOrderedPass) check(hasConsumptionEvidence && !hasCaptureWindow && !hasCrossRunDelivery
                && !hasInvocationEvidence && !hasCaptureLineage && !hasReconciledSensor
                && orderedPass(v.ordered_pass, v.consumption_evidence, id, root), "Invalid ordered PASS detail");
            if (hasPostgresOrdered) check(fields.length === 7 && !root.indexes.asset.length
                && await postgresOrdered(v.postgres_ordered, id, root), "Invalid PostgreSQL ordered delivery detail");
            if (hasIndependentDelivery) check(fields.length === 7
                && await independentDelivery(v.independent_delivery, id, root), "Invalid independent delivery detail");
            if (hasAttestedCapture) check(fields.length === 7 && attestedCapture(v.attested_capture, v, root),
                "Invalid attested capture detail");
            return v;
        },
    });
}

function freeze(v) {
    if (v && typeof v === "object") {
        Object.values(v).forEach(freeze);
        Object.freeze(v);
    }
    return v;
}

// ---------------------------------------------------------------------------
// Versioned read model (rustflow.read/1). Every file is a body a live
// GET /v1/... could return. Known fields are validated strictly; unknown
// fields are ignored (minor versions are additive). Identity, generation,
// digests and sizes stay strict. Static paths are resolved only here.

const READ_TYPES = {run: "runs", task: "invocations", asset: "assets", worker: "workers"};
const refKind = ref => ({run: "run", invocation: "task", asset: "asset", worker: "worker"})[ref?.type];
export const refKey = ref => ref.type === "invocation" ? ref.task : ref.id;
// Unique derived-index key: the native ID (the task of an invocation), then
// "/"-joined qualifiers. Native keys never contain "/", so every deployment's
// resource with one native ID sorts under the "<id>/" prefix.
export const indexKey = ref => ref.type === "invocation"
    ? `${ref.task}/${ref.run}/${ref.deployment}/${ref.revision}`
    : ref.type === "asset" || ref.type === "deployment" ? ref.id : `${ref.id}/${ref.deployment}`;
export const sameRef = (a, b) => canonical(a) === canonical(b);
const snake = s => typeof s === "string" && /^[a-z]+(_[a-z]+)*$/.test(s) && s.length <= 48;
const instant = s => typeof s === "string" && /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/.test(s)
    && !Number.isNaN(Date.parse(s));
const obj = v => v !== null && typeof v === "object" && !Array.isArray(v);
const has = (v, ...keys) => obj(v) && keys.every(k => Object.hasOwn(v, k));

function readRef(v, deployments) {
    if (!has(v, "type") || typeof v.type !== "string") return false;
    const scoped = () => typeof v.deployment === "string" && deployments.has(v.deployment);
    switch (v.type) {
        case "deployment": return typeof v.id === "string" && deployments.has(v.id);
        case "run": case "attempt": case "worker": return nativeKey(v.id) && scoped();
        case "invocation": return [v.run, v.revision, v.task].every(nativeKey) && scoped();
        case "asset": return typeof v.id === "string" && v.id.length > 0 && v.id.length <= 256;
        default: return false;
    }
}

function readModelAt(top, base) {
    const gen = top.generation;
    const isFile = r => reference(r, gen, "pages", LIMIT);
    check(has(top, "kind", "data") && typeof gen === "string" && generation(gen) && top.kind === "resource",
        "Invalid read-model root");
    const e = top.data;
    check(has(e, "type", "id", "format", "namespace", "captured_at", "cut", "coverage", "collections", "derived")
        && e.type === "export" && e.id === gen && has(e.format, "version") && /^1\.\d+$/.test(e.format.version)
        && nativeKey(e.namespace) && instant(e.captured_at) && obj(e.coverage)
        && Object.values(e.coverage).every(snake) && has(e.cut, "kind", "digest", "sources")
        && digest(e.cut.digest) && list(e.cut.sources, 8, () => true) && e.cut.sources.length > 0,
    "Invalid read-model export");
    const deployments = new Set();
    for (const s of e.cut.sources) {
        check(has(s, "deployment", "backend", "read_cut", "captured_at", "input_route", "counts")
            && s.deployment?.type === "deployment" && nativeKey(s.deployment.id) && !deployments.has(s.deployment.id)
            && snake(s.backend) && digest(s.read_cut) && instant(s.captured_at) && snake(s.input_route),
        "Invalid read-model source");
        deployments.add(s.deployment.id);
    }
    const isRef = v => readRef(v, deployments);
    check(Object.values(e.collections).every(c => has(c, "first", "total") && isFile(c.first) && uint(c.total)));
    const index = {observed: []};
    for (const [kind, name] of Object.entries(READ_TYPES)) {
        const ranges = e.derived?.id_index?.[name] ?? [];
        check(list(ranges, 4096, r => has(r, "first", "last", "ref") && typeof r.first === "string"
            && typeof r.last === "string" && r.first <= r.last && isFile(r.ref))
            && ranges.every((r, k) => k === 0 || ranges[k - 1].last < r.first), "Invalid derived index");
        index[kind] = ranges;
    }
    const file = async (ref, kind) => {
        check(isFile(ref), "Invalid read-model reference");
        const body = await readJson(new URL(ref.path, base), ref);
        check(obj(body) && body.schema === READ_SCHEMA_MAJOR && body.generation === gen && body.kind === kind,
            "Read-model file does not match this generation");
        return body;
    };
    const resource = {
        run: v => has(v, "type", "id", "deployment", "coverage", "counts", "links") && v.type === "run"
            && isRef({type: "run", id: v.id, deployment: v.deployment?.id}) && snake(v.coverage)
            && isFile(v.links?.invocations),
        invocation: v => has(v, "type", "deployment", "run", "revision", "task", "status", "epoch",
            "accepted_attempt", "commit", "outcome_digest", "input_route", "links") && v.type === "invocation"
            && isRef({type: "invocation", deployment: v.deployment?.id, run: v.run?.id, revision: v.revision, task: v.task})
            && isRef(v.run) && v.run.deployment === v.deployment.id && snake(v.status) && uint(v.epoch)
            // Unaccepted work has no accepted attempt, commit or outcome yet.
            && (v.accepted_attempt === null ? v.commit === null && v.outcome_digest === null
                : isRef(v.accepted_attempt) && nativeKey(v.commit) && digest(v.outcome_digest))
            && snake(v.input_route)
            // An empty relation has no file: counts record zero and links omit it.
            && ["attempts", "inputs", "materializations"].every(k => isFile(v.links?.[k])
                || (!Object.hasOwn(v.links ?? {}, k) && v.counts?.[k] === 0)),
        asset: v => has(v, "type", "id", "key", "partitioning", "links") && v.type === "asset" && isRef(v)
            && (v.key === null ? v.partitioning === null && v.id.startsWith("asset_binding:")
                : typeof v.key === "string" && v.id === v.key && has(v.partitioning, "dimensions")
                    && list(v.partitioning.dimensions, 8, d => has(d, "name", "kind") && snake(d.name) && snake(d.kind)))
            && isFile(v.links?.materializations),
        worker: v => has(v, "type", "id", "deployment", "links") && v.type === "worker"
            && isRef({type: "worker", id: v.id, deployment: v.deployment?.id}) && isFile(v.links?.attempts),
    };
    const row = {
        attempts: v => has(v, "type", "id", "deployment", "invocation", "number", "status", "accepted", "worker")
            && v.type === "attempt" && isRef({type: "attempt", id: v.id, deployment: v.deployment?.id})
            && isRef(v.invocation) && uint(v.number) && v.number > 0 && snake(v.status)
            && typeof v.accepted === "boolean" && (v.worker === null || isRef(v.worker)),
        inputs: v => has(v, "type", "id", "from", "to", "layer", "evidence") && v.type === "lineage_edge"
            && /^lineage_edge:sha256:[0-9a-f]{64}$/.test(v.id) && isRef(v.from) && isRef(v.to)
            && snake(v.layer) && has(v.evidence, "kind") && snake(v.evidence.kind)
            && (v.evidence.kind !== "data_input" || nativeKey(v.evidence.parameter)),
        materializations: v => has(v, "type", "id", "asset", "partition_key", "asset_binding", "coordinate",
            "commit", "producer", "attempt") && v.type === "materialization" && typeof v.id === "string"
            && isRef(v.asset) && (v.partition_key === null || typeof v.partition_key === "string")
            && isRef(v.producer) && isRef(v.attempt),
        // A run lists its members as refs or (1.1) as full invocation resources.
        invocations: v => isRef(v) || resource.invocation(v),
        runs: isRef,
    };
    return Object.freeze({
        root: freeze({generation: gen, indexes: index, readModel: e}),
        readModel: true,
        async discovery(kind, position) {
            const range = index[kind]?.[position];
            check(range, "Invalid catalog page reference");
            const body = await file(range.ref, "derived");
            check(body.name === "id_index" && body.collection === READ_TYPES[kind]
                && list(body.data, 4096, r => has(r, "key", "ref", "resource") && typeof r.key === "string"
                    && range.first <= r.key && r.key <= range.last && isRef(r.ref) && refKind(r.ref) === kind
                    && indexKey(r.ref) === r.key && isFile(r.resource)), "Invalid derived index shard");
            return freeze(body.data.map(r => ({id: refKey(r.ref), ref: r.ref, detail: r.resource})));
        },
        async detail(kind, id, ref) {
            const body = await file(ref, "resource");
            const type = kind === "task" ? "invocation" : kind;
            check(resource[type]?.(body.data) && refKey({...body.data, task: body.data.task}) === id,
                "Invalid read-model resource");
            return freeze(body.data);
        },
        // One page of a relation; `next` is an opaque cursor.
        async relation(ref, relation) {
            const body = await file(ref, "page");
            check(body.relation === relation && has(body.page, "number", "count", "total", "next")
                && Array.isArray(body.data) && body.data.length === body.page.count
                && body.data.every(row[relation] ?? (() => false))
                && (body.page.next === null || isFile(body.page.next)), "Invalid read-model page");
            const data = relation !== "invocations" ? body.data : body.data.map(v => isRef(v) ? v
                : {type: "invocation", deployment: v.deployment.id, run: v.run.id, revision: v.revision, task: v.task});
            return freeze({data, next: body.page.next, total: body.page.total});
        },
    });
}
