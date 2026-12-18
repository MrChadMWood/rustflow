import {entityId, openCatalog, refKey, sameRef} from "./source.js";

const el = id => document.getElementById(id);
const add = (parent, tag, text) => {
    const child = document.createElement(tag);
    child.textContent = text;
    parent.append(child);
    return child;
};
const known = value => value ?? "Unknown";
const field = (dl, name, value) => {
    add(dl, "dt", name);
    add(dl, "dd", known(value));
};
const button = (parent, text, handler) => {
    const btn = add(parent, "button", text);
    btn.type = "button";
    btn.addEventListener("click", handler);
    return btn;
};
// Index rendered headings only. Navigation never resolves metadata as a URL.
function presentDetail(entry) {
    el("overview").hidden = !!entry;
    el("tools").hidden = el("detail-title").hidden = !entry;
    for (const result of el("results").querySelectorAll("button")) {
        if (entry && result.dataset.kind === entry.kind && result.dataset.id === entry.id)
            result.setAttribute("aria-current", "true");
        else result.removeAttribute("aria-current");
    }
    const sections = el("sections");
    sections.replaceChildren();
    el("jump").onclick = null;
    if (!entry) return;
    const headings = [el("detail-title"), ...el("detail").querySelectorAll("h3, h4")];
    for (const [index, heading] of headings.entries()) {
        if (heading.closest("details")) continue;
        heading.tabIndex = -1;
        const option = add(sections, "option", heading.textContent);
        option.value = String(index);
    }
    el("jump").onclick = () => {
        const heading = headings[sections.value];
        heading.focus();
        heading.scrollIntoView({block: "start"});
    };
    el("detail-title").focus();
}
const status = text => { el("status").textContent = text; };
const list = (parent, title, records, render) => {
    add(parent, "h3", title);
    if (!records?.length) add(parent, "p", records === null ? "Unknown" : "None in this snapshot scope");
    else {
        const ul = add(parent, "ul", "");
        for (const record of records) render(add(ul, "li", ""), record);
    }
};

function showOrdinaryAncestry(parent, ancestry) {
    add(parent, "h3", "Supplied DATA ancestry");
    const anchor = add(parent, "dl", "");
    field(anchor, "Root task", ancestry.root.task);
    field(anchor, "Native revision", ancestry.root.revision);
    field(anchor, "Root attempt", ancestry.nodes[0].attempt);
    if (ancestry.receipt_origin) {
        field(anchor, "Inactive copy incarnation", ancestry.deployment.incarnation);
        field(anchor, "Original receipt incarnation", ancestry.receipt_origin.incarnation);
    }
    const retained = ancestry.parent;
    const capture = retained?.capture;
    if (retained) {
        field(anchor, "Target incarnation", ancestry.deployment.incarnation);
        if (capture) {
            field(anchor, "Capture namespace", retained.deployment.namespace);
            field(anchor, "Capture incarnation", retained.deployment.incarnation);
            field(anchor, "Original graph revision", retained.revision);
        } else {
            field(anchor, "Retained parent incarnation", retained.deployment.incarnation);
            field(anchor, "Retained parent revision", retained.revision);
        }
    }
    if (ancestry.inactive_placed_named) {
        field(anchor, "Target incarnation", ancestry.deployment.incarnation);
    }
    if (ancestry.inactive_linked || ancestry.inactive_placed_named) {
        field(anchor, "Target state at export", "Inactive");
        add(parent, "p", "Retained metadata under the original target incarnation. Backup validation and artifact availability are not established by this view.");
    }
    add(parent, "p", "These are supplied inputs for this exact attempt. They do not prove actual code reads.");
    if (capture) {
        add(parent, "p", "Capture and task receipts identify supplied versions at this cut. They do not establish declared asset relationships, confirmed consumption, or permission to schedule or replay.");
        if (ancestry.nodes.some(node => node.control_only.length || node.retained_control_only?.length)) {
            add(parent, "p", "Control-only predecessors come from the retained task declarations. They are not supplied DATA inputs.");
        }
    }
    if (ancestry.nodes[0].placement_revision) {
        add(parent, "p", "Placement revisions identify historical admissions. They do not establish current worker liveness or permission to replay.");
    }
    list(parent, "Supplied inputs", ancestry.edges, (li, edge) => {
        const upstream = edge.upstream_slot ? `${edge.upstream} (slot ${edge.upstream_slot})` : edge.upstream;
        add(li, "span", `${upstream} → ${edge.consumer} (${edge.input})`);
    });
    const showReceipt = (li, node) => {
        const entry = add(li, "details", "");
        add(entry, "summary", node.invocation?.task ?? node.task);
        const pins = add(entry, "dl", "");
        field(pins, "Attempt", node.attempt);
        field(pins, "Commit", node.commit);
        field(pins, "Outcome digest", node.outcome);
        if (node.placement_revision) field(pins, "Historical placement revision", node.placement_revision);
        if (node.control_only) field(pins, "Control-only predecessors", node.control_only.join(", ") || "None");
        if (node.retained_control_only) field(pins, "Retained control-only predecessors", node.retained_control_only.join(", "));
        return pins;
    };
    list(parent, retained && !capture ? "Accepted target result" : "Accepted DATA receipts", ancestry.nodes, showReceipt);
    if (capture) {
        list(parent, "Original accepted capture", retained.nodes, (li, node) => {
            const pins = showReceipt(li, node);
            field(pins, "Graph input alias", capture.alias);
            field(pins, "Capture run", node.invocation.run);
            field(pins, "Capture definition revision", node.invocation.revision);
            field(pins, "Source", capture.source);
            field(pins, "Accepted cursor revision", capture.cursor_revision);
            field(pins, "Cursor digest", capture.next_cursor);
            field(pins, "Window digest", capture.window);
            field(pins, "Schema digest", capture.schema);
            field(pins, "Landing asset", capture.asset);
            field(pins, "Landing binding", capture.binding);
            field(pins, "Landing coordinate", capture.coordinate);
            field(pins, "Materialization version", capture.materialization);
            field(pins, "Artifact digest", capture.blob_digest);
        });
    } else if (retained) {
        list(parent, "Retained parent producer receipt", retained.nodes, showReceipt);
        list(parent, "Original failed attempt (input_read)", [retained.original_failure], showReceipt);
    }
}

function showReceiptLineage(parent, catalog, run) {
    add(parent, "h3", "Task receipt lineage and impact");
    add(parent, "p", "Native accepted receipts identify the endpoints. Edges are supplied DATA bindings, not observed lineage or proof of actual reads. No asset aliases, control dependencies, or scheduling authority are inferred.");
    const {native, generation} = catalog.root;
    const pins = add(parent, "dl", "");
    field(pins, "Pinned generation", generation);
    field(pins, "Native source", `${native.workspace} / ${native.incarnation} / ${run.id}`);
    field(pins, "Graph revision", run.receipt_lineage.revision);
    field(pins, "Evidence captured at", new Date(catalog.root.freshness.captured_at * 1000).toISOString());
    const entries = new Map(run.receipt_lineage.entries.map(e => [e.pin.task, e]));
    const caption = task => `${entries.get(task).label} — ${task}`;
    const pick = add(parent, "details", "");
    pick.open = true;
    add(pick, "summary", "Start at an exact task receipt");
    const choices = add(pick, "ul", "");
    const view = add(parent, "section", "");
    view.setAttribute("aria-label", "Receipt path");
    const select = async (task, trail, via = null) => {
        const point = await catalog.receiptPoint(run, task, via);
        render([...trail, {point, via}]);
    };
    for (const task of entries.keys()) {
        button(add(choices, "li", ""), caption(task), () => action(() => select(task, [])));
    }
    function render(trail) {
        const {point, via} = trail.at(-1);
        const {pin} = point;
        view.replaceChildren();
        const heading = add(view, "h4", caption(pin.task));
        heading.tabIndex = -1;
        add(view, "p", `Exact task path: ${trail.map(e => e.point.pin.task).join(" / ")}`);
        if (trail.length > 1) button(view, "Back one receipt", () => render(trail.slice(0, -1)));
        const receipt = add(view, "dl", "");
        field(receipt, "Evidence source", "Native accepted task receipt");
        field(receipt, "Attempt", pin.attempt);
        field(receipt, "Commit", pin.commit);
        field(receipt, "Outcome digest", pin.outcome);
        field(receipt, "Observed read / transformation", null);
        if (via) field(receipt, "Supplied parameter followed", via.input);
        for (const [direction, title] of [["upstream", "Upstream supplied inputs"],
            ["downstream", "Downstream supplied impact"]]) {
            list(view, title, point[direction], (li, e) => {
                add(li, "span", `${caption(e.task)} · DATA parameter: ${e.input}`);
                if (trail.some(step => step.point.pin.task === e.task)) {
                    add(li, "p", "Already on this receipt path.");
                } else if (trail.length >= 16) {
                    add(li, "p", "Receipt path depth limit reached.");
                } else {
                    button(li, `Follow ${direction} to ${e.task}`, () => action(() =>
                        select(e.task, trail, {from: pin.task, input: e.input, direction})));
                }
            });
        }
        status(`Showing receipt ${pin.task} in generation ${generation}.`);
        heading.focus();
    }
}

function showInvocations(parent, evidence) {
    add(parent, "h3", "Native invocation evidence");
    if (!evidence) {
        add(parent, "p", "Unknown — exact invocation evidence was not captured for this run.");
        return;
    }
    add(parent, "p", "Selected exact invocations at this pinned native cut only. Unlisted invocations are unknown. No visible hold does not prove settlement, physical stop, or permission to retry.");
    if (!evidence.points.length) {
        add(parent, "p", "No exact invocations selected.");
        return;
    }
    const entries = add(parent, "ul", "");
    for (const {invocation: id, found, accepted, recovery_hold: hold} of evidence.points) {
        const entry = add(add(entries, "li", ""), "details", "");
        const receiptStatus = accepted ? `Receipt: accepted ${accepted.status}` : "Receipt: none visible at capture";
        const holdStatus = hold ? `Hold: ${hold.kind} recovery hold` : "Hold: none visible at capture";
        add(entry, "summary", `${id.revision} / ${id.task} — ${found ? `${receiptStatus}; ${holdStatus}` : "No exact invocation at capture"}`);
        const keys = add(entry, "dl", "");
        field(keys, "Run", id.run);
        field(keys, "Revision", id.revision);
        field(keys, "Task", id.task);
        if (!found) {
            add(entry, "p", "No invocation matched these three keys at this cut. Receipt and hold evidence are unavailable.");
            continue;
        }
        add(entry, "h4", "Acceptance receipt");
        if (accepted) {
            const dl = add(entry, "dl", "");
            field(dl, "Commit", accepted.commit);
            field(dl, "Accepted outcome", accepted.status);
            field(dl, "Outcome digest", accepted.outcome_digest);
            field(dl, "Namespace", accepted.namespace);
            field(dl, "Original attempt incarnation", accepted.attempt_incarnation);
            field(dl, "Receipt attempt", accepted.attempt);
            field(dl, "Receipt epoch", accepted.epoch);
        } else add(entry, "p", "No accepted receipt visible at capture.");
        add(entry, "h4", "Recovery hold");
        if (hold) {
            const dl = add(entry, "dl", "");
            field(dl, "Kind", hold.kind);
            field(dl, "Held attempt", hold.attempt);
            field(dl, "Held epoch", hold.epoch);
            field(dl, "Native reason", hold.reason.kind);
            if (hold.reason.kind === "accepted_failure") field(dl, "Failure commit", hold.reason.commit);
            if (hold.kind === "scoped") {
                field(dl, "Reservation generation", hold.reservation_generation);
                field(dl, "Reservation namespace", hold.namespace);
                add(entry, "p", "Declared write scopes describe exclusion only, not asset coverage or external effects.");
                const scopes = add(entry, "ul", "");
                for (const scope of hold.declared_write_scopes) {
                    add(scopes, "li", scope.kind === "resource" ? `Resource: ${scope.name}`
                        : `Asset: ${scope.asset}; ${scope.partition === null ? "whole asset" : `partition: ${scope.partition}`}`);
                }
            } else add(entry, "p", "Native uncertainty without a scoped write reservation.");
        } else add(entry, "p", "No unresolved hold visible at capture.");
    }
}

function showConsumption(parent, point) {
    const {consumer_invocation: consumer, retained_confirmation: confirmation} = point;
    const section = add(parent, "section", "");
    section.setAttribute("aria-label", "Exact consumption evidence");
    add(section, "h3", "Exact consumption evidence");
    const dl = add(section, "dl", "");
    field(dl, "Native consumption", confirmation ? "Confirmed" : "Unknown");
    field(dl, "Capture source", point.source);
    field(dl, "Source revision cut", point.source_revision_cut);
    field(dl, "Consumption scope digest", point.scope_digest);
    field(dl, "Exact input selection digest", point.input_selection_digest);
    field(dl, "Producer commit", point.producer_commit);
    field(dl, "Input materialization", point.materialization);
    field(dl, "Asset binding", point.binding);
    field(dl, "Asset coordinate", point.coordinate);
    field(dl, "Selected consumer invocation", `${consumer.run} / ${consumer.revision} / ${consumer.task}`);
    field(dl, "Selected operation", point.operation);
    if (confirmation) {
        field(dl, "Accepted consumer commit", confirmation.commit);
        field(dl, "Accepted outcome digest", confirmation.outcome_digest);
    } else {
        add(section, "p", "No exact scoped confirmation was visible at this cut. This does not prove non-consumption or permission to retry.");
    }
    add(section, "p", "Retained native evidence only; independent destination finality was not checked.");
}

function showOrderedPass(parent, point) {
    const section = add(parent, "section", "");
    section.setAttribute("aria-label", "Owner-required PASS");
    add(section, "h3", "Owner-required PASS");
    const dl = add(section, "dl", "");
    const {check, admission} = point;
    field(dl, "Gate role", "Required for the original ordered admission");
    field(dl, "Verdict", check.verdict);
    field(dl, "Checked producer commit", check.subject_commit);
    field(dl, "Checked materialization", check.subject.materialization_id);
    field(dl, "Checked result", check.subject.result_id);
    field(dl, "Check contract", check.contract);
    field(dl, "Evaluator", `${check.evaluator.run} / ${check.evaluator.revision} / ${check.evaluator.task}`);
    field(dl, "Accepted evaluation commit", check.evaluation_commit);
    field(dl, "Original sensor", point.trigger);
    field(dl, "Original sensor evaluation", admission.evaluation);
    field(dl, "Original admission request", admission.request);
    field(dl, "Sensor admission revision", admission.revision);
    field(dl, "Completed-empty evidence", "Not selected");
    field(dl, "Pending delivery evidence", "Not selected");
    field(dl, "Independent destination observation", "Not observed");
}

function showCrossRunDelivery(parent, point) {
    if (!point) return;
    const section = add(parent, "section", "");
    section.setAttribute("aria-label", "Exact cross-run delivery");
    add(section, "h3", "Exact cross-run delivery");
    const keys = add(section, "dl", "");
    field(keys, "Original producer run", point.producer_run);
    field(keys, "Completed-empty producer run", point.empty_run);
    field(keys, "Held input producer run", point.held_producer_run);
    field(keys, "Held input producer commit", point.held_producer_commit);
    showInvocations(section, {points: [point.held]});
}

function showIndependentDelivery(parent, point) {
    const section = add(parent, "section", "");
    section.setAttribute("aria-label", "Independent ordered deliveries");
    add(section, "h3", "Independent ordered deliveries");
    const source = add(section, "dl", "");
    field(source, "Original producer run", point.producer_run);
    field(source, "Source schema", point.source_schema);
    for (const [label, delivery] of [["Unresolved", point.held], ["Confirmed", point.confirmed]]) {
        const title = `${delivery.scope.target} — ${label}`;
        const destination = add(section, "section", "");
        destination.setAttribute("aria-label", title);
        add(destination, "h4", title);
        const pins = add(destination, "dl", "");
        field(pins, "Consumer", delivery.scope.consumer);
        field(pins, "Target incarnation", delivery.scope.target_incarnation);
        field(pins, "Scope generation", delivery.scope.generation);
        field(pins, "Reader digest", delivery.reader);
        showConsumption(destination, delivery.consumption);
        if (label === "Unresolved") showInvocations(destination, {points: [point.hold]});
    }
}

function showReconciledSensor(parent, v) {
    const section = add(parent, "section", "");
    section.setAttribute("aria-label", "Reconciled sensor snapshot");
    add(section, "h3", "Reconciled sensor snapshot");
    const invocation = i => `${i.run} / ${i.revision} / ${i.task}`;
    const fields = (title, pairs) => {
        add(section, "h4", title);
        const dl = add(section, "dl", "");
        for (const [label, value] of pairs) field(dl, label, value);
    };
    const capture = c => [
        ["Producer invocation", invocation(c.producer)], ["Capture commit", c.commit],
        ["Capture outcome digest", c.outcome_digest], ["Capture source", c.source],
        ["Source revision cut", c.cut], ["Accepted revision", c.revision], ["Capture window digest", c.window],
        ["Observed source schema", c.source_schema], ["Reader contract digest", c.reader],
        ["Exact input selection digest", c.selection_digest], ["Input materialization", c.materialization],
        ["Input Result ID", c.result],
    ];
    const {original, attached_pass: pass, reconciliation: a, independent_pending: p, correction: c} = v;
    fields("Original accepted capture", capture(original));
    fields("Attached cross-run check", [
        ["Exact original check", "PASS"], ["Evaluator invocation", invocation(pass.evaluator)],
        ["Evaluation commit", pass.evaluation_commit], ["Check contract", pass.contract],
    ]);
    fields("Scoped reconciliation audit", [
        ["Retained native confirmation", "Reconciled no-op"],
        ["Consumer invocation", invocation(a.invocation)], ["Consumer", a.consumer],
        ["Confirmed scope digest", a.scope_digest], ["Confirmation commit", a.commit],
        ["Accepted outcome digest", a.outcome_digest], ["Retained receipt digest", a.receipt_digest],
        ["Original attempt", a.original_attempt], ["Hold generation", a.hold_generation],
        ["Resolution generation", a.resolution_generation], ["Changed rows", a.changed_rows],
        ["Target materialization", "None for this load"],
    ]);
    fields("Independent pending selection", [
        ["Pending state", "Original input pending for this scope"], ["Independent consumer", p.consumer],
        ["Pending scope digest", p.scope_digest], ["Pending policy digest", p.policy_digest],
        ["Pending selection digest", p.selection_digest], ["Pending input materialization", p.materialization],
        ["Pending page after", p.after], ["Pending page limit", p.limit],
        ["Pending continuation", p.next_after ?? "None in this page"],
    ]);
    fields("Later corrected capture", [
        ...capture(c.capture), ["Corrected exact check", "Unknown"], ["Corrected exact consumption", "Unknown"],
    ]);
    add(section, "p", "Completed-empty evidence not selected.");
    add(section, "p", "The correction’s exact evidence misses do not prove non-consumption or permit retry.");
    add(section, "p", "Retained evidence is limited to these scopes and this cut. Independent destination finality was not checked.");
}

function showAttestedCapture(parent, point) {
    const {event_time: report, acceptance_clock: clock} = point;
    const {evidence, freshness, evaluated_at: evaluatedAt} = report;
    const {completion} = evidence.receipt;
    const section = add(parent, "section", "");
    const title = "Original owner-attested capture";
    section.setAttribute("aria-label", title);
    add(section, "h3", title);
    const fields = (heading, entries) => {
        add(section, "h4", heading);
        const values = add(section, "dl", "");
        for (const [label, value] of entries) field(values, label, String(value));
    };
    fields("Original acceptance and capture window", [
        ["Capture source", evidence.source], ["Source revision", evidence.revision],
        ["Capture window", evidence.window], ["Source schema", evidence.schema],
        ["Cursor", evidence.cursor], ["Original receipt commit", completion.commit],
        ["Original attempt", completion.fence.attempt], ["Outcome digest", completion.outcome],
        ["Materialization", evidence.materialization], ["Result", evidence.result],
        ["Accepted closure commitment", evidence.closure_commitment],
    ]);
    fields("Owner testimony and observation window", [
        ["Source snapshot SHA-256", freshness.snapshot_sha256],
        ["Owner attestation SHA-256", freshness.attestation_sha256],
        ["Owner policy SHA-256", freshness.policy_sha256],
        ["Owner observed at (Unix seconds)", freshness.observed_at],
        ["Owner claims complete before (exclusive Unix seconds)", freshness.complete_before],
        ["Policy expires at (exclusive Unix seconds)", freshness.expires_at],
    ]);
    fields("Pinned event-time prefix assessment", [
        ["Evaluated at (Unix seconds)", evaluatedAt],
        ["Required complete before (exclusive Unix seconds)", freshness.required_before],
        ["Status at pinned evaluation", freshness.assessment.status],
        ["Assessment detail", freshness.assessment.reason
            ?? (freshness.assessment.reaches_horizon ? "Reaches required prefix" : "Short of required prefix")],
    ]);
    fields("Native materialization recency", [
        ["Accepted (Unix ms)", clock.accepted_ms], ["Recency status", "Not evaluated"],
    ]);
    add(section, "p", "The acceptance clock does not establish event-time freshness. This view shows owner testimony and a pinned policy assessment; it does not establish actual reads, version checks, consumption, or activation authority.");
}

function showCaptureOccurrence(parent, title, occurrence) {
    if (!occurrence) return;
    const section = add(parent, "section", "");
    section.setAttribute("aria-label", title);
    add(section, "h4", title);
    const keys = add(section, "dl", "");
    field(keys, "Trigger", occurrence.trigger);
    field(keys, "Evaluation", occurrence.evaluation);
    field(keys, "Request", occurrence.request);
    field(keys, "Due UTC (Unix seconds)", occurrence.due_utc);
    field(keys, "Observed UTC (Unix seconds)", occurrence.observed_utc);
    field(keys, "Schedule pin", occurrence.schedule_pin);
    field(keys, "Target cut", occurrence.target_cut);
    field(keys, "Admission pin", occurrence.admission_pin);
    add(section, "p", "Original retained occurrence and admission evidence only. It does not grant permission to execute or replay.");
}

function showCaptureWindow(parent, point) {
    const title = "Exact source capture window";
    const section = add(parent, "section", "");
    section.setAttribute("aria-label", title);
    add(section, "h3", title);
    if (!point) {
        add(section, "p", "Unknown — no capture window or scoped pending page was exported for this run.");
        return;
    }
    const keys = add(section, "dl", "");
    field(keys, "Capture source", point.source);
    field(keys, "Source revision cut", point.source_revision_cut);
    const batch = (dl, b) => {
        field(dl, "Batch revision", b.revision);
        field(dl, "Batch commit", b.commit);
        field(dl, "Batch window", b.window);
        field(dl, "Batch source schema", b.source_schema);
        field(dl, "Reader contract", b.reader);
        field(dl, "Materializations", b.materializations.join("; "));
    };
    add(section, "h4", "Original accepted batch");
    const original = add(section, "dl", "");
    batch(original, point.original.batch);
    field(original, "Original outcome digest", point.original.outcome_digest);
    field(original, "Exact input selection digest", point.original.selection_digest);
    add(section, "p", "Only the exact selected input from this original batch is shown.");
    showCaptureOccurrence(section, "Original batch schedule occurrence", point.original.occurrence);
    if (point.capture_recency) {
        const recency = point.capture_recency;
        const title = "Native materialization recency";
        const evidence = add(section, "section", "");
        evidence.setAttribute("aria-label", title);
        add(evidence, "h4", title);
        const values = add(evidence, "dl", "");
        field(values, "Status at recorded cut", recency.status);
        field(values, "Clock cut (Unix ms)", recency.at_ms);
        field(values, "Accepted (Unix ms)", recency.accepted_ms);
        field(values, "Maximum age (ms)", recency.max_age_ms);
        field(values, "Fresh until (Unix ms, exclusive)", recency.fresh_until_ms);
        field(values, "Capture commit", recency.commit);
        field(values, "Materialization", recency.materialization);
        add(evidence, "p", "The stored assessment applies to the original landing at this cut. It does not measure source event time or completeness.");
    }

    add(section, "h4", "Completed-empty poll");
    const empty = add(section, "dl", "");
    field(empty, "Poll result", "Completed-empty");
    field(empty, "Empty commit", point.completed_empty.commit);
    field(empty, "Empty window", point.completed_empty.window);
    field(empty, "Empty source schema", point.completed_empty.source_schema);
    field(empty, "Empty outcome digest", point.completed_empty.outcome_digest);
    field(empty, "Landing materialization", "None — completed-empty");
    showCaptureOccurrence(section, "Completed-empty schedule occurrence", point.completed_empty.occurrence);

    const {pending: p} = point;
    add(section, "h4", "Scoped pending backlog");
    const pending = add(section, "dl", "");
    field(pending, "Consumer", p.scope.consumer);
    field(pending, "Target", p.scope.target);
    field(pending, "Target incarnation", p.scope.target_incarnation);
    field(pending, "Processing generation", p.scope.generation);
    field(pending, "Pending scope digest", p.scope.digest);
    field(pending, "Pending selection digest", p.selection_digest);
    field(pending, "Processing policy digest", p.policy_digest);
    field(pending, "Scanned after revision", p.after);
    field(pending, "Scan page limit", p.limit);
    field(pending, "Next after revision", p.next_after ?? "No continuation for this scan");
    list(section, "Pending batches in application order", p.batches, (li, b) => batch(add(li, "dl", ""), b));
    list(section, "Recorded retention gaps on this page", p.gaps, (li, g) => {
        const gap = add(li, "dl", "");
        field(gap, "Gap materialization", g.materialization);
        field(gap, "Gap capture commit", g.capture_commit);
        field(gap, "Gap recorded by", g.actor);
        field(gap, "Retention decision digest", g.decision_digest);
        field(gap, "Gap recorded at (ms)", g.recorded_ms);
    });
    add(section, "p", "This bounded native page does not establish destination finality, whether other inputs have been consumed, or permission to retry.");
}

function showObservedTransform(parent, transform) {
    const {pin, body} = transform;
    const section = add(parent, "section", "");
    const title = "Owner-selected observed transform";
    section.setAttribute("aria-label", title);
    add(section, "h3", title);
    const dl = add(section, "dl", "");
    field(dl, "Observation cut", transform.as_of_cut);
    field(dl, "Raw occurrence", pin.occurrence);
    field(dl, "Raw payload digest", pin.payload_digest);
    field(dl, "Applied turn record", pin.receipt.record_id);
    field(dl, "Event time", body.event_time);
    field(dl, "SQL dialect", body.sql.dialect);
    field(dl, "Prior target version (input facet)", body.before);
    field(dl, "Resulting target version (output facet)", body.after);
    add(section, "h4", "Reported SQL");
    add(section, "pre", body.sql.query);
    list(section, "Reported field relationships", body.edges, (li, edge) => {
        const info = add(li, "dl", "");
        const [kind, namespace, name, column] = edge.from;
        field(info, "Source endpoint", `${kind} ${[namespace, name, column].filter(v => v !== null).join(" / ")}`);
        field(info, "Output field", edge.to_field);
        field(info, "Relationship", edge.relation);
        field(info, "Subtypes", edge.subtypes.map(pair => pair.join(" / ")).join("; ") || null);
    });
    const merge = body.merge;
    if (merge) {
        const info = add(section, "dl", "");
        field(info, "Reported operation", merge.operation);
        field(info, "Producer capture method", merge.capture_method);
        field(info, "Match predicate", merge.match_predicate);
        list(section, "Producer-reported ordered MERGE branches", merge.branches, (li, branch) => {
            const entry = add(li, "dl", "");
            field(entry, "When", branch.when);
            field(entry, "Action", branch.action);
            field(entry, "Predicate", branch.predicate);
            field(entry, "Assignments", branch.assignments.map(([key, value]) => `${key} = ${value}`).join("; ") || null);
        });
    } else add(section, "p", "No ordered MERGE metadata reported for this occurrence.");
    add(section, "p", "Producer-reported metadata does not establish executed SQL, branch outcomes, row causality, or native authority.");
}

function showCaptureLineage(parent, point) {
    const section = add(parent, "section", "");
    const title = "Verified source-to-landing lineage";
    section.setAttribute("aria-label", title);
    add(section, "h3", title);
    const dl = add(section, "dl", "");
    field(dl, "Source snapshot digest", point.source.snapshot_digest);
    field(dl, "Observed source schema", point.source.schema);
    const columns = shape => shape.map(([name, type]) => `${name}: ${type}`).join("; ");
    field(dl, "Source columns", columns(point.source.columns));
    field(dl, "Accepted landing materialization", point.landing.materialization);
    field(dl, "Verified landing content digest", point.landing.artifact_digest);
    field(dl, "Observed landing schema", point.landing.schema);
    field(dl, "Landing JSON fields", columns(point.landing.columns));
    field(dl, "Producer Definition", point.producer.definition);
    field(dl, "Confirmed consumer Definition", point.consumer.definition);
    field(dl, "Confirmation commit", point.consumer.confirmation_commit);
    field(dl, "Target version", point.target.version);
    field(dl, "Target schema", point.target.schema);
    if (point.target.observation) {
        field(dl, "Observed target identity", point.target.observation.identity);
        field(dl, "Destination receipt digest", point.target.observation.receipt_digest);
    }
    const declared = point.target.declared_transform;
    field(dl, "Declared target transform", declared ? `${declared.event.job.name} (${declared.confidence} JobEvent)` : null);
    if (declared) {
        const fields = declared.event.outputs[0].facets.columnLineage.fields.body.inputFields;
        field(dl, "Reported field mapping", `${fields.map(input => input.field).join(", ")} → body`);
        field(dl, "Declaration digest", point.target.observation.declaration_digest);
        add(section, "p", "The owner approved this declaration before admission. It does not establish executed SQL or row causality.");
    }
    add(section, "p", "The accepted source snapshot projects to the verified landing bytes. The retained confirmation identifies their consumer.");
    if (point.target.observation) {
        add(section, "p", "The initial destination transaction retained this orders table observation. It does not establish current target state or destination finality.");
    }
}

function showCaptureAssetEdge(parent, run, root) {
    const section = add(parent, "section", "");
    const title = "Supplied asset-version lineage";
    section.setAttribute("aria-label", title);
    add(section, "h3", title);
    const {target} = run.capture_lineage;
    if (target.observation?.changed_rows !== 1) {
        add(section, "p", "Target output edge: Unknown");
        return;
    }
    const input = run.consumption_evidence;
    const scope = run.capture_window.pending.scope;
    const dl = add(section, "dl", "");
    field(dl, "Workspace namespace", root.native.workspace);
    field(dl, "Input asset binding", input.binding);
    field(dl, "Input asset coordinate", input.coordinate);
    field(dl, "Supplied input version", input.materialization);
    field(dl, "Destination scope", `${scope.target} / ${scope.target_incarnation}`);
    field(dl, "Observed output asset", target.observation.identity);
    field(dl, "Observed output version", target.version);
    field(dl, "Binding confirmation commit", input.retained_confirmation.commit);
    field(dl, "Destination receipt digest", target.observation.receipt_digest);
    add(section, "p", "The confirmation binds this supplied landing version to one historical orders-table effect. It does not prove actual reads, current target state, or scheduling authority.");
}

function showOrdersMergeObservation(entry, dl, observed) {
    field(dl, "Historical target schema digest", observed.target_schema);
    field(dl, "Prior target row version", observed.prior_target_version ?? "No prior row");
    field(dl, "Historical target row version", observed.target_version);
    field(dl, "Native merge branch", {insert: "Inserted", update: "Updated", retain: "Retained existing row"}[observed.branch]);

    const {transform} = observed;
    const details = add(entry, "dl", "");
    field(details, "Native transform implementation", transform.implementation);
    field(details, "SQL dialect", transform.dialect);
    field(details, "SQL statement", transform.sql);
    field(details, "Match influences", transform.match_influences.join(" "));
    field(details, "Filter influences", observed.branch === "insert"
        ? "The conflict-update filter was not applicable."
        : transform.filter_influences.join(" "));
    field(details, "Direct value derivations", observed.branch === "retain"
        ? "No value written; the prior orders.body was retained."
        : transform.write_derivations.map(([input, output]) => `${input} → ${output}`).join("; "));
}

function showPostgresOrdered(parent, point) {
    const section = add(parent, "section", "");
    const title = "Exact PostgreSQL ordered deliveries";
    section.setAttribute("aria-label", title);
    add(section, "h3", title);
    for (const [label, delivery] of [
        ["Original merge", point.original],
        ["Independent audit", point.audit],
        ["Changed successor", point.changed],
    ]) {
        if (delivery === null) continue;
        const entry = add(section, "section", "");
        entry.setAttribute("aria-label", label);
        add(entry, "h4", label);
        const dl = add(entry, "dl", "");
        field(dl, "Destination scope", `${delivery.scope.target} / ${delivery.scope.target_incarnation}`);
        field(dl, "Attempt", delivery.attempt);
        field(dl, "Epoch", delivery.epoch);
        const effect = delivery.effect;
        if (effect === null) {
            field(dl, "Delivery state", "Held; destination outcome unknown");
            field(dl, "Hold generation", delivery.hold_generation);
        } else {
            field(dl, "Delivery state", effect.changed_rows === 0 ? "Confirmed no-op" : "Confirmed changed effect");
            field(dl, "Changed rows", effect.changed_rows);
            field(dl, "Destination receipt digest", effect.receipt_digest);
            field(dl, "Output materialization", "None recorded");
        }
        if (effect?.target_observation) showOrdersMergeObservation(entry, dl, effect.target_observation);
        else if (label !== "Independent audit") field(dl, "Native transform provenance", "Unknown");
        showConsumption(entry, delivery.input);
    }
    if (point.completed_empty) {
        const dl = add(section, "dl", "");
        field(dl, "Completed-empty source revision", point.completed_empty.revision);
        field(dl, "Completed-empty capture commit", point.completed_empty.commit);
        add(section, "p", "This poll advanced the source checkpoint without producing a landing. It did not consume earlier backlog for either destination.");
    }
}

function showBoundCaptureCheck(parent, check, consumption) {
    const section = add(parent, "section", "");
    const title = "Accepted check bound to this scope";
    section.setAttribute("aria-label", title);
    add(section, "h3", title);
    const dl = add(section, "dl", "");
    const {subject, evaluator} = check;
    field(dl, "Verdict", check.verdict);
    field(dl, "Check contract", check.contract);
    field(dl, "Checked capture commit", check.subject_commit);
    field(dl, "Checked materialization", subject.materialization_id);
    field(dl, "Checked Result ID", subject.result_id);
    field(dl, "Confirmed input materialization", consumption.materialization);
    field(dl, "Checked version", subject.materialization_id === consumption.materialization
        ? "Same as the confirmed input" : "Different from the confirmed input");
    field(dl, "Evaluator invocation", `${evaluator.run} / ${evaluator.revision} / ${evaluator.task}`);
    field(dl, "Evaluation commit", check.evaluation_commit);
    field(dl, "Evaluation outcome digest", check.outcome_digest);
    field(dl, "Diagnostic report digest", check.report_digest);
    field(dl, "Scope check pin", check.scope_check_pin);
    add(section, "p", "This verdict applies only to the checked version. The delivery has separate authorization and receipt evidence.");
}

let busy = false;
async function action(fn) {
    if (busy) return;
    busy = true;
    status("Reading pinned catalog…");
    try { await fn(); }
    catch { status("Catalog data unavailable or invalid. No other generation or live source was used."); }
    finally { busy = false; }
}

async function start() {
    let catalog;
    try { catalog = await openCatalog(); }
    catch {
        status("Cannot open catalog. Check the v1 root and use HTTPS or localhost.");
        return;
    }
    const {root} = catalog;
    const summary = el("snapshot");
    if (catalog.readModel) showExport(summary, root.readModel);
    else showSnapshot(summary, root);
    await browse(catalog, root);
}

// Read-model export summary; prose is generated here from structured codes.
function showExport(summary, e) {
    field(summary, "Generation", e.id);
    field(summary, "Source", `Static export (read model ${e.format.version})`);
    field(summary, "Workspace", e.namespace);
    field(summary, "Selected cut", e.cut.digest);
    field(summary, "Capture time", e.captured_at);
    for (const s of e.cut.sources) {
        field(summary, "Native source (independent read cut)",
            `${s.deployment.id} (${s.backend}) / ${s.read_cut} at ${s.captured_at} — ${s.counts.runs} runs, ${s.counts.invocations} invocations, ${s.counts.materializations} materializations; inputs: ${s.input_route}`);
    }
    const coverage = Object.entries(e.coverage).map(([domain, code]) => `${domain.replaceAll("_", " ")}: ${code.replaceAll("_", " ")}`);
    field(summary, "Coverage", coverage.join("; "));
    el("cut").textContent = `Static export · ${e.cut.sources.length} native sources · ${e.captured_at.slice(0, 16).replace("T", " ")} UTC`;
    el("scope").textContent = "Accepted native receipts only. Inputs are retained bindings, not proof of reads; no scheduling authority.";
    for (const id of ["task-option", "worker-option"]) el(id).hidden = el(id).disabled = false;
    add(el("manifests"), "li", "No manifest references pinned.");
}

function showSnapshot(summary, root) {
    const {native, observation, coverage, freshness} = root;
    field(summary, "Generation", root.generation);
    field(summary, "Source", root.mode === "fixture" ? "Synthetic fixture — not an engine export" : "Static export");
    field(summary, "Native cut", `${native.workspace} / ${native.incarnation} / ${native.read_cut} (${native.cut_kind})`);
    const captured = new Date(freshness.captured_at * 1000).toISOString();
    field(summary, "Native capture time", captured);
    const age = Math.floor(Date.now() / 1000) - freshness.captured_at;
    const policy = age < 0 ? "clock mismatch" : freshness.stale_after_seconds === null
        ? "staleness policy unknown" : age >= freshness.stale_after_seconds ? "stale" : "within age policy";
    field(summary, "Native freshness", age < 0 ? "Unknown (capture time is ahead of browser clock)"
        : `${age}s old at view open; ${policy}`);
    el("cut").textContent = `${root.mode === "fixture" ? "Synthetic fixture" : "Static export"} · Native: ${coverage.native} · ${captured.slice(0, 16).replace("T", " ")} UTC · ${policy} at open`;
    el("scope").textContent = coverage.note;
    field(summary, "Coverage", `Native: ${coverage.native}; archive: ${coverage.archive}; observed: ${coverage.observed}`);
    field(summary, "Archive watermark", coverage.archive_watermark);
    field(summary, "Observed watermark", coverage.observed_watermark);
    field(summary, "Scope and limitations", coverage.note);
    if (root.packed_layout) {
        field(summary, "Packed history layout", `${root.packed_layout.sha256} — ${root.packed_layout.size} bytes`);
    }
    if (observation) {
        for (const {scope, as_of_cut, applied_progress: applied, latest_source_turn: latest} of
            (Array.isArray(observation) ? observation : [observation])) {
            field(summary, "Observation cut (independent of native)", `${scope.workspace_id} / ${scope.incarnation} / ${as_of_cut}`);
            field(summary, "Observation registration", `${scope.catalog_intent} / ${scope.source_intent} / ${scope.source_id} / ${scope.source_registration_record_id}`);
            field(summary, "Applied observation receipt", applied ? `${applied.receipt.intent_id} / ${applied.receipt.record_id} / ${applied.receipt.committed_sequence}` : null);
            field(summary, "Applied observation input cut", applied?.applied_input_cut);
            field(summary, "Applied source progress", applied ? `${applied.progress.manifest_digest}; publication ${applied.progress.publication_sequence}; next segment ${applied.progress.next_segment}; closed ${applied.progress.closed}` : null);
            field(summary, "Latest source turn (diagnostic only)", latest ? `${latest.status} / ${latest.receipt.intent_id}` : null);
        }
        el("observed-option").hidden = el("observed-option").disabled = false;
    }
    for (const ref of root.archives) add(el("manifests"), "li", `${ref.path} — sha256:${ref.sha256} — ${ref.size} bytes`);
    if (!root.archives.length) add(el("manifests"), "li", "No manifest references pinned.");
}

async function browse(catalog, root) {

    let trail = [];
    let current;
    const showAncestry = (parent, source, detail, depth = 0) => {
        const ancestry = detail.ordinary_ancestry;
        showOrdinaryAncestry(parent, ancestry);
        const link = ancestry.retained_upstream;
        if (!link) return;
        if (depth >= 16) {
            add(parent, "p", "Retained lineage view depth limit reached.");
            return;
        }
        const view = add(parent, "section", "");
        button(parent, `Follow retained publication for ${link.input}`, () => action(async () => {
            view.replaceChildren();
            const prior = await source.retainedUpstream(detail);
            const pins = add(view, "dl", "");
            const {generation, native} = prior.catalog.root;
            view.setAttribute("aria-label", `Retained publication ${generation}`);
            field(pins, "Retained generation", generation);
            field(pins, "Retained native cut", `${native.workspace} / ${native.incarnation} / ${native.read_cut}`);
            field(pins, "Retained capture time", new Date(prior.catalog.root.freshness.captured_at * 1000).toISOString());
            showAncestry(view, prior.catalog, prior.detail, depth + 1);
            status(`Retained lineage from ${generation}`);
        }));
    };
    // Read-model index keys are "<native id>/<qualifiers>" (assets: the ID),
    // so one native ID spans the range of keys starting with it.
    const rangeFor = (kind, id) => root.indexes[kind].findIndex(catalog.readModel
        ? r => r.first <= `${id}/\uffff` && id <= r.last : r => r.first <= id && id <= r.last);
    function discoveryQuery(kind, mode, query = "") {
        const ranges = root.indexes[kind];
        let pages;
        if (mode === "exact") {
            const index = rangeFor(kind, query);
            pages = index < 0 ? [] : [index];
        } else {
            pages = [];
            for (const [index, {first, last}] of ranges.entries()) {
                // Truncation preserves ASCII ordering. Include ranges that
                // could contain a match, even when neither bound starts with it.
                if (mode === "browse" || first.slice(0, query.length) <= query && query <= last.slice(0, query.length)) {
                    pages.push(index);
                }
            }
        }
        return {kind, mode, query, pages};
    }
    // Read model: labels are formatted here from typed refs.
    const refLabel = ref => ref.type === "invocation" ? `${ref.task} in ${ref.run} @ ${ref.deployment}`
        : ref.deployment ? `${ref.id} @ ${ref.deployment}` : ref.id;
    const refKind = ref => ({run: "run", invocation: "task", asset: "asset", worker: "worker"})[ref.type];
    // One hop to a referenced resource, resolved through the derived index.
    const inspect = (li, ref, path) => {
        const kind = refKind(ref);
        const key = refKey(ref);
        if (!kind || rangeFor(kind, key) < 0) add(li, "p", "Target not in snapshot index.");
        else if (path.some(entry => entry.target && sameRef(entry.target, ref))) add(li, "p", "Already on this lineage path.");
        else if (path.length >= 16) add(li, "p", "View depth limit reached.");
        else button(li, `Inspect ${refLabel(ref)}`, () => action(async () => {
            const rows = await catalog.discovery(kind, rangeFor(kind, key));
            const row = rows.find(r => sameRef(r.ref, ref));
            if (row) await show(kind, row.id, row.detail, path, row.ref);
            else status("Target not in snapshot index.");
        }));
    };
    // A paged relation: the first page now, later pages on request.
    const relation = async (parent, title, ref, name, render) => {
        const section = add(parent, "section", "");
        add(section, "h3", title);
        const items = add(section, "ul", "");
        let next = ref;
        // A relation the resource counts as empty has no file.
        if (!ref) {
            add(items, "li", "None in this export.");
            return;
        }
        const more = async () => {
            const page = await catalog.relation(next, name);
            for (const record of page.data) render(add(items, "li", ""), record);
            if (!page.total) add(items, "li", "None in this export.");
            next = page.next;
            if (next) button(section, `More ${title.toLowerCase()}`, () => action(async () => {
                section.lastElementChild.remove();
                await more();
            }));
        };
        await more();
    };
    const showResource = async (detail, kind, v, path) => {
        const self = kind === "task" ? {type: "invocation", deployment: v.deployment.id, run: v.run.id,
            revision: v.revision, task: v.task} : kind === "asset" ? {type: "asset", id: v.id}
            : {type: kind, id: v.id, deployment: v.deployment.id};
        add(detail, "p", refLabel(self));
        const dl = add(detail, "dl", "");
        if (kind === "run") {
            field(dl, "Run", v.id);
            field(dl, "Deployment", v.deployment.id);
            field(dl, "Coverage", v.coverage.replaceAll("_", " "));
            await relation(detail, "Invocations in this run", v.links.invocations, "invocations", (li, ref) => {
                add(li, "span", refLabel(ref));
                inspect(li, ref, path);
            });
        } else if (kind === "task") {
            add(detail, "h3", v.accepted_attempt ? "Accepted invocation receipt" : "Invocation without an accepted receipt");
            field(dl, "Run", `${v.run.id} @ ${v.deployment.id}`);
            field(dl, "Revision", v.revision);
            field(dl, "Status", v.status);
            if (v.accepted_attempt) {
                field(dl, "Accepted attempt", `${v.accepted_attempt.id} (epoch ${v.epoch})`);
                field(dl, "Commit", v.commit);
                field(dl, "Outcome digest", v.outcome_digest);
            }
            field(dl, "Inputs retained by", v.input_route);
            inspect(add(detail, "p", ""), v.run, path);
            await relation(detail, "Attempts", v.links.attempts, "attempts", (li, a) => {
                add(li, "span", `#${a.number} ${a.id}: ${a.status}`);
                if (a.worker) inspect(li, a.worker, path);
            });
            add(detail, "p", "Retained bindings only. An input does not prove a read; lineage is not scheduling authority.");
            await relation(detail, "Inputs", v.links.inputs, "inputs", (li, edge) => {
                const fields = add(li, "dl", "");
                field(fields, "Upstream", refLabel(edge.from));
                field(fields, "Layer", edge.layer);
                field(fields, "Evidence", edge.evidence.kind === "data_input"
                    ? `DATA input ${edge.evidence.parameter}` : edge.evidence.kind);
                field(fields, "Upstream commit", edge.from_commit);
                inspect(li, edge.from, path);
            });
            await relation(detail, "Materializations", v.links.materializations, "materializations", (li, m) => {
                add(li, "span", `${m.asset.id} ${m.partition_key ?? ""} — ${m.id}`);
                inspect(li, m.asset, path);
            });
        } else if (kind === "asset") {
            field(dl, "Asset", v.id);
            field(dl, "Key", v.key ?? "Not retained (native binding only)");
            field(dl, "Partitioning", v.partitioning === null ? "Unknown"
                : v.partitioning.dimensions.map(d => `${d.name} (${d.kind}${d.calendar_contract ? `, ${d.calendar_contract}` : ""})`).join(", ") || "Unpartitioned");
            await relation(detail, "Materializations by partition", v.links.materializations, "materializations", (li, m) => {
                add(li, "strong", m.partition_key ?? (v.partitioning ? "whole asset" : "partition not retained"));
                const fields = add(li, "dl", "");
                field(fields, "Materialization", m.id);
                field(fields, "Asset binding", m.asset_binding);
                field(fields, "Coordinate", m.coordinate);
                field(fields, "Commit", m.commit);
                field(fields, "Producer", refLabel(m.producer));
                inspect(li, m.producer, path);
            });
        } else {
            field(dl, "Worker incarnation", v.id);
            field(dl, "Deployment", v.deployment.id);
            await relation(detail, "Accepted attempts", v.links.attempts, "attempts", (li, a) => {
                add(li, "span", `${a.id}: ${a.status}`);
                inspect(li, a.invocation, path);
            });
        }
    };
    const show = async (kind, id, ref, path, target = null) => {
        const v = await catalog.detail(kind, id, ref);
        trail = [...path, {kind, id, ref, target}];
        el("back").disabled = trail.length < 2;
        const detail = el("detail");
        detail.replaceChildren();
        if (catalog.readModel) {
            await showResource(detail, kind, v, trail);
            status(`Showing ${kind} ${id} in generation ${root.generation}.`);
            presentDetail(trail.at(-1));
            return;
        }
        add(detail, "p", v.label === v.id ? v.id : `${v.label} — ${v.id}`);
        const dl = add(detail, "dl", "");
        field(dl, "Status", v.status);
        // URL-shaped metadata is inert by design; only verified page refs can issue GETs.
        field(dl, "Source URL (text only)", v.source_url);
        if (v.observation_source) {
            const {scope} = root.observation.find(cut => cut.scope.source_intent === v.observation_source);
            field(dl, "Observed source", `${scope.source_id} / ${scope.source_registration_record_id}`);
        }
        if (v.transform) showObservedTransform(detail, v.transform);
        if (kind === "asset") list(detail, "Partitions, versions, schemas and checks", v.partitions, (li, p) => {
            add(li, "strong", p.key);
            const info = add(li, "dl", "");
            field(info, "Version", p.version);
            field(info, "Schema", p.schema);
            if (p.source_schema !== undefined) field(info, "Source schema digest", p.source_schema);
            field(info, "Checks", p.checks === null ? null : p.checks.join("; ") || "None reported");
        });
        else if (kind === "task") {
            const r = v.receipt;
            add(detail, "h3", "Accepted task receipt");
            const pins = add(detail, "dl", "");
            field(pins, "Run", `${r.run} @ ${r.incarnation}`);
            field(pins, "Revision", r.revision);
            field(pins, "Attempt", `${r.attempt} (epoch ${r.epoch})`);
            field(pins, "Commit", r.commit);
            field(pins, "Outcome digest", r.outcome);
            field(pins, "Accepted", r.accepted);
            field(pins, "DATA bindings retained by", r.data_bindings);
            list(detail, "Attempts", v.attempts, (li, a) => add(li, "span", `${a.id}: ${a.status}`));
        }
        else if (kind === "run") {
            if (v.packed_history) list(detail, "Verified packed outcomes", v.packed_history, (li, group) => {
                add(li, "strong", group.batch_id);
                list(li, "Accepted outcomes", group.outcomes, (entry, event) => {
                    const keys = add(entry, "dl", "");
                    field(keys, "Event", event.event_id);
                    field(keys, "Revision", event.invocation.revision);
                    field(keys, "Task", event.invocation.task);
                    field(keys, "Epoch", event.epoch);
                    field(keys, "Accepted outcome", event.succeeded ? "Succeeded" : "Failed");
                    field(keys, "Outcome digest", event.outcome_digest);
                });
            });
            else if (v.reconciled_sensor) showReconciledSensor(detail, v.reconciled_sensor);
            else if (v.attested_capture) showAttestedCapture(detail, v.attested_capture);
            else {
                list(detail, "Attempts", v.attempts, (li, a) => add(li, "span", `${a.id}: ${a.status}`));
                showInvocations(detail, v.invocation_evidence);
                if (v.ordinary_ancestry) showAncestry(detail, catalog, v);
                if (v.receipt_lineage) showReceiptLineage(detail, catalog, v);
                if (v.consumption_evidence) showConsumption(detail, v.consumption_evidence);
                if (v.ordered_pass) showOrderedPass(detail, v.ordered_pass);
                if (v.postgres_ordered) showPostgresOrdered(detail, v.postgres_ordered);
                if (v.independent_delivery) showIndependentDelivery(detail, v.independent_delivery);
                showCaptureWindow(detail, v.capture_window);
                showCrossRunDelivery(detail, v.cross_run_delivery);
                if (v.capture_window?.bound_check)
                    showBoundCaptureCheck(detail, v.capture_window.bound_check, v.consumption_evidence);
                if (v.capture_lineage) {
                    showCaptureLineage(detail, v.capture_lineage);
                    showCaptureAssetEdge(detail, v, catalog.root);
                }
            }
        }
        if (v.supplied_inputs) {
            const evidence = v.supplied_inputs;
            const keys = add(detail, "dl", "");
            field(keys, "Native run", evidence.run);
            field(keys, "Native revision", evidence.revision);
            field(keys, "Materialization commit", evidence.commit);
            list(detail, "Supplied execution inputs", evidence.edges, (li, edge) => {
                const row = add(li, "details", "");
                add(row, "summary", `${edge.upstream} → ${edge.consumer} (${edge.input})`);
                const pins = add(row, "dl", "");
                field(pins, "Upstream attempt", edge.upstream_attempt);
                field(pins, "Upstream commit", edge.upstream_commit);
                field(pins, "Upstream outcome digest", edge.upstream_outcome);
                field(pins, "Consumer attempt", edge.consumer_attempt);
                field(pins, "Consumer commit", edge.consumer_commit);
            });
        }
        add(detail, "p", "Reported evidence only. Supplied inputs do not prove a read; lineage is not scheduling authority.");
        list(detail, "Upstream lineage evidence", v.lineage, (li, e) => {
            const fields = add(li, "dl", "");
            field(fields, "Target", e.target);
            field(fields, "Evidence kind", e.kind);
            field(fields, "Source", e.source);
            field(fields, "Evidence ID", e.evidence_id);
            field(fields, "Time", e.at);
            field(fields, "Confidence", e.confidence);
            field(fields, "Partition mapping", e.mapping);
            const upstreamKind = kind === "observed" ? "observed"
                : "asset";
            if (e.target === null) add(li, "p", "Target identity is unknown.");
            else if (rangeFor(upstreamKind, e.target) < 0) add(li, "p", "Target not in snapshot index.");
            else if (trail.some(entry => entry.kind === upstreamKind && entry.id === e.target)) add(li, "p", "Already on this lineage path.");
            else if (trail.length >= 16) add(li, "p", "View depth limit reached.");
            else button(li, `Inspect ${e.target}`, () => action(async () => {
                const rows = await catalog.discovery(upstreamKind, rangeFor(upstreamKind, e.target));
                const target = rows.find(row => row.id === e.target);
                if (target) await show(upstreamKind, target.id, target.detail, trail);
                else status("Target not in snapshot index.");
            }));
        });
        status(`Showing ${kind} ${id} in generation ${root.generation}.`);
        presentDetail(trail.at(-1));
    };
    async function discover(selection, position = 0, focus = true) {
        const {kind, mode, query, pages} = selection;
        const rows = pages.length ? await catalog.discovery(kind, pages[position]) : [];
        const matches = rows.filter(r => mode === "browse" || (mode === "exact" ? r.id === query : r.id.startsWith(query)));
        current = {selection, position};
        trail = [];
        el("detail").replaceChildren();
        el("back").disabled = true;
        const results = el("results");
        results.replaceChildren();
        for (const r of matches) {
            const label = catalog.readModel ? refLabel(r.ref) : r.label;
            const result = button(add(results, "li", ""), `${label} — ${r.id}`,
                () => action(() => show(kind, r.id, r.detail, [], r.ref ?? null)));
            if (label === r.id) {
                result.setAttribute("aria-label", result.textContent);
                result.textContent = r.id;
            }
            result.dataset.kind = kind;
            result.dataset.id = r.id;
        }
        presentDetail(null);
        el("previous").disabled = position <= 0;
        el("next").disabled = position + 1 >= pages.length;
        if (mode === "prefix" && pages.length) {
            status(`Prefix page ${position + 1} of ${pages.length} — matches on this page: ${matches.length}`);
        } else {
            status(matches.length ? mode === "exact" ? "Exact match in this snapshot" : `Page ${position + 1} of ${pages.length}`
                : "No match in this snapshot scope");
        }
        if (focus) el("results-title").focus();
    }
    function syncMatchMode() {
        const allowPrefix = el("kind").value !== "observed";
        el("prefix-option").disabled = !allowPrefix;
        if (!allowPrefix) el("match").value = "exact";
        el("lookup-label").textContent = el("match").value === "prefix"
            ? "ID prefix (case-sensitive)" : "Exact ID (leave empty to browse)";
    }
    el("kind").addEventListener("change", syncMatchMode);
    el("return").addEventListener("click", () => {
        (el("results").querySelector("[aria-current]") ?? el("results-title")).focus();
    });
    for (const option of el("kind").options) {
        if (option.disabled) continue;
        const kind = option.value;
        const count = root.indexes[kind].length;
        const browse = button(el("collections"), option.textContent, () => action(() => {
            el("kind").value = kind;
            el("match").value = "exact";
            el("lookup").value = "";
            syncMatchMode();
            return discover(discoveryQuery(kind, "browse"));
        }));
        browse.disabled = !count;
        add(browse, "span", count ? `Browse ${count} index ${count === 1 ? "page" : "pages"} →` : "Not indexed here");
    }
    el("match").addEventListener("change", syncMatchMode);
    syncMatchMode();
    el("discovery").addEventListener("submit", event => {
        event.preventDefault();
        void action(() => {
            const kind = el("kind").value;
            const query = el("lookup").value.trim();
            const prefix = kind !== "observed" && el("match").value === "prefix";
            if ((prefix || query) && !entityId(query)) {
                status(prefix ? "Enter a nonempty catalog ID prefix." : "Enter an exact catalog ID.");
                el("lookup").focus();
                return;
            }
            return discover(discoveryQuery(kind, prefix ? "prefix" : query ? "exact" : "browse", query));
        });
    });
    el("previous").addEventListener("click", () => action(() => discover(current.selection, current.position - 1)));
    el("next").addEventListener("click", () => action(() => discover(current.selection, current.position + 1)));
    el("back").addEventListener("click", () => action(() => {
        const entry = trail.at(-2);
        return show(entry.kind, entry.id, entry.ref, trail.slice(0, -2), entry.target);
    }));
    el("discovery").querySelector("fieldset").disabled = false;
    await action(() => discover(discoveryQuery("asset", "browse"), 0, false));
}
void start();
