"use strict";
(() => {
  let capability = "";
  let pageQuery = null;
  let cursor = null;
  let pageNumber = 0;
  let pageRequest = null;
  let publicationRequest = null;
  let publicationNext = null;
  let publicationBinding = null;
  let lineageRequest = null;
  let session = new AbortController();
  let detailGeneration = 0;
  let selectedRow = null;
  const byId = id => document.getElementById(id);
  const status = message => { byId("status").textContent = message; };
  const pageInfo = message => { byId("page-info").textContent = message; };
  function setDetail(data, row = null, title = "Detail", lines = []) {
    selectedRow = row;
    byId("detail-title").textContent = title;
    byId("return-row").hidden = !row;
    const summary = byId("detail-summary");
    summary.replaceChildren();
    for (const line of lines) {
      const p = document.createElement("p");
      p.textContent = line;
      summary.append(p);
    }
    byId("detail").textContent = JSON.stringify(data, null, 2);
  }
  function detail(data, row, title, lines) {
    setDetail(data, row, title, lines);
    byId("detail-title").focus();
  }
  byId("return-row").addEventListener("click", () => {
    supersedeScalarDetail();
    selectedRow?.focus();
    setDetail("No selection");
  });
  async function post(path, body, download = false, signal = session.signal) {
    if (!capability) throw new Error("Enter the session capability first");
    const response = await fetch(path, {method: "POST", credentials: "omit", cache: "no-store",
      redirect: "error", referrerPolicy: "no-referrer", signal,
      headers: {"Content-Type": "application/json", "X-Flow-Capability": capability},
      body: JSON.stringify(body)});
    if (!response.ok) throw new Error("Request rejected or session expired");
    if (download && response.headers.get("content-type") === "application/octet-stream") return response.blob();
    const data = await response.json();
    signal.throwIfAborted();
    if (data.error) throw new Error(data.error);
    if (download) throw new Error("Artifact unavailable");
    return data;
  }
  function action(id, fn, {newSession = false, scalarDetail = false} = {}) {
    byId(id).addEventListener("submit", async event => {
      event.preventDefault();
      if (newSession) resetSession();
      const owner = session;
      const generation = scalarDetail ? ++detailGeneration : null;
      const isCurrent = () => owner === session && (generation === null || generation === detailGeneration);
      const button = event.target.querySelector("button");
      button.disabled = true;
      try { await fn(isCurrent); }
      catch (error) { if (isCurrent() && error.name !== "AbortError") status(error.message); }
      finally { button.disabled = false; }
    });
  }
  function resetSession() {
    capability = "";
    session.abort();
    session = new AbortController();
    resetPage("No page selected.");
    resetPublication("No publication page selected.");
    setDetail("No selection");
  }
  action("login", async isCurrent => {
    capability = byId("capability").value;
    byId("capability").value = "";
    try {
      const data = await post("/session", {});
      if (!isCurrent()) return;
      status(`${data.status}; finite session expires at ${data.expires_unix_ms} Unix milliseconds`);
    } catch (error) { if (isCurrent()) capability = ""; throw error; }
  }, {newSession: true});
  byId("forget").addEventListener("click", () => {
    resetSession();
    byId("capability").value = "";
    status("Capability forgotten"); byId("capability").focus();
  });
  action("inspect", async isCurrent => {
    const query = byId("query").value;
    const data = await post("/query", query === "summary" ? {query} : {query, id: byId("entity").value});
    if (!isCurrent()) return;
    detail(data); status("Native read complete");
  }, {scalarDetail: true});
  function supersedeScalarDetail() {
    // A newer selection, page or row owns detail and its read status, even if
    // an earlier scalar transport finishes successfully.
    detailGeneration += 1;
  }
  for (const id of ["query", "entity"]) {
    byId(id).addEventListener("input", supersedeScalarDetail);
  }
  function resetPage(message) {
    supersedeScalarDetail();
    pageRequest?.abort();
    pageRequest = null;
    cursor = null;
    pageQuery = null;
    pageNumber = 0;
    byId("next").disabled = true;
    byId("rows").replaceChildren();
    if (selectedRow) setDetail("No selection");
    byId("page-title").textContent = "Page results";
    pageInfo(message);
  }
  function observedText(observed) {
    switch (observed.kind) {
      case "TASK_COMPLETION": return observed.receipt.execution;
      case "TERMINAL_BLOCKED": return "BLOCKED (recorded in workflow terminal outcome)";
      case "NO_DISPOSITION_AT_CUT": return "No completion or terminal block recorded at this cut";
      default: return "Observed disposition unavailable";
    }
  }
  function showRow(row, button, data) {
    supersedeScalarDetail();
    if (data.section !== "task-dispositions") {
      detail(row, button);
      return;
    }
    const record = row.detail;
    const lines = [
      `Workflow command ID: ${record.workflow_id}`,
      `Task command ID: ${record.task_command_id}`,
      `Plan ID: ${record.plan_id}`,
      `Read cut: ${data.context.read_cut}`,
      "Planned (initial plan, not current eligibility):",
    ];
    if (record.planned_units.length === 0) lines.push("No plan unit recorded for this task.");
    for (const unit of record.planned_units) {
      lines.push(`${unit.unit.output_name ?? "Task-only unit"}: ${unit.action} / ${unit.eligibility} (${unit.reason_code})`);
    }
    const observed = record.observed;
    lines.push(`Observed: ${observedText(observed)}`);
    if (observed.kind === "TASK_COMPLETION") {
      lines.push(`Attempt ID: ${observed.receipt.attempt_id}`, `Completion sequence: ${observed.receipt.committed_sequence}`);
    } else if (observed.kind === "TERMINAL_BLOCKED") {
      lines.push(`Workflow terminal sequence: ${observed.terminal_sequence}`);
    }
    detail(row, button, `Task detail: ${row.id}`, lines);
  }
  function renderPage(data) {
    cursor = data.next_cursor;
    pageNumber += 1;
    byId("next").disabled = !cursor;
    byId("page-title").textContent = `Page ${pageNumber} results`;
    pageInfo(`${data.rows.length} rows on this page; ${data.total} total. Cut ${data.context.read_cut}. ${data.scope}.${cursor ? "" : " No more pages."}`);
    const rows = byId("rows");
    for (const row of data.rows) {
      const tr = document.createElement("tr");
      const identity = document.createElement("th");
      identity.scope = "row";
      const name = row.id || row.digest || "Record";
      identity.textContent = name;
      const observed = document.createElement("td");
      observed.textContent = data.section === "task-dispositions" ? observedText(row.detail.observed) : row.detail?.execution ?? "—";
      const td = document.createElement("td");
      const button = document.createElement("button");
      button.type = "button";
      button.textContent = `Show detail: ${name}`;
      button.addEventListener("click", () => showRow(row, button, data));
      td.append(button); tr.append(identity, observed, td); rows.append(tr);
    }
  }
  async function page() {
    if (pageRequest) return;
    supersedeScalarDetail();
    const request = new AbortController();
    pageRequest = request;
    byId("next").disabled = true;
    byId("rows").replaceChildren();
    if (selectedRow) setDetail("No selection");
    byId("page-title").textContent = "Page results";
    pageInfo(`Reading page ${pageNumber + 1}…`);
    byId("page-title").focus();
    try {
      const data = await post("/query", {...pageQuery, cursor}, false, request.signal);
      if (pageRequest === request) renderPage(data);
    } catch (error) {
      if (pageRequest !== request) return;
      resetPage(`Page unavailable (${error.message}). Read the first page to start again.`);
    } finally {
      if (pageRequest === request) pageRequest = null;
    }
  }
  action("pages", async () => {
    resetPage("No page selected.");
    pageQuery = {query: "page", workflow: byId("workflow").value, section: byId("section").value, limit: Number(byId("limit").value)};
    await page();
  });
  for (const id of ["workflow", "section", "limit"]) {
    byId(id).addEventListener("input", () => resetPage("Selection changed. Read the first page."));
  }
  byId("next").addEventListener("click", () => { if (cursor) void page(); });
  const publicationInfo = message => { byId("publication-info").textContent = message; };
  function resetPublication(message) {
    publicationRequest?.abort();
    publicationRequest = null;
    publicationNext = null;
    publicationBinding = null;
    byId("publication-inputs").hidden = true;
    resetLineage();
    byId("publication-first").disabled = false;
    byId("publication-next").disabled = true;
    byId("publication-fields").replaceChildren();
    publicationInfo(message);
  }
  function renderPublication(data) {
    const fields = byId("publication-fields");
    function field(label, value) {
      const term = document.createElement("dt");
      const description = document.createElement("dd");
      term.textContent = label;
      description.textContent = value;
      fields.append(term, description);
    }
    field("Acceptance head", data.head_acceptance);
    field("Read cut", data.read_cut);
    field("Publication root ID", data.root.record_id);
    field("Publication policy ID", data.policy_id);
    field("Current health", data.current_health);
    for (const binding of data.bindings) {
      field("Asset key ID", binding.coordinate.asset_key_id);
      field("Deployment scope", JSON.stringify(binding.coordinate.scope));
      field("Partition", binding.coordinate.partition === null ? "Unpartitioned" : JSON.stringify(binding.coordinate.partition));
      field("Asset binding ID", binding.asset_binding_id);
      field("Materialization ID", binding.materialization_id);
      field("Result ID", binding.result_id);
    }
    publicationBinding = data.bindings[0] ?? null;
    byId("publication-inputs").hidden = publicationBinding === null;
    publicationNext = data.next_after === null ? null : {after: data.next_after, head: data.head_acceptance};
    byId("publication-next").disabled = publicationNext === null;
    publicationInfo(`${data.bindings.length === 0 ? "No accepted bindings" : "One accepted binding"} on this page.${data.complete ? " No more pages." : " Next page available."}`);
  }
  async function publicationPage(selector) {
    if (publicationRequest) return;
    supersedeScalarDetail();
    resetPublication("Reading accepted publication page…");
    const request = new AbortController();
    publicationRequest = request;
    byId("publication-first").disabled = true;
    byId("publication-title").focus();
    try {
      const data = await post("/query", {query: "publication-page", limit: 1, ...selector}, false, request.signal);
      if (publicationRequest === request) renderPublication(data);
    } catch (error) {
      if (publicationRequest !== request) return;
      resetPublication(`Publication page unavailable (${error.message}). Read the first publication page to start again.`);
    } finally {
      if (publicationRequest === request) {
        publicationRequest = null;
        byId("publication-first").disabled = false;
      }
    }
  }
  byId("publication-first").addEventListener("click", () => void publicationPage({after: null, head: null}));
  byId("publication-next").addEventListener("click", () => { if (publicationNext) void publicationPage(publicationNext); });
  function resetLineage() {
    lineageRequest?.abort();
    lineageRequest = null;
    byId("publication-lineage").hidden = true;
    byId("lineage-info").textContent = "";
    byId("lineage-fields").hidden = true;
    byId("lineage-fields").textContent = "";
  }
  byId("return-publication").addEventListener("click", () => {
    supersedeScalarDetail();
    resetLineage();
    byId("publication-inputs").focus();
  });
  byId("publication-inputs").addEventListener("click", async () => {
    if (!publicationBinding || lineageRequest) return;
    supersedeScalarDetail();
    const binding = publicationBinding;
    const request = new AbortController();
    lineageRequest = request;
    const info = byId("lineage-info");
    const fields = byId("lineage-fields");
    fields.hidden = true;
    fields.textContent = "";
    info.textContent = "Reading direct inputs of the selected materialization…";
    byId("publication-lineage").hidden = false;
    byId("lineage-title").focus();
    try {
      const data = await post("/query", {query: "materialization-dependencies", id: binding.materialization_id}, false, request.signal);
      if (lineageRequest !== request) return;
      if (data.materialization_id !== binding.materialization_id || data.result_id !== binding.result_id ||
          data.scope !== "DIRECT_OBSERVED_DATA_INPUTS" || data.dependency_precision !== "WHOLE_PRODUCING_TASK") {
        throw new Error("Unexpected native dependency response");
      }
      const count = Object.keys(data.inputs).length;
      // Keep the exact native proof, not the dependency reader's non-claims
      // about checks/publication (the accepted binding is shown separately).
      fields.textContent = JSON.stringify({
        materialization_id: data.materialization_id, result_id: data.result_id,
        producer_command_id: data.producer_command_id, task_path: data.task_path,
        output_name: data.output_name, partition: data.partition,
        dependency_read_cut: data.read_cut, named_inputs: data.inputs,
      }, null, 2);
      fields.hidden = false;
      const scope = "These are inputs of the whole producing task, not a current-head, upstream publication, or health view.";
      info.textContent = count === 0 ? `No direct consumed data inputs. ${scope}` :
        `${count} named direct consumed data ${count === 1 ? "input" : "inputs"}. ${scope}`;
    } catch (error) {
      if (lineageRequest !== request) return;
      const code = error.message;
      info.textContent = code === "RESOURCE_LIMIT" ? "Direct inputs exceed the inspection budget. No partial lineage shown." :
        ["UNSUPPORTED_QUERY", "UNSUPPORTED_STORE_CONTRACT", "ASSET_RECORD_KIND_MISMATCH"].includes(code) ?
          `Direct input inspection is unsupported (${code}).` : `Direct inputs unavailable (${code}).`;
    } finally {
      if (lineageRequest === request) lineageRequest = null;
    }
  });
  action("download", async isCurrent => {
    const blob = await post("/artifact", {workflow: byId("workflow").value, record_id: byId("record").value, digest: byId("digest").value}, true);
    if (!isCurrent()) return;
    const url = URL.createObjectURL(blob);
    const link = document.createElement("a");
    link.href = url; link.download = "rustflow-artifact.bin";
    link.click(); setTimeout(() => URL.revokeObjectURL(url), 1000);
    status("Attachment downloaded");
  });
})();
