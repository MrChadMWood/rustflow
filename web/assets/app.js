"use strict";
(() => {
  let capability = "";
  let pageQuery = null;
  let cursor = null;
  const byId = id => document.getElementById(id);
  const status = message => { byId("status").textContent = message; };
  const detail = data => {
    byId("detail").textContent = JSON.stringify(data, null, 2);
    byId("detail-title").focus();
  };
  async function post(path, body, download = false) {
    if (!capability) throw new Error("Enter the session capability first");
    const response = await fetch(path, {method: "POST", credentials: "omit", cache: "no-store",
      redirect: "error", referrerPolicy: "no-referrer",
      headers: {"Content-Type": "application/json", "X-Flow-Capability": capability},
      body: JSON.stringify(body)});
    if (!response.ok) throw new Error("Request rejected or session expired");
    if (download && response.headers.get("content-type") === "application/octet-stream") return response.blob();
    const data = await response.json();
    if (data.error) throw new Error(data.error);
    if (download) throw new Error("Artifact unavailable");
    return data;
  }
  function action(id, fn) {
    byId(id).addEventListener("submit", async event => {
      event.preventDefault();
      const button = event.target.querySelector("button");
      button.disabled = true;
      try { await fn(); } catch (error) { status(error.message); }
      finally { button.disabled = false; }
    });
  }
  action("login", async () => {
    capability = byId("capability").value;
    byId("capability").value = "";
    try {
      const data = await post("/session", {});
      status(`${data.status}; finite session expires at ${data.expires_unix_ms} Unix milliseconds`);
    } catch (error) { capability = ""; throw error; }
  });
  byId("forget").addEventListener("click", () => {
    capability = ""; cursor = null; pageQuery = null;
    byId("next").disabled = true;
    byId("rows").replaceChildren(); byId("detail").textContent = "No selection";
    status("Capability forgotten"); byId("capability").focus();
  });
  action("inspect", async () => {
    const query = byId("query").value;
    const data = await post("/query", query === "summary" ? {query} : {query, id: byId("entity").value});
    detail(data); status("Native read complete");
  });
  async function page() {
    const data = await post("/query", {...pageQuery, cursor});
    cursor = data.next_cursor;
    byId("next").disabled = !cursor;
    byId("page-info").textContent = `${data.rows.length} rows on this page; ${data.total} total. Cut ${data.context.read_cut}. ${data.scope}.`;
    byId("rows").replaceChildren();
    for (const row of data.rows) {
      const tr = document.createElement("tr");
      const identity = document.createElement("td");
      identity.textContent = row.id || row.digest || "Record";
      const td = document.createElement("td");
      const button = document.createElement("button");
      button.type = "button"; button.textContent = "Show detail";
      button.addEventListener("click", () => detail(row));
      td.append(button); tr.append(identity, td); byId("rows").append(tr);
    }
    status("Native page complete");
  }
  action("pages", async () => {
    cursor = null;
    pageQuery = {query: "page", workflow: byId("workflow").value, section: byId("section").value, limit: Number(byId("limit").value)};
    await page();
  });
  byId("next").addEventListener("click", async () => {
    byId("next").disabled = true;
    try { await page(); } catch (error) { status(error.message); }
  });
  action("download", async () => {
    const blob = await post("/artifact", {workflow: byId("workflow").value, record_id: byId("record").value, digest: byId("digest").value}, true);
    const url = URL.createObjectURL(blob);
    const link = document.createElement("a");
    link.href = url; link.download = "rustflow-artifact.bin";
    link.click(); setTimeout(() => URL.revokeObjectURL(url), 1000);
    status("Attachment downloaded");
  });
})();
