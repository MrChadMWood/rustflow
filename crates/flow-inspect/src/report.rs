//! Static offline report: every retained string is escaped data, never markup.
use flow_model::{Error, identity, profile::OperationalProfile};
use serde_json::Value;
use std::io::{BufWriter, Write};

fn escaped(output: &mut impl Write, bytes: &[u8]) -> Result<(), Error> {
    for byte in bytes {
        let text: &[u8] = match byte {
            b'&' => b"&amp;",
            b'<' => b"&lt;",
            b'>' => b"&gt;",
            b'\"' => b"&quot;",
            _ => std::slice::from_ref(byte),
        };
        output.write_all(text).map_err(|_| Error("ARCHIVE_IO"))?;
    }
    Ok(())
}

pub fn write(output: impl Write, view: &Value, profile: &OperationalProfile) -> Result<(), Error> {
    let bytes = identity::canonical(view, profile.limits)?;
    // Includes worst-case escaping, the table and fixed renderer text. The
    // archive parser already bounds task count and metadata; no active assets.
    let mut bound = bytes
        .len()
        .checked_mul(12)
        .and_then(|n| n.checked_add(4096))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    // Output rows repeat task paths; account for that amplification and the
    // additional fixed table markup before emitting anything.
    for (path, task) in view["tasks"].as_object().ok_or(Error("INVALID_ARCHIVE"))? {
        let slots = task["outputs"]
            .as_object()
            .ok_or(Error("INVALID_ARCHIVE"))?
            .len();
        let row = path
            .len()
            .checked_mul(6)
            .and_then(|n| n.checked_add(256))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        bound = bound
            .checked_add(row.checked_mul(slots).ok_or(Error("RESOURCE_LIMIT"))?)
            .ok_or(Error("RESOURCE_LIMIT"))?;
    }
    let inventory = view["payloads"]
        .as_array()
        .ok_or(Error("INVALID_ARCHIVE"))?
        .len();
    bound = bound
        .checked_add(inventory.checked_mul(256).ok_or(Error("RESOURCE_LIMIT"))?)
        .ok_or(Error("RESOURCE_LIMIT"))?;
    if bound > profile.limit("staging_bytes")? {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let mut output = BufWriter::new(output);
    output.write_all(b"<!doctype html><html lang=\"en\"><meta charset=\"utf-8\"><meta http-equiv=\"Content-Security-Policy\" content=\"default-src 'none'\"><title>RustFlow passive archive</title><h1>Recorded workflow</h1><p>Checksum integrity is not authenticity. Recorded outputs are not correctness oracles. This archive grants no execution authority.</p><h2>Workflow identity</h2><p>").map_err(|_| Error("ARCHIVE_IO"))?;
    escaped(
        &mut output,
        view["workflow_id"]
            .as_str()
            .ok_or(Error("INVALID_ARCHIVE"))?
            .as_bytes(),
    )?;
    output
        .write_all(b"</p><h2>Recorded outcome</h2><p>")
        .map_err(|_| Error("ARCHIVE_IO"))?;
    escaped(
        &mut output,
        view["terminal"]["execution"]
            .as_str()
            .unwrap_or("NO_TERMINAL_AT_CUT")
            .as_bytes(),
    )?;
    output.write_all(b"</p><table><caption>Selected tasks at recorded cut</caption><thead><tr><th>Task</th><th>Command identity</th><th>Outcome</th></tr></thead><tbody>").map_err(|_| Error("ARCHIVE_IO"))?;
    for (path, command) in view["initial"]["task_commands"]
        .as_object()
        .ok_or(Error("INVALID_ARCHIVE"))?
    {
        output
            .write_all(b"<tr><td>")
            .map_err(|_| Error("ARCHIVE_IO"))?;
        escaped(&mut output, path.as_bytes())?;
        output
            .write_all(b"</td><td>")
            .map_err(|_| Error("ARCHIVE_IO"))?;
        escaped(
            &mut output,
            command.as_str().ok_or(Error("INVALID_ARCHIVE"))?.as_bytes(),
        )?;
        output
            .write_all(b"</td><td>")
            .map_err(|_| Error("ARCHIVE_IO"))?;
        escaped(
            &mut output,
            view["tasks"][path]["execution"]
                .as_str()
                .unwrap_or("UNRESOLVED_AT_CUT")
                .as_bytes(),
        )?;
        output
            .write_all(b"</td></tr>")
            .map_err(|_| Error("ARCHIVE_IO"))?;
    }
    output.write_all(b"</tbody></table><h2>Recorded outputs</h2><p>Only output slots recorded at the cut are listed. An absent slot is not an omitted payload.</p><table><caption>Recorded output identities</caption><thead><tr><th scope=\"col\">Task</th><th scope=\"col\">Slot</th><th scope=\"col\">Presence</th><th scope=\"col\">Result identity</th></tr></thead><tbody>").map_err(|_| Error("ARCHIVE_IO"))?;
    for (path, task) in view["tasks"].as_object().ok_or(Error("INVALID_ARCHIVE"))? {
        for (name, slot) in task["outputs"]
            .as_object()
            .ok_or(Error("INVALID_ARCHIVE"))?
        {
            output
                .write_all(b"<tr><td>")
                .map_err(|_| Error("ARCHIVE_IO"))?;
            escaped(&mut output, path.as_bytes())?;
            output
                .write_all(b"</td><td>")
                .map_err(|_| Error("ARCHIVE_IO"))?;
            escaped(&mut output, name.as_bytes())?;
            output
                .write_all(b"</td><td>")
                .map_err(|_| Error("ARCHIVE_IO"))?;
            escaped(
                &mut output,
                slot["presence"]
                    .as_str()
                    .ok_or(Error("INVALID_ARCHIVE"))?
                    .as_bytes(),
            )?;
            output
                .write_all(b"</td><td>")
                .map_err(|_| Error("ARCHIVE_IO"))?;
            escaped(
                &mut output,
                slot["result"]["record_id"]
                    .as_str()
                    .unwrap_or("—")
                    .as_bytes(),
            )?;
            output
                .write_all(b"</td></tr>")
                .map_err(|_| Error("ARCHIVE_IO"))?;
        }
    }
    output.write_all(b"</tbody></table><h2>Capture inventory</h2><p>Payloads not selected by capture policy are omitted, not absent outputs.</p><table><caption>Included and omitted payloads</caption><thead><tr><th scope=\"col\">Role</th><th scope=\"col\">Path</th><th scope=\"col\">Digest</th><th scope=\"col\">Bytes</th><th scope=\"col\">Capture</th><th scope=\"col\">Reason</th></tr></thead><tbody>").map_err(|_| Error("ARCHIVE_IO"))?;
    for payload in view["payloads"]
        .as_array()
        .ok_or(Error("INVALID_ARCHIVE"))?
    {
        output.write_all(b"<tr>").map_err(|_| Error("ARCHIVE_IO"))?;
        for field in ["role", "path", "digest", "size"] {
            output.write_all(b"<td>").map_err(|_| Error("ARCHIVE_IO"))?;
            escaped(
                &mut output,
                payload[field]
                    .as_str()
                    .ok_or(Error("INVALID_ARCHIVE"))?
                    .as_bytes(),
            )?;
            output
                .write_all(b"</td>")
                .map_err(|_| Error("ARCHIVE_IO"))?;
        }
        output
            .write_all(
                if payload["included"]
                    .as_bool()
                    .ok_or(Error("INVALID_ARCHIVE"))?
                {
                    b"<td>INCLUDED</td><td>"
                } else {
                    b"<td>OMITTED</td><td>"
                },
            )
            .map_err(|_| Error("ARCHIVE_IO"))?;
        escaped(
            &mut output,
            payload["reason"]
                .as_str()
                .ok_or(Error("INVALID_ARCHIVE"))?
                .as_bytes(),
        )?;
        output
            .write_all(b"</td></tr>")
            .map_err(|_| Error("ARCHIVE_IO"))?;
    }
    output.write_all(b"</tbody></table><h2>Exact graph, outcomes, record identities and capture inventory</h2><pre>").map_err(|_| Error("ARCHIVE_IO"))?;
    escaped(&mut output, &bytes)?;
    output
        .write_all(b"</pre></html>\n")
        .and_then(|()| output.flush())
        .map_err(|_| Error("ARCHIVE_IO"))
}
