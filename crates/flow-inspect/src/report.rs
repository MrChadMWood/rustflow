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
    let bound = bytes
        .len()
        .checked_mul(12)
        .and_then(|n| n.checked_add(4096))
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
    output.write_all(b"</tbody></table><h2>Exact graph, outcomes, record identities and capture inventory</h2><pre>").map_err(|_| Error("ARCHIVE_IO"))?;
    escaped(&mut output, &bytes)?;
    output
        .write_all(b"</pre></html>\n")
        .and_then(|()| output.flush())
        .map_err(|_| Error("ARCHIVE_IO"))
}
