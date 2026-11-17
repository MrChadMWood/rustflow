//! Static offline report: every retained string is escaped data, never markup.
use flow_model::{Error, identity, profile::OperationalProfile};
use serde_json::Value;
use std::io::Write;

pub fn write(
    mut output: impl Write,
    view: &Value,
    profile: &OperationalProfile,
) -> Result<(), Error> {
    let bytes = identity::canonical(view, profile.limits)?;
    output.write_all(b"<!doctype html><html lang=\"en\"><meta charset=\"utf-8\"><meta http-equiv=\"Content-Security-Policy\" content=\"default-src 'none'\"><title>RustFlow passive archive</title><h1>Recorded workflow</h1><p>Checksum integrity is not authenticity. Recorded outputs are not correctness oracles. This archive grants no execution authority.</p><pre>").map_err(|_| Error("ARCHIVE_IO"))?;
    for byte in bytes {
        let escaped: &[u8] = match byte {
            b'&' => b"&amp;",
            b'<' => b"&lt;",
            b'>' => b"&gt;",
            b'\"' => b"&quot;",
            _ => std::slice::from_ref(&byte),
        };
        output.write_all(escaped).map_err(|_| Error("ARCHIVE_IO"))?;
    }
    output
        .write_all(b"</pre></html>\n")
        .map_err(|_| Error("ARCHIVE_IO"))
}
