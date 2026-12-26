//! The optional browser files of a catalog export, from the `rflow-ui`
//! distribution.
//!
//! The engine carries no web files. The `rflow` console finds the installed
//! `rflow_ui` package, checks that its version equals the core version and
//! names its directory in [`UI_DIR`]. This module verifies every served file
//! against the package's SHA-256 manifest before any export uses it. Without
//! the variable an export writes its data only.
use flow_model::{Error, identity};
use flow_store::native_task::history_scope::CatalogFrontend;
use serde_json::Value;
use std::{fs, path::Path, sync::OnceLock};

/// The installed `rflow_ui` package directory, as the console passes it.
pub(crate) const UI_DIR: &str = "RFLOW_UI_DIR";
const MANIFEST: &str = "manifest.json";
const FORMAT: &str = "rflow-ui/1";
/// The single-run reader, served at the export root.
const READER: [(&str, &str); 4] = [
    ("index.html", "catalog/index.html"),
    ("catalog.js", "catalog/catalog.js"),
    ("source.js", "catalog/source.js"),
    ("catalog.css", "catalog/catalog.css"),
];
/// The `rustflow.read/2` web app: the whole frontend of a workspace export.
const APP: [(&str, &str); 4] = [
    ("index.html", "app/index.html"),
    ("app.js", "app/app.js"),
    ("app.css", "app/app.css"),
    ("app-layout.js", "app/app-layout.js"),
];
/// Bounds the reads of an untrusted directory; each shipped file is far smaller.
const MAX_FILE_BYTES: u64 = 1 << 20;
const MAX_MANIFEST_BYTES: u64 = 64 * 1024;
const INVALID: Error = Error("UI_FILES_INVALID");

/// The verified files of one `rflow-ui` package.
pub(crate) struct UiFiles {
    reader: [Vec<u8>; 4],
    app: [Vec<u8>; 4],
}

impl UiFiles {
    /// The single-run reader, written beside a single-run or managed catalog.
    pub(crate) fn reader(&'static self) -> CatalogFrontend {
        let [index_html, catalog_js, source_js, catalog_css] = &self.reader;
        CatalogFrontend {
            index_html,
            catalog_js,
            source_js,
            catalog_css,
        }
    }

    /// The web app, written at the root of a workspace export.
    pub(crate) fn app(&'static self) -> Vec<(&'static str, &'static [u8])> {
        APP.iter()
            .zip(&self.app)
            .map(|((name, _), bytes)| (*name, bytes.as_slice()))
            .collect()
    }
}

/// The verified files of the package the console named, or `None` when it
/// named none (the export then writes its data only). Read and verified once
/// per process; a named package that does not match its manifest refuses.
pub(crate) fn installed() -> Result<Option<&'static UiFiles>, Error> {
    static FILES: OnceLock<Result<Option<UiFiles>, Error>> = OnceLock::new();
    match FILES.get_or_init(|| match std::env::var_os(UI_DIR) {
        Some(dir) => load(Path::new(&dir)).map(Some),
        None => Ok(checkout()),
    }) {
        Ok(files) => Ok(files.as_ref()),
        Err(error) => Err(*error),
    }
}

/// The reader for a managed catalog, once [`installed`] has been checked.
pub(crate) fn reader() -> Option<CatalogFrontend> {
    installed().ok().flatten().map(UiFiles::reader)
}

/// Unit tests read the checkout's files; no shipped engine embeds them.
#[cfg(test)]
fn checkout() -> Option<UiFiles> {
    Some(UiFiles {
        reader: [
            include_bytes!("../../../../../web/catalog/index.html").to_vec(),
            include_bytes!("../../../../../web/catalog/catalog.js").to_vec(),
            include_bytes!("../../../../../web/catalog/source.js").to_vec(),
            include_bytes!("../../../../../web/catalog/catalog.css").to_vec(),
        ],
        app: [
            include_bytes!("../../../../../web/app/dist/index.html").to_vec(),
            include_bytes!("../../../../../web/app/dist/app.js").to_vec(),
            include_bytes!("../../../../../web/app/dist/app.css").to_vec(),
            include_bytes!("../../../../../web/app/dist/app-layout.js").to_vec(),
        ],
    })
}

#[cfg(not(test))]
fn checkout() -> Option<UiFiles> {
    None
}

/// Read `dir`'s manifest and every file it must list, exactly.
fn load(dir: &Path) -> Result<UiFiles, Error> {
    if !dir.is_absolute() {
        return Err(INVALID);
    }
    let manifest: Value =
        serde_json::from_slice(&read_regular(&dir.join(MANIFEST), MAX_MANIFEST_BYTES)?)
            .map_err(|_| INVALID)?;
    if manifest.get("format").and_then(Value::as_str) != Some(FORMAT) {
        return Err(INVALID);
    }
    let listed = manifest
        .get("files")
        .and_then(Value::as_object)
        .ok_or(INVALID)?;
    if listed.len() != READER.len() + APP.len() {
        return Err(INVALID);
    }
    let file = |path: &str| -> Result<Vec<u8>, Error> {
        let entry = listed.get(path).and_then(Value::as_object).ok_or(INVALID)?;
        let (Some(sha256), Some(size), 2) = (
            entry.get("sha256").and_then(Value::as_str),
            entry.get("bytes").and_then(Value::as_u64),
            entry.len(),
        ) else {
            return Err(INVALID);
        };
        let bytes = read_regular(&dir.join(path), MAX_FILE_BYTES)?;
        if bytes.is_empty()
            || bytes.len() as u64 != size
            || identity::hex(&identity::sha256_bytes(&bytes)) != sha256
        {
            return Err(INVALID);
        }
        Ok(bytes)
    };
    let mut reader: [Vec<u8>; 4] = Default::default();
    for (slot, (_, path)) in reader.iter_mut().zip(READER) {
        *slot = file(path)?;
    }
    let mut app: [Vec<u8>; 4] = Default::default();
    for (slot, (_, path)) in app.iter_mut().zip(APP) {
        *slot = file(path)?;
    }
    Ok(UiFiles { reader, app })
}

/// A regular file (not a link) of at most `max` bytes.
fn read_regular(path: &Path, max: u64) -> Result<Vec<u8>, Error> {
    let metadata = fs::symlink_metadata(path).map_err(|_| INVALID)?;
    if !metadata.is_file() || metadata.len() > max {
        return Err(INVALID);
    }
    let bytes = fs::read(path).map_err(|_| INVALID)?;
    if bytes.len() as u64 != metadata.len() {
        return Err(INVALID);
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn package(dir: &Path) -> Value {
        let files = checkout().unwrap();
        let mut listed = serde_json::Map::new();
        for ((_, path), bytes) in READER
            .iter()
            .zip(&files.reader)
            .chain(APP.iter().zip(&files.app))
        {
            let target = dir.join(path);
            fs::create_dir_all(target.parent().unwrap()).unwrap();
            fs::write(&target, bytes).unwrap();
            listed.insert(
                (*path).into(),
                serde_json::json!({"sha256": identity::hex(&identity::sha256_bytes(bytes)),
                    "bytes": bytes.len()}),
            );
        }
        let manifest = serde_json::json!({"format": FORMAT, "version": "0.1.0", "files": listed});
        fs::write(dir.join(MANIFEST), serde_json::to_vec(&manifest).unwrap()).unwrap();
        manifest
    }

    #[test]
    fn verifies_every_listed_file_against_the_manifest() {
        let scratch = std::env::temp_dir().join(format!("rflow-ui-files-{}", std::process::id()));
        let _ = fs::remove_dir_all(&scratch);
        fs::create_dir(&scratch).unwrap();
        let dir = scratch.as_path();
        let manifest = package(dir);
        let files = load(dir).unwrap();
        assert_eq!(files.reader, checkout().unwrap().reader);
        assert_eq!(files.app, checkout().unwrap().app);
        assert_eq!(load(Path::new("relative")).err(), Some(INVALID));

        // A changed byte, a missing, extra or unlisted file, a link or a
        // different format each refuse.
        let app = dir.join("app/app.js");
        let original = fs::read(&app).unwrap();
        let mut changed = original.clone();
        changed[0] ^= 1;
        fs::write(&app, &changed).unwrap();
        assert_eq!(load(dir).err(), Some(INVALID));
        fs::remove_file(&app).unwrap();
        assert_eq!(load(dir).err(), Some(INVALID));
        std::os::unix::fs::symlink(dir.join("catalog/catalog.js"), &app).unwrap();
        assert_eq!(load(dir).err(), Some(INVALID));
        fs::remove_file(&app).unwrap();
        fs::write(&app, &original).unwrap();
        assert!(load(dir).is_ok());
        for edit in [
            |m: &mut Value| m["format"] = "rflow-ui/2".into(),
            |m: &mut Value| {
                m["files"].as_object_mut().unwrap().remove("app/app.css");
            },
            |m: &mut Value| m["files"]["app/extra.js"] = m["files"]["app/app.js"].clone(),
            |m: &mut Value| m["files"]["app/app.js"]["bytes"] = 1.into(),
            |m: &mut Value| m["files"]["app/app.js"]["mode"] = "x".into(),
        ] {
            let mut edited = manifest.clone();
            edit(&mut edited);
            fs::write(dir.join(MANIFEST), serde_json::to_vec(&edited).unwrap()).unwrap();
            assert_eq!(load(dir).err(), Some(INVALID), "{edited}");
        }
        fs::remove_dir_all(&scratch).unwrap();
    }
}
