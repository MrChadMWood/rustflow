//! Explicit installed passive validation. Only the supplied YAML file is read.
use flow_frontends::{Admission, Failure, Limits, Mode};
use std::{
    ffi::OsString,
    io::{Read, Write},
    path::Path,
    process::ExitCode,
};

const SOURCE_BYTES: usize = 64 * 1024;
const ADMISSION: Admission = Admission {
    parser: Limits {
        bytes: SOURCE_BYTES,
        depth: 16,
        events: 32 * 1024,
        key_bytes: 1024,
        scalar_bytes: SOURCE_BYTES,
        work: 2 * 1024 * 1024,
    },
    integer_digits: 4096,
    retained_bytes: 16 * 1024 * 1024,
    nodes: 32 * 1024,
    response_bytes: 512 * 1024,
    schema_work: 2 * 1024 * 1024,
};

pub(super) fn execute(args: &[OsString]) -> ExitCode {
    match validate(args) {
        Ok(report) => ExitCode::from(if writeln!(std::io::stdout().lock(), "{report}").is_ok() {
            0
        } else {
            1
        }),
        Err(error) => {
            eprintln!("{}", error.diagnostic.as_deref().unwrap_or(error.code));
            ExitCode::from(flow_model::command::exit_code(&[flow_model::Error(
                error.code,
            )]))
        }
    }
}

fn validate(args: &[OsString]) -> Result<String, Failure> {
    let fail = |code| Failure {
        code,
        diagnostic: None,
    };
    let [path] = args else {
        return Err(fail("INVALID_ARGUMENTS"));
    };
    let mut bytes = Vec::new();
    flow_runtime::source::open_regular(Path::new(path))
        .map_err(|error| fail(error.0))?
        .take((SOURCE_BYTES + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(|_| fail("READ_FAILED"))?;
    if bytes.len() > SOURCE_BYTES {
        return Err(fail("RESOURCE_LIMIT"));
    }
    let source = std::str::from_utf8(&bytes).map_err(|_| fail("INVALID_UTF8"))?;
    flow_frontends::validate(source, Mode::AssetWorkflow, ADMISSION)
}
