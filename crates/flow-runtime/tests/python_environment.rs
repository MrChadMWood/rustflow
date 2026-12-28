#![cfg(unix)]

use flow_runtime::python_environment::PythonEnvironment;
use serde_json::{Value, json};
use std::{
    fs,
    os::unix::fs::DirBuilderExt,
    path::PathBuf,
    process::Command,
    time::{SystemTime, UNIX_EPOCH},
};

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        let nonce = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        let root = std::env::temp_dir().join(format!(
            "rustflow python env {} {}",
            std::process::id(),
            nonce.as_nanos()
        ));
        fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
        Self(root)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn stdout(command: &mut Command) -> Vec<u8> {
    let output = command.output().expect("launch local Python");
    assert!(
        output.status.success(),
        "Python exited with {}: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    output.stdout
}

#[test]
fn ordinary_python_and_symlinked_venv_run_without_activation() {
    let fixture = Fixture::new();
    // PATH is only used by the fixture to find an already-installed Python.
    let base_path = stdout(Command::new("python3").args([
        "-I",
        "-c",
        "import sys; print(sys._base_executable)",
    ]));
    let base =
        PythonEnvironment::interpreter(String::from_utf8(base_path).unwrap().trim()).unwrap();
    let base_info: Value = serde_json::from_slice(&stdout(&mut base.provenance_command())).unwrap();
    assert_eq!(base_info["venv"], false);

    let root = fixture.0.join("existing venv");
    stdout(
        base.command()
            .args(["-m", "venv", "--without-pip", "--symlinks"])
            .arg(&root),
    );
    let venv = PythonEnvironment::venv(&root).unwrap();
    assert_eq!(venv.executable(), root.join("bin/python"));
    assert!(
        fs::symlink_metadata(venv.executable())
            .unwrap()
            .is_symlink()
    );

    let venv_info: Value = serde_json::from_slice(&stdout(
        venv.provenance_command()
            .current_dir(&fixture.0)
            .env_remove("VIRTUAL_ENV"),
    ))
    .unwrap();
    assert_eq!(venv_info["venv"], true);
    for key in ["implementation", "version", "platform", "machine"] {
        assert!(venv_info[key].as_str().is_some_and(|text| !text.is_empty()));
    }
    assert_eq!(
        venv_info["implementation_version"]
            .as_array()
            .unwrap()
            .len(),
        5
    );
    // The interpreter's diagnostics are independent of the path of the venv.
    let mut expected = base_info;
    expected["venv"] = json!(true);
    assert_eq!(venv_info, expected);

    let purelib = stdout(venv.command().args([
        "-c",
        "import sysconfig; print(sysconfig.get_path('purelib'))",
    ]));
    let purelib = PathBuf::from(String::from_utf8(purelib).unwrap().trim());
    assert!(purelib.starts_with(&root));
    fs::write(purelib.join("rustflow_venv_marker.py"), "answer = 42\n").unwrap();
    fs::write(
        fixture.0.join("ordinary task.py"),
        "from rustflow_venv_marker import answer\nprint(answer)\n",
    )
    .unwrap();
    assert_eq!(
        stdout(
            venv.command()
                .current_dir(&fixture.0)
                .env_remove("VIRTUAL_ENV")
                .arg("ordinary task.py"),
        ),
        b"42\n"
    );
    // The environment configures the interpreter: a PYTHONPATH entry is
    // importable and a PYTHON* setting applies.
    let on_path = fixture.0.join("on path");
    fs::create_dir(&on_path).unwrap();
    fs::write(on_path.join("rustflow_path_marker.py"), "answer = 7\n").unwrap();
    assert_eq!(
        stdout(
            venv.command()
                .env("PYTHONPATH", &on_path)
                .env("PYTHONINTMAXSTRDIGITS", "640")
                .args([
                    "-c",
                    "import sys, rustflow_path_marker as m; \
                     print(m.answer, sys.flags.int_max_str_digits)",
                ]),
        ),
        b"7 640\n"
    );
}

#[test]
fn missing_venv_does_not_fall_back_to_a_system_interpreter() {
    let fixture = Fixture::new();
    let selection = PythonEnvironment::venv(fixture.0.join("absent")).unwrap();
    assert_eq!(
        selection.command().output().unwrap_err().kind(),
        std::io::ErrorKind::NotFound
    );
}
