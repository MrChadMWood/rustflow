use super::*;
use std::{os::fd::OwnedFd, process::Command, thread};

#[test]
fn streaming_image_hash_matches_known_bytes_and_short_reads() {
    let (mut writer, reader) = UnixStream::pair().unwrap();
    let fd: OwnedFd = reader.into();
    let mut file = File::from(fd);
    let producer = thread::spawn(move || {
        for byte in b"abc" {
            writer.write_all(&[*byte]).unwrap();
            thread::yield_now();
        }
    });
    assert_eq!(
        digest_image(&mut file).unwrap(),
        "sha256:ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
    producer.join().unwrap();
}

#[test]
fn streaming_image_hash_keeps_exact_cap_and_one_byte_over_refusal() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .join(format!(
            "image-cap-{}",
            crate::python::event("command").unwrap()
        ));
    let file = File::create(&path).unwrap();
    file.set_len(IMAGE_CAP).unwrap();
    let mut image = File::open(&path).unwrap();
    let actual = digest_image(&mut image).unwrap();
    let oracle = Command::new("sha256sum").arg(&path).output().unwrap();
    assert!(oracle.status.success());
    let expected = String::from_utf8(oracle.stdout).unwrap();
    assert_eq!(
        actual,
        format!("sha256:{}", expected.split_whitespace().next().unwrap())
    );
    file.set_len(IMAGE_CAP + 1).unwrap();
    assert_eq!(
        digest_image(&mut File::open(&path).unwrap()),
        Err(Error("RESOURCE_LIMIT"))
    );
    std::fs::remove_file(path).unwrap();
}

#[test]
fn streaming_image_hash_preserves_empty_digest_and_read_error() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .join(format!(
            "image-empty-{}",
            crate::python::event("command").unwrap()
        ));
    let mut write_only = File::create(&path).unwrap();
    assert_eq!(digest_image(&mut write_only), Err(Error("INTERPRETER_IO")));
    assert_eq!(
        digest_image(&mut File::open(&path).unwrap()).unwrap(),
        "sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    );
    std::fs::remove_file(path).unwrap();
}
