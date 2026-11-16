use flow_model::identity::BlobHasher;

#[test]
fn streamed_bytes_preserve_sha256_identity_and_exact_count() {
    let mut hasher = BlobHasher::default();
    for bytes in [b"a".as_slice(), b"".as_slice(), b"bc".as_slice()] {
        hasher.update(bytes).unwrap();
    }
    assert_eq!(
        hasher.finish(),
        (
            "sha256:ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad".to_owned(),
            3
        )
    );
}
