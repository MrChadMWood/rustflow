use super::{ProviderUploadOutcome::*, *};
use crate::provider_ipc::{MAX_BYTES, test_support::*};
use rustix::{
    fd::AsFd,
    fs::{self, SealFlags, SeekFrom},
    io::Errno,
};
use std::time::Duration;

#[test]
fn preflight_pins_storage_identity_and_frozen_length() {
    let endpoint = ProviderUploadEndpoint::new(
        Path::new("/unused/socket"),
        ProviderUploadRoles {
            provider_uid: 1,
            caller_uid: 2,
            task_uid: 3,
        },
        "workspace",
        "bucket",
    )
    .unwrap();
    let digest = format!("sha256:{}", "ab".repeat(32));
    let identity = ProviderUploadIdentity {
        workspace: "workspace",
        bucket: "bucket",
        blob_digest: &digest,
        byte_count: 4,
    };
    let source = sealed("native-rfu-prepare", 0o600, SEALS);
    let partial = sealed(
        "native-rfu-partial",
        0o600,
        SEALS.difference(SealFlags::WRITE),
    );
    let public = sealed("native-rfu-public", 0o644, SEALS);
    let frame = endpoint.prepare(source.as_fd(), &identity, soon()).unwrap();
    assert_eq!(&frame[..4], b"RFU1");
    assert_eq!(frame[4..36], [0xab; 32]);
    assert_eq!(frame[36..], 4_u64.to_be_bytes());
    for (fd, invalid, deadline) in [
        (
            &source,
            ProviderUploadIdentity {
                workspace: "other",
                ..identity
            },
            soon(),
        ),
        (
            &source,
            ProviderUploadIdentity {
                bucket: "other",
                ..identity
            },
            soon(),
        ),
        (
            &source,
            ProviderUploadIdentity {
                blob_digest: "sha256:invalid",
                ..identity
            },
            soon(),
        ),
        (
            &source,
            ProviderUploadIdentity {
                blob_digest: &format!("sha256:{}", "AB".repeat(32)),
                ..identity
            },
            soon(),
        ),
        (
            &source,
            ProviderUploadIdentity {
                byte_count: MAX_BYTES + 1,
                ..identity
            },
            soon(),
        ),
        (
            &source,
            ProviderUploadIdentity {
                byte_count: 3,
                ..identity
            },
            soon(),
        ),
        (&source, identity, Instant::now()),
        (
            &partial,
            ProviderUploadIdentity {
                workspace: "workspace",
                bucket: "bucket",
                blob_digest: &digest,
                byte_count: 4,
            },
            soon(),
        ),
        (
            &public,
            ProviderUploadIdentity {
                workspace: "workspace",
                bucket: "bucket",
                blob_digest: &digest,
                byte_count: 4,
            },
            soon(),
        ),
    ] {
        assert!(endpoint.prepare(fd.as_fd(), &invalid, deadline).is_err());
    }
}

#[test]
fn exact_acknowledgments_only_and_no_reply_descriptors() {
    let name = "native-rfu-unwanted";
    let extra = sealed(name, 0o600, SEALS);
    let mut max = b"RFR1S".to_vec();
    max.extend([b'a'; MAX_VERSION]);
    let mut oversized = max.clone();
    oversized.push(b'a');
    for (packet, rights, outcome) in [
        (&b"RFR1R"[..], 0, Rejected),
        (
            b"RFR1Sv1~+/=-_.",
            0,
            ProvisionalVersion("v1~+/=-_.".to_owned()),
        ),
        (&max, 0, ProvisionalVersion("a".repeat(MAX_VERSION))),
        (&oversized, 0, OutcomeUnknown),
        (b"RFR1R", 1, OutcomeUnknown),
        (b"RFR1Sactual", 1, OutcomeUnknown),
        (b"RFR1Sactual", 16, OutcomeUnknown),
        (&oversized, 16, OutcomeUnknown),
        (b"RFR1Rx", 0, OutcomeUnknown),
        (b"RFR1U", 0, OutcomeUnknown),
        (b"RFR1S", 0, OutcomeUnknown),
        (b"RFR1Snull", 0, OutcomeUnknown),
        (b"RFR1Sx%", 0, OutcomeUnknown),
        (b"RFR1S\xff", 0, OutcomeUnknown),
        (b"RFG2Dactual", 0, OutcomeUnknown),
    ] {
        let (caller, provider) = pair();
        send_packet(&provider, packet, &vec![&extra; rights]);
        assert_eq!(receive(&caller, soon()), outcome);
        assert_eq!(fd_count(name), 1);
    }
    let (caller, provider) = pair();
    send_packet(&provider, b"RFR1R", &[]);
    assert_eq!(receive(&caller, Instant::now()), OutcomeUnknown);
}

#[test]
fn one_send_passes_one_fd_and_silence_or_send_failure_is_unknown() {
    let name = "native-rfu-exchange";
    let source = sealed(name, 0o600, SEALS);
    let packet = request_header(b"RFU1", &format!("sha256:{}", "10".repeat(32)), 4).unwrap();
    let (caller, provider) = pair();
    let deadline = Instant::now() + Duration::from_millis(30);
    assert_eq!(
        exchange(&caller, source.as_fd(), &packet, deadline),
        OutcomeUnknown
    );
    assert!(Instant::now() >= deadline);
    let mut buffer = [0; REPLY_HEADER + MAX_VERSION];
    let (actual, descriptor) = receive_packet(&provider, &mut buffer, soon()).unwrap();
    assert_eq!(actual, packet);
    let descriptor = descriptor.unwrap();
    check_descriptor(&descriptor, 4).unwrap();
    assert_eq!(fd_count(name), 2);
    drop(descriptor);
    assert_eq!(
        net::recv(&provider, &mut buffer, net::RecvFlags::empty()),
        Err(Errno::AGAIN)
    );
    assert_eq!(fs::seek(&source, SeekFrom::Current(0)).unwrap(), 4);
    assert_eq!(fd_count(name), 1);
    drop(provider);
    assert_eq!(
        exchange(&caller, source.as_fd(), &packet, soon()),
        OutcomeUnknown
    );
    assert_eq!(
        exchange(&caller, source.as_fd(), &packet, Instant::now()),
        NotSent
    );
}
