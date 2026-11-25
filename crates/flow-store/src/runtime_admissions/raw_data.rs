//! Immutable admission DATA, not proof, freshness or execution authority.
//! No implicit candidate parsing, owned conversion, Value deref or memo entry.
use super::*;
use std::sync::Arc;

/// Original canonical bytes and already-decoded native binding, shared as one
/// owner. Cloning neither copies bytes nor clones the binding's owned strings.
#[derive(Clone)]
pub(in crate::workspace) struct RawAdmissionData {
    inner: Arc<Inner>,
}

struct Inner {
    canonical: identity::CanonicalValue,
    source_limits: flow_model::Limits,
    // Keep the decoded binding with the immutable bytes; no production
    // consumer has been changed to use it in place of current-limit validation.
    _decoded_binding: Binding,
}

impl std::fmt::Debug for RawAdmissionData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RawAdmissionData")
            .field("encoded_len", &self.encoded_len())
            .finish_non_exhaustive()
    }
}

impl RawAdmissionData {
    /// Private to the admission module: production calls only after the shared
    /// kernel's native gates. CanonicalValue itself verifies ONLY encoding and
    /// all four SOURCE limits; constructing this DATA never mints authority.
    pub(super) fn from_verified_read(
        bytes: Vec<u8>,
        source_limits: flow_model::Limits,
        binding: Binding,
    ) -> Result<Self, Error> {
        let canonical = identity::CanonicalValue::from_canonical_bytes(bytes, source_limits)
            .map_err(|_| Error("CORRUPT_STORE"))?;
        Ok(Self {
            inner: Arc::new(Inner {
                canonical,
                source_limits,
                _decoded_binding: binding,
            }),
        })
    }

    pub(in crate::workspace) fn view(&self) -> json_read::JsonRead<'_> {
        json_read::JsonRead::Canonical {
            raw: self.as_bytes(),
            limits: self.source_limits(),
        }
    }

    /// A prior native read's decoded data. If a consumer formerly parsed this
    /// binding under CURRENT profile limits, it must still revalidate there.
    #[cfg(test)]
    pub(super) fn binding(&self) -> &Binding {
        &self.inner._decoded_binding
    }

    pub(in crate::workspace) fn as_bytes(&self) -> &[u8] {
        self.inner.canonical.as_bytes()
    }

    pub(in crate::workspace) fn encoded_len(&self) -> usize {
        self.as_bytes().len()
    }

    pub(in crate::workspace) fn source_limits(&self) -> flow_model::Limits {
        self.inner.source_limits
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limits() -> flow_model::Limits {
        flow_model::Limits {
            bytes: 4096,
            nodes: 256,
            depth: 16,
            integer_digits: 32,
        }
    }

    // Syntax/data only: no permission factories, fake store facts, admission
    // schema or native positive. The module-private constructor is exercised
    // here solely to check representation and ownership.
    fn binding() -> Binding {
        let id = |domain| format!("{domain}:r128:{}", "0".repeat(32));
        Binding {
            channel_id: id("channel"),
            incarnation: id("incarnation"),
            owner_generation: 1,
            run_id: id("run"),
            attempt_id: id("attempt"),
            segment_id: id("segment"),
            task_path: "task".to_owned(),
        }
    }

    #[test]
    fn clone_shares_bytes_and_decoded_binding_without_hydration() {
        let binding = binding();
        binding.validate(limits()).unwrap();
        let original_binding = binding.task_path.as_ptr();
        let bytes = b"{\"present\":null,\"text\":\"escaped\\n\"}".to_vec();
        let original_bytes = bytes.as_ptr();
        let data = RawAdmissionData::from_verified_read(bytes, limits(), binding).unwrap();
        let clone = data.clone();
        assert!(Arc::ptr_eq(&data.inner, &clone.inner));
        assert_eq!(clone.as_bytes().as_ptr(), original_bytes);
        assert_eq!(clone.binding().task_path.as_ptr(), original_binding);
        assert!(std::ptr::eq(data.binding(), clone.binding()));
        assert_eq!(clone.source_limits().nodes, limits().nodes);
        assert!(clone.view().member("missing").unwrap().is_none());
        assert!(clone.view().member("present").unwrap().unwrap().is_null());
        assert_eq!(
            format!("{clone:?}"),
            format!(
                "RawAdmissionData {{ encoded_len: {}, .. }}",
                clone.encoded_len()
            )
        );
        drop(data);
        assert_eq!(clone.binding().task_path, "task");
        // Explicit test-only parse/serialization verifies exact raw content;
        // neither operation is an accessor on the raw production type.
        let parsed = json::parse(clone.as_bytes(), limits()).unwrap();
        assert_eq!(
            identity::canonical(&parsed, limits()).unwrap(),
            clone.as_bytes()
        );
    }

    #[test]
    fn construction_does_not_accept_unvalidated_or_overlimit_bytes() {
        for bytes in [b"{\"x\":0,\"x\":1}".as_slice(), b" {\"x\":0}", b"{\"x\":"] {
            assert_eq!(
                RawAdmissionData::from_verified_read(bytes.to_vec(), limits(), binding())
                    .unwrap_err()
                    .0,
                "CORRUPT_STORE"
            );
        }
        for source_limits in [
            flow_model::Limits {
                bytes: 3,
                ..limits()
            },
            flow_model::Limits {
                nodes: 1,
                ..limits()
            },
            flow_model::Limits {
                depth: 1,
                ..limits()
            },
            flow_model::Limits {
                // This is a valid-Limits gate, not a JSON-number digit cap.
                // Structural JSON numbers retain the existing serde semantics.
                integer_digits: 0,
                ..limits()
            },
        ] {
            assert_eq!(
                RawAdmissionData::from_verified_read(
                    b"{\"x\":[123]}".to_vec(),
                    source_limits,
                    binding()
                )
                .unwrap_err()
                .0,
                "CORRUPT_STORE"
            );
        }
    }
}
