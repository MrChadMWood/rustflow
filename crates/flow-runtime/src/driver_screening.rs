//! Private delivery-state transition: no independent caller-supplied screening
//! bytes. Raw bytes and one fixed workspace share the redaction-state budget.
use super::DRIVER_SCREEN_WORKSPACE_BYTES as SCREEN_WORKSPACE_BYTES;
use super::{EnvironmentGrants, ResolvedSecrets, SecretBytes};
use crate::task_worker::TaskSession;
use flow_model::{Error, identity};
use flow_store::{ControllerAttestedDriverReport, DriverExecutionLease};
use serde_json::Value;

pub(crate) struct DriverResolvedSecrets {
    secrets: ResolvedSecrets,
    budget: usize,
}
pub(crate) struct DeliveredDriverSecrets {
    secrets: ResolvedSecrets,
    budget: usize,
}

impl EnvironmentGrants {
    pub(crate) fn resolve_driver(
        &self,
        references: &Value,
        budget: usize,
    ) -> Result<DriverResolvedSecrets, Error> {
        if references
            .as_object()
            .is_some_and(|values| values.is_empty())
        {
            return DriverResolvedSecrets::admit(ResolvedSecrets(Vec::new()), budget);
        }
        if references
            .as_object()
            .is_none_or(|values| values.len() != 1 || !values.contains_key("credential"))
        {
            return Err(Error("UNSUPPORTED_PROVIDER_CREDENTIALS"));
        }
        let capacity = budget
            .checked_sub(SCREEN_WORKSPACE_BYTES)
            .filter(|n| *n > 0)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let mut secrets = self.resolve(references, capacity)?;
        for (_, bytes) in &mut secrets.0 {
            bytes.0.shrink_to_fit();
        }
        secrets.0.shrink_to_fit();
        DriverResolvedSecrets::admit(secrets, budget)
    }
}
impl DriverResolvedSecrets {
    fn admit(secrets: ResolvedSecrets, budget: usize) -> Result<Self, Error> {
        if secrets.0.is_empty() {
            return Ok(Self { secrets, budget });
        }
        if secrets.0.len() != 1 || secrets.0[0].0 != "credential" || secrets.0[0].1.0.is_empty() {
            return Err(Error("SECRET_NOT_AUTHORIZED"));
        }
        let workspace = std::mem::size_of::<Self>()
            + secrets.0.capacity() * std::mem::size_of::<(String, SecretBytes)>()
            + secrets.0[0].0.capacity()
            + std::mem::size_of::<identity::BlobHasher>()
            + 32
            + 64;
        if workspace > SCREEN_WORKSPACE_BYTES {
            return Err(Error("RESOURCE_LIMIT"));
        }
        if secrets.0[0]
            .1
            .0
            .capacity()
            .checked_add(SCREEN_WORKSPACE_BYTES)
            .is_none_or(|n| n > budget)
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        Ok(Self { secrets, budget })
    }
    pub(crate) fn deliver(
        self,
        session: &mut TaskSession,
    ) -> Result<DeliveredDriverSecrets, Error> {
        self.deliver_using(|same_owned| session.send_driver_secret(same_owned))
    }
    fn deliver_using(
        self,
        send: impl FnOnce(&ResolvedSecrets) -> Result<(), Error>,
    ) -> Result<DeliveredDriverSecrets, Error> {
        if !self.secrets.0.is_empty() {
            send(&self.secrets)?;
        }
        Ok(DeliveredDriverSecrets {
            secrets: self.secrets,
            budget: self.budget,
        })
    }
}

#[derive(Clone, Copy)]
enum Encoding {
    Hex,
    Base64Url,
    Base64,
}
fn encoded_byte(raw: &[u8], position: usize, encoding: Encoding) -> u8 {
    if matches!(encoding, Encoding::Hex) {
        return b"0123456789abcdef"[if position.is_multiple_of(2) {
            (raw[position / 2] >> 4) as usize
        } else {
            (raw[position / 2] & 15) as usize
        }];
    }
    let base = (position / 4) * 3;
    let a = raw[base];
    let b = raw.get(base + 1).copied().unwrap_or(0);
    let c = raw.get(base + 2).copied().unwrap_or(0);
    let index = match position % 4 {
        0 => a >> 2,
        1 => ((a & 3) << 4) | (b >> 4),
        2 => ((b & 15) << 2) | (c >> 6),
        _ => c & 63,
    };
    let alphabet = if matches!(encoding, Encoding::Base64Url) {
        b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
    } else {
        b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
    };
    alphabet[index as usize]
}
fn encoded_match(text: &[u8], raw: &[u8], encoding: Encoding) -> bool {
    let size = if matches!(encoding, Encoding::Hex) {
        raw.len().checked_mul(2)
    } else {
        raw.len().checked_mul(4).map(|n| n.div_ceil(3))
    };
    let Some(size) = size.filter(|n| *n > 0 && *n <= text.len()) else {
        return false;
    };
    text.windows(size).any(|window| {
        window.iter().enumerate().all(|(position, byte)| {
            let expected = encoded_byte(raw, position, encoding);
            if matches!(encoding, Encoding::Hex) {
                byte.to_ascii_lowercase() == expected
            } else {
                *byte == expected
            }
        })
    })
}
pub(super) fn sensitive(text: &str, raw: &[u8], digest: &[u8; 32]) -> bool {
    let text = text.as_bytes();
    text.windows(raw.len()).any(|part| part == raw)
        || encoded_match(text, digest, Encoding::Hex)
        || [Encoding::Hex, Encoding::Base64Url, Encoding::Base64]
            .iter()
            .any(|kind| encoded_match(text, raw, *kind))
}
struct PrivateDigest([u8; 32]);
impl Drop for PrivateDigest {
    fn drop(&mut self) {
        self.0.fill(0);
    }
}
impl DeliveredDriverSecrets {
    fn screen(&self, proposal: &Value, reporting: &Value) -> Result<(), Error> {
        if self.secrets.0.is_empty() {
            return Ok(());
        }
        let raw = &self.secrets.0[0].1.0;
        if raw
            .capacity()
            .checked_add(SCREEN_WORKSPACE_BYTES)
            .is_none_or(|n| n > self.budget)
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let digest = PrivateDigest(identity::sha256_bytes(raw));
        let check = |text: &str| {
            if sensitive(text, raw, &digest.0) {
                Err(Error("CREDENTIAL_REPORT_REFUSED"))
            } else {
                Ok(())
            }
        };
        let text = |node: &Value| -> Result<(), Error> {
            check(
                node["value"]
                    .as_str()
                    .ok_or(Error("CREDENTIAL_REPORT_REFUSED"))?,
            )
        };
        // The store has already validated the exact metadata-v1 report. Walk its
        // three fixed levels explicitly: no recursive scanner or expanded text
        // encodings/digest strings occupy the reserved screening workspace.
        let slots = proposal["payload"]["entries"]["output_slots"]["items"]
            .as_array()
            .ok_or(Error("CREDENTIAL_REPORT_REFUSED"))?;
        for slot in slots {
            let entries = &slot["entries"];
            let report = &entries["value"]["entries"];
            let name = entries["output_name"]["value"]
                .as_str()
                .ok_or(Error("CREDENTIAL_REPORT_REFUSED"))?;
            let policy = reporting["outputs"]
                .as_array()
                .ok_or(Error("CREDENTIAL_REPORT_REFUSED"))?
                .iter()
                .find(|port| port["name"] == name)
                .ok_or(Error("CREDENTIAL_REPORT_REFUSED"))?;
            let fields: &[&str] = match policy["kind"].as_str() {
                Some("DATA_VERSION") => &["subject_id", "version_id", "byte_count"],
                Some("CHECK") => &["subject_id", "version_id", "status"],
                Some("METRICS") => &["subject_id"],
                _ => return Err(Error("CREDENTIAL_REPORT_REFUSED")),
            };
            for field in fields {
                text(&report[*field])?;
            }
            if policy["kind"] == "METRICS" {
                for metric in policy["metric_names"]
                    .as_array()
                    .ok_or(Error("CREDENTIAL_REPORT_REFUSED"))?
                {
                    text(
                        &report["values"]["entries"]
                            [metric.as_str().ok_or(Error("CREDENTIAL_REPORT_REFUSED"))?],
                    )?;
                }
            }
        }
        Ok(())
    }
    pub(crate) fn attest(
        self,
        lease: DriverExecutionLease,
        proposal: &Value,
        reporting: &Value,
    ) -> Result<ControllerAttestedDriverReport, Error> {
        lease.attest_report(proposal, move |same_proposal| {
            self.screen(same_proposal, reporting)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn reporting() -> Value {
        serde_json::json!({"outputs":[{"name":"data","kind":"DATA_VERSION","metric_names":[]}]})
    }
    fn resolved(bytes: Vec<u8>) -> ResolvedSecrets {
        ResolvedSecrets(vec![("credential".into(), SecretBytes(bytes))])
    }
    #[test]
    fn screening_state_reserves_workspace_and_refuses_over_budget_capacity() {
        assert!(DriverResolvedSecrets::admit(resolved(vec![b'x'; 512]), 1024).is_ok());
        assert!(matches!(
            DriverResolvedSecrets::admit(resolved(vec![b'x'; 513]), 1024),
            Err(Error("RESOURCE_LIMIT"))
        ));
        let mut overallocated = Vec::with_capacity(600);
        overallocated.extend_from_slice(b"short");
        assert!(matches!(
            DriverResolvedSecrets::admit(resolved(overallocated), 1024),
            Err(Error("RESOURCE_LIMIT"))
        ));
    }
    #[test]
    fn native_scanner_refuses_independent_known_vectors_without_expanded_pattern_storage() {
        let raw = b"hello";
        let delivered = DeliveredDriverSecrets {
            secrets: resolved(raw.to_vec()),
            budget: 1024,
        };
        for token in [
            "hello",
            "68656C6C6F",
            "aGVsbG8",
            "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824",
        ] {
            let frame = serde_json::json!({"payload":{"entries":{"output_slots":{"items":[{"entries":{"output_name":{"value":"data"},"value":{"tag":"map","entries":{"subject_id":{"tag":"text","value":"public"},"version_id":{"tag":"text","value":token},"byte_count":{"tag":"text","value":"8"}}}}}]}}}});
            assert_eq!(
                delivered.screen(&frame, &reporting()),
                Err(Error("CREDENTIAL_REPORT_REFUSED"))
            );
        }
        assert_eq!(
            delivered.screen(
                &serde_json::json!({"payload":{"entries":{"output_slots":{"items":[]}}}}),
                &reporting()
            ),
            Ok(())
        );
    }
    #[test]
    fn workspace_refuses_before_unavailable_environment_lookup() {
        let name = "RUSTFLOW_SCREEN_WORKSPACE_NEGATIVE_1F89E72";
        assert!(std::env::var_os(name).is_none());
        let limits = flow_model::Limits {
            bytes: 16384,
            depth: 16,
            nodes: 1024,
            integer_digits: 32,
        };
        let grants=EnvironmentGrants::new(&serde_json::json!([{"reference_id":"credential","capability_scope":"account-a","environment_name":name}]),limits).unwrap();
        assert_eq!(grants.resolve_driver(&serde_json::json!({"credential":{"reference_id":"credential","capability_scope":"account-a"}}),SCREEN_WORKSPACE_BYTES).err(),Some(Error("RESOURCE_LIMIT")));
    }
    #[test]
    fn streaming_base64_matches_independent_tail_and_alphabet_vectors() {
        for (raw, encoded) in [
            (b"f".as_slice(), "Zg"),
            (b"fo", "Zm8"),
            (b"foo", "Zm9v"),
            (b"foob", "Zm9vYg"),
            (b"fooba", "Zm9vYmE"),
            (b"foobar", "Zm9vYmFy"),
        ] {
            assert!(encoded_match(encoded.as_bytes(), raw, Encoding::Base64Url));
        }
        assert!(encoded_match(b"+/8", &[251, 255], Encoding::Base64));
        assert!(encoded_match(b"-_8", &[251, 255], Encoding::Base64Url));
        assert!(!encoded_match(b"+/8", &[251, 255], Encoding::Base64Url));
        assert!(!encoded_match(b"-_8", &[251, 255], Encoding::Base64));
    }
    #[test]
    fn unrelated_screening_bytes_cannot_replace_material_owned_by_successful_delivery() {
        let wrong = resolved(b"unrelated-screening-bytes".to_vec());
        let actual = resolved(b"actual-delivered-secret".to_vec());
        let delivered = DriverResolvedSecrets::admit(actual, 1024)
            .unwrap()
            .deliver_using(|same_owned| {
                let frame = same_owned.frame(
                    &serde_json::json!({}),
                    &serde_json::json!({}),
                    &serde_json::json!({}),
                );
                assert_eq!(frame.0["values"]["credential"], "actual-delivered-secret");
                assert_ne!(
                    frame.0["values"]["credential"],
                    String::from_utf8_lossy(&wrong.0[0].1.0).as_ref()
                );
                Ok(())
            })
            .unwrap();
        let frame = serde_json::json!({"payload":{"entries":{"output_slots":{"items":[{"entries":{"output_name":{"value":"data"},"value":{"entries":{"subject_id":{"value":"public"},"version_id":{"value":"actual-delivered-secret"},"byte_count":{"value":"8"}}}}}]}}}});
        assert_eq!(
            delivered.screen(&frame, &reporting()),
            Err(Error("CREDENTIAL_REPORT_REFUSED"))
        );
        // No API takes `wrong` as a substitute: the delivered allocation is private.
    }
    #[test]
    fn many_small_references_and_failed_delivery_never_create_screening_authority() {
        let references = serde_json::json!({"a":{"reference_id":"a","capability_scope":"x"},"b":{"reference_id":"b","capability_scope":"x"}});
        assert!(matches!(
            EnvironmentGrants::default().resolve_driver(&references, 1024),
            Err(Error("UNSUPPORTED_PROVIDER_CREDENTIALS"))
        ));
        let result = DriverResolvedSecrets::admit(resolved(b"actual".to_vec()), 1024)
            .unwrap()
            .deliver_using(|_| Err(Error("IPC_IO")));
        assert!(matches!(result, Err(Error("IPC_IO"))));
    }
}
