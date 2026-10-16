# LocalFlow — Final Architecture Package

**Readiness: `READY_WITH_SCOPED_BLOCKERS`.** This is a design handoff against unchanged TRS 1.1-final, not an implementation or release qualification.

Start with [ARCHITECTURE_HANDOFF_FINAL.md](ARCHITECTURE_HANDOFF_FINAL.md). It names the source authority, exact reading order, recommended topology, interfaces, freeze sequence, required spikes, operator decisions and prohibited reinterpretations. For a new TDD session, use that handoff and the bounded [context packet](supporting/TDD_CONTEXT_PACKET.md), then load the relevant architecture section and exact TRS criteria.

| Required artifact | Purpose |
|---|---|
| [ARCHITECTURE_FINAL.md](ARCHITECTURE_FINAL.md) | Final contracts, complete topology and four additional flow/sequence diagrams; sixteen reading slices |
| [architecture_decision_matrix_FINAL.csv](architecture_decision_matrix_FINAL.csv) | 34 decisions, 69 alternatives, trade-offs, risks and closure tests |
| [tooling_and_protocol_register_FINAL.md](tooling_and_protocol_register_FINAL.md) | 29 technology assessments and 40 primary-source observations; no qualified product dependency |
| [architecture_coverage_FINAL.csv](architecture_coverage_FINAL.csv) | All 236 source IDs with exact obligation/criterion/status and one primary accountable owner |
| [ADR_SEED_INDEX_FINAL.md](ADR_SEED_INDEX_FINAL.md) | Decisions and irreversible boundaries the TDD must formalize |
| [architecture_risk_register_FINAL.csv](architecture_risk_register_FINAL.csv) | 37 risks, triggers, mitigations, owners and evidence gaps |
| [ARCHITECTURE_REVIEW_REPORT.md](ARCHITECTURE_REVIEW_REPORT.md) | Fourteen audit passes, sixteen findings, repairs, retained alternatives and conditional amendment |
| [ARCHITECTURE_HANDOFF_FINAL.md](ARCHITECTURE_HANDOFF_FINAL.md) | Authoritative handoff and scoped-blocker instructions |
| [ARCHITECTURE_VALIDATION_REPORT_FINAL.md](ARCHITECTURE_VALIDATION_REPORT_FINAL.md) | Executed E0 checks, negative controls, limits and reproduction commands |

`supporting/` contains machine-readable decisions, components/interfaces, 78 profile-clause allocations, 36 planned spikes, twelve gate-branch fixtures, current source observations, findings, input identities and the inactive proposed amendment. These are indexes, not competing specifications. `validation/` contains runnable standard-library checkers and raw E0 results.

`inputs/` preserves the original candidate ZIP, original authoritative TRS ZIP and directive without modification. The complete authoritative TRS is also extracted unchanged. The candidate's embedded TRS is identical to the separately supplied TRS. No existing implementation, complete original operator brief or post-TRS approval was supplied or inferred.

## Integrity and reproduction

From this directory, with Python 3.10 or newer (validator tooling only, not a LocalFlow support declaration):

```sh
python validation/validate_final_package.py --verify-manifest
python validation/test_final_package.py
sha256sum --check MANIFEST.sha256
```

Do not redirect command output into the sealed package: that would change its payload. The negative-test runner uses and removes its own temporary copy. `artifact-manifest.json` hashes all payload files except itself and `MANIFEST.sha256`; the SHA-256 file hashes the payload plus `artifact-manifest.json`, excluding itself. This avoids a circular hash definition. Hashes detect byte changes; they are not a signature or authenticity proof.

B01 performance acceptance, B02 exact platform/default approval, B03 public identity/licensing and B04 claims dependent on missing inputs remain open. Q01–Q36 remain **NOT_RUN**; conditional Q35/Q36 are not mandatory on profiles that do not ship their features. Document-check success cannot satisfy any product qualification gate.
