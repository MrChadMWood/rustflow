# Tooling and Protocol Register — FINAL

**Review date:** 2026-10-14 America/Los_Angeles; request timestamp 2026-10-15T06:27:17Z. **Product qualifications: zero.**

This register separates a current primary-page observation from a pin, approved source incorporation, target support or runtime qualification. Latest pages are observations, never reproducible build inputs. Actual dependency archives/checksums, final Cargo/Python locks, linked native binaries, selected feature graphs and a complete advisory/notice inventory were not supplied and were not fabricated. Read [A01/A15](ARCHITECTURE_FINAL.md#a01), the [spike register](supporting/qualification_spikes_FINAL.csv) and B01–B04 before freezing a choice.

Classification vocabulary is `QUALIFIED_BY_EXISTING_EVIDENCE`, `CANDIDATE_REQUIRING_SPIKE`, `EXPERIMENTAL`, `DEFERRED`, `UNSUPPORTED`, and `CURRENT_VERIFICATION_BLOCKED`. No entry is classified qualified. Standards may have verified publication identity while their application implementation remains a candidate. Experimental applies to the named feature, not automatically to every use of its parent library. Deferred exact versions are deliberately not carried forward as fresh claims.

Sources V001–V040 are listed below, with blocked fetches and mismatched views retained rather than quietly reconciled. The original candidate source/claim register remains inside the unchanged candidate ZIP. This register supersedes its current-version summaries for final architecture use; it does not change the TRS.

## Candidate contracts

<a id="t01"></a>
### T01 — Rust toolchain

**Class:** `CANDIDATE_REQUIRING_SPIKE` · **LocalFlow:** `NOT_QUALIFIED`  
**Observed identity:** 1.99.0 observed on official stable release list; exact project toolchain unselected.

**Needed capability:** Native semantic/runtime/build foundation.

**Qualification / limitation:** Pin toolchain, target, linker, source and flags; clean native/SDK build and cross-target conformance. Do not carry the candidate's unverified prerelease characterization.

**License / provenance:** Actual chosen compiler/distribution/transitive notices require B03; no licensing clearance.

**Closure:** Q31, Q34; exact selected features, source and build must accompany results. Advisory scanning is `NOT_RUN` without a selected resolved graph. **Primary observations:** [V001](#v001)

<a id="t02"></a>
### T02 — SQLite + rusqlite

**Class:** `CANDIDATE_REQUIRING_SPIKE` · **LocalFlow:** `NOT_QUALIFIED`  
**Observed identity:** SQLite 3.54.0 + rusqlite 0.40.2 observed; actual linked pair UNKNOWN.

**Needed capability:** Relational transactional metadata, short readers, backup and acceptance CAS.

**Qualification / limitation:** Q03 SQLITE_WAL attests actual fixed SQLite source, returned WAL/FULL/defensive settings and concurrency; Q04/Q05/Q23/Q26/Q27 prove application contracts. No live-main-file copy or immutable flag on changing DB.

**License / provenance:** SQLite core public-domain dedication observed. Exact wrapper/native/extension/build graph and notices still require B03 review.

**Closure:** Q03, Q04, Q05, Q22, Q27; exact selected features, source and build must accompany results. Advisory scanning is `NOT_RUN` without a selected resolved graph. **Primary observations:** [V003](#v003), [V004](#v004), [V005](#v005), [V006](#v006), [V010](#v010), [V036](#v036), [V037](#v037)

<a id="t03"></a>
### T03 — redb

**Class:** `CANDIDATE_REQUIRING_SPIKE` · **LocalFlow:** `NOT_QUALIFIED`  
**Observed identity:** redb 4.4.0 release observed; retrieved source manifest instead identifies 4.3.0.

**Needed capability:** Transactional native key-value alternative to SQLite.

**Qualification / limitation:** Q03 REDB_SNAPSHOT must prove single owner, transactional indexes, independent sealed readers and online backup. Direct multi-process sharing is an EXPERIMENTAL subvariant in inspected source; no drop-in reader equivalence. Exact selected source/build and behavior remain unqualified.

**License / provenance:** 4.3 source declares MIT OR Apache-2.0; do not treat it as exact 4.4 source notice attestation. B03 exact-source review required.

**Closure:** Q04, Q05, Q26, Q27; exact selected features, source and build must accompany results. Advisory scanning is `NOT_RUN` without a selected resolved graph. **Primary observations:** [V007](#v007), [V008](#v008), [V009](#v009), [V040](#v040)

<a id="t04"></a>
### T04 — Tokio

**Class:** `CANDIDATE_REQUIRING_SPIKE` · **LocalFlow:** `NOT_QUALIFIED`  
**Observed identity:** Tokio 1.53.3 observed.

**Needed capability:** Bounded async IO/process coordination and optional HTTP runtime.

**Qualification / limitation:** Use only required IO/timer/process facilities; bound blocking pools and buffers. Workflow authority stays C02/C04. Started blocking work needs a real termination/isolation mechanism when hard bounds matter.

**License / provenance:** Exact selected package/transitive notice and feature review pending B03.

**Closure:** Q02, Q18, Q20; exact selected features, source and build must accompany results. Advisory scanning is `NOT_RUN` without a selected resolved graph. **Primary observations:** [V011](#v011), [V012](#v012)

<a id="t05"></a>
### T05 — yaml-rust2

**Class:** `CANDIDATE_REQUIRING_SPIKE` · **LocalFlow:** `NOT_QUALIFIED`  
**Observed identity:** yaml-rust2 0.13.0 observed.

**Needed capability:** Event parsing and source-preserving YAML-1 frontend.

**Qualification / limitation:** Consume bounded parser events through explicit YAML-1 policy before constructing large values; test duplicate keys, prohibited alias/tag/merge, depth/work and diagnostics. Do not infer strict safety from Rust or YAML compatibility.

**License / provenance:** Selected source and inherited/transitive notices must be inspected before incorporation; not approved.

**Closure:** Q07, Q08, Q09; exact selected features, source and build must accompany results. Advisory scanning is `NOT_RUN` without a selected resolved graph. **Primary observations:** [V013](#v013), [V015](#v015)

<a id="t06"></a>
### T06 — saphyr-parser

**Class:** `CANDIDATE_REQUIRING_SPIKE` · **LocalFlow:** `NOT_QUALIFIED`  
**Observed identity:** saphyr-parser 0.2.1 observed; candidate 0.1.0 latest claim superseded.

**Needed capability:** Alternative event parser for the same YAML-1 gate.

**Qualification / limitation:** Replacement parser only behind identical Q08/Q09 corpus and budget gate; no relaxed retry parser. Versioned source fetch was blocked; landing/release observation does not establish an exact source checksum.

**License / provenance:** Package documentation requires a license from each of two inherited notice sets. Preserve both sets as applicable; exact source inventory and B03 approval remain open.

**Closure:** Q08, Q09, Q31; exact selected features, source and build must accompany results. Advisory scanning is `NOT_RUN` without a selected resolved graph. **Primary observations:** [V014](#v014), [V039](#v039)

<a id="t07"></a>
### T07 — YAML language profile

**Class:** `CANDIDATE_REQUIRING_SPIKE` · **LocalFlow:** `NOT_QUALIFIED`  
**Observed identity:** YAML 1.2.2 fixed specification.

**Needed capability:** Portable human authoring, comments and source maps.

**Qualification / limitation:** Normative product support remains narrower YAML-1. Standard conformance alone cannot admit unsupported constructors, tags, aliases or remote work.

**License / provenance:** No standard text/code is incorporated by this architecture; any redistribution needs the relevant notice review.

**Closure:** Q08; exact selected features, source and build must accompany results. Advisory scanning is `NOT_RUN` without a selected resolved graph. **Primary observations:** [V015](#v015)

<a id="t08"></a>
### T08 — Rust jsonschema

**Class:** `CANDIDATE_REQUIRING_SPIKE` · **LocalFlow:** `NOT_QUALIFIED`  
**Observed identity:** jsonschema 0.58.6 observed.

**Needed capability:** Validate declared restricted JSON Schema 2020-12 subset and ship local editor schema.

**Qualification / limitation:** Disable external resolver defaults and supply deny-all unauthorized resolution; admit only exact bounded supported vocabulary/local references. Test that no fetch occurs and required custom validator NOT_RUN blocks.

**License / provenance:** Exact source, selected TLS/resolver/dependency features and notices remain B03-gated; default feature bloat is not accepted.

**Closure:** Q08, Q09, Q31; exact selected features, source and build must accompany results. Advisory scanning is `NOT_RUN` without a selected resolved graph. **Primary observations:** [V016](#v016), [V017](#v017), [V018](#v018)

<a id="t09"></a>
### T09 — JSON Schema dialect

**Class:** `CANDIDATE_REQUIRING_SPIKE` · **LocalFlow:** `NOT_QUALIFIED`  
**Observed identity:** JSON Schema Draft 2020-12.

**Needed capability:** Local schema/editor interoperability within exact YAML-1 subset.

**Qualification / limitation:** Document and test supported structural subset and rejected keywords/cycles. Annotation defaults are not mutation; unsupported assertions cannot be silently ignored.

**License / provenance:** No implied permission to redistribute arbitrary schemas; record actual chosen resources.

**Closure:** Q08; exact selected features, source and build must accompany results. Advisory scanning is `NOT_RUN` without a selected resolved graph. **Primary observations:** [V018](#v018)

<a id="t10"></a>
### T10 — serde_json

**Class:** `CANDIDATE_REQUIRING_SPIKE` · **LocalFlow:** `NOT_QUALIFIED`  
**Observed identity:** serde_json 1.0.154 observed.

**Needed capability:** Typed JSON control/manifest serialization and bounded parse boundary.

**Qualification / limitation:** Bound decode work and preserve semantic types before generic JSON conversion. A JSON serializer is not by itself a canonical identity encoder.

**License / provenance:** Exact selected crate/features/transitive notices pending.

**Closure:** Q08, Q11, Q20, Q31; exact selected features, source and build must accompany results. Advisory scanning is `NOT_RUN` without a selected resolved graph. **Primary observations:** [V019](#v019)

<a id="t11"></a>
### T11 — serde_jcs

**Class:** `CANDIDATE_REQUIRING_SPIKE` · **LocalFlow:** `NOT_QUALIFIED`  
**Observed identity:** serde_jcs 0.2.0 observed.

**Needed capability:** RFC 8785 canonical serialization of a separately designed typed identity envelope.

**Qualification / limitation:** Q11 Python/Rust golden vectors for full typed envelope, Unicode ordering, finite float bits, integer strings, absent/null, domain/version and bounds; never blindly serialize large ints as IEEE-754 numbers.

**License / provenance:** Exact source/notice inventory and B03 approval pending.

**Closure:** Q11, Q31; exact selected features, source and build must accompany results. Advisory scanning is `NOT_RUN` without a selected resolved graph. **Primary observations:** [V020](#v020), [V021](#v021)

<a id="t12"></a>
### T12 — Canonicalization standards

**Class:** `CANDIDATE_REQUIRING_SPIKE` · **LocalFlow:** `NOT_QUALIFIED`  
**Observed identity:** RFC 8785 (JCS) and RFC 8949 (CBOR).

**Needed capability:** Versioned deterministic identity encoding alternatives.

**Qualification / limitation:** JCS is an Informational RFC, not a type system; no Unicode normalization. CBOR alternative needs fixed deterministic tag/map/float policy. Freeze one explicit versioned codec after cross-language vectors.

**License / provenance:** Standard implementation and any redistributed excerpts/code have separate applicable notices; no approval inferred.

**Closure:** Q11; exact selected features, source and build must accompany results. Advisory scanning is `NOT_RUN` without a selected resolved graph. **Primary observations:** [V021](#v021), [V022](#v022)

<a id="t13"></a>
### T13 — Maturin binary packaging

**Class:** `CANDIDATE_REQUIRING_SPIKE` · **LocalFlow:** `NOT_QUALIFIED`  
**Observed identity:** Maturin 1.15.0 observed.

**Needed capability:** Native executable plus thin Python SDK wheel candidate, and native archives.

**Qualification / limitation:** Binary bindings are documented; Q31 must prove complete mixed thin-SDK/native install, discovery and capability handshake for exact approved targets. Native inspection cannot become Python-dependent.

**License / provenance:** Build tool and embedded release payload notices/identities require B03.

**Closure:** Q12, Q31; exact selected features, source and build must accompany results. Advisory scanning is `NOT_RUN` without a selected resolved graph. **Primary observations:** [V023](#v023), [V024](#v024)

<a id="t14"></a>
### T14 — PyO3 extension alternative

**Class:** `DEFERRED` · **LocalFlow:** `NOT_QUALIFIED`  
**Observed identity:** PyO3 0.30.1 observed; no selected ABI/interpreter combination.

**Needed capability:** Alternative Python-to-native normalization binding, not runtime process supervision.

**Qualification / limitation:** Retained alternative to subprocess authoring, not a runtime prerequisite. Extra ABI/extension packaging, crash and isolation contracts must justify it. No free-threaded or stable-ABI support claim is made.

**License / provenance:** Exact source/ABI distribution notices require review before activation; no incorporation approved.

**Closure:** Q07, Q31; exact selected features, source and build must accompany results. Advisory scanning is `NOT_RUN` without a selected resolved graph. **Primary observations:** [V025](#v025), [V024](#v024)

<a id="t15"></a>
### T15 — sha2

**Class:** `CANDIDATE_REQUIRING_SPIKE` · **LocalFlow:** `NOT_QUALIFIED`  
**Observed identity:** sha2 0.11.1 observed.

**Needed capability:** Streaming SHA-256 digest implementation candidate.

**Qualification / limitation:** SHA-256 content/identity candidate; Q11 known vectors and streaming length/domain validation. Digest equality is not authenticity; no shortened IDs without collision policy.

**License / provenance:** Exact selected RustCrypto source, dependencies, features and notices remain open.

**Closure:** Q04, Q11, Q31; exact selected features, source and build must accompany results. Advisory scanning is `NOT_RUN` without a selected resolved graph. **Primary observations:** [V026](#v026)

<a id="t16"></a>
### T16 — blake3

**Class:** `DEFERRED` · **LocalFlow:** `NOT_QUALIFIED`  
**Observed identity:** BLAKE3 alternative; no fresh exact version claimed.

**Needed capability:** Alternative artifact/identity hash primitive.

**Qualification / limitation:** Do not introduce a second digest/format by default. Recheck source, test known vectors and justify migration/size/performance before activation.

**License / provenance:** CURRENT_VERIFICATION_BLOCKED for any exact selected source/notice; deferred option does not block core SHA-256 design.

**Closure:** Q11, Q34; exact selected features, source and build must accompany results. Advisory scanning is `NOT_RUN` without a selected resolved graph. **Primary observations:** No fresh exact package/API assertion; selection-time current verification is required.

<a id="t17"></a>
### T17 — uv external CLI

**Class:** `CANDIDATE_REQUIRING_SPIKE` · **LocalFlow:** `NOT_QUALIFIED`  
**Observed identity:** uv 0.13.1 release observed October 14, 2026.

**Needed capability:** Optional explicit preparation/reconstruction adapter.

**Qualification / limitation:** Optional explicit CLI preparation adapter only. Required prepared offline path works without uv. Run exact interpreter directly; --locked, --frozen and --no-sync do not express interchangeable guarantees. No use of private Rust APIs.

**License / provenance:** Exact executable/dependencies/index access/notices and B03 incorporation review remain open; no global environment changes.

**Closure:** Q10, Q12, Q31; exact selected features, source and build must accompany results. Advisory scanning is `NOT_RUN` without a selected resolved graph. **Primary observations:** [V027](#v027), [V028](#v028)

<a id="t18"></a>
### T18 — Salsa

**Class:** `DEFERRED` · **LocalFlow:** `NOT_QUALIFIED`  
**Observed identity:** Salsa pure-query alternative; no fresh exact version claimed.

**Needed capability:** Optional pure derived-query incremental engine, not workflow state/effect authority.

**Qualification / limitation:** No second scheduling/effect/history authority. Try only after a measured pure-planning bottleneck; fixed input/identity and cache-loss correctness tests before adoption.

**License / provenance:** Exact version, API, maintenance and source notices CURRENT_VERIFICATION_BLOCKED until activated.

**Closure:** Q13, Q34; exact selected features, source and build must accompany results. Advisory scanning is `NOT_RUN` without a selected resolved graph. **Primary observations:** No fresh exact package/API assertion; selection-time current verification is required.

<a id="t19"></a>
### T19 — Jiff

**Class:** `CANDIDATE_REQUIRING_SPIKE` · **LocalFlow:** `NOT_QUALIFIED`  
**Observed identity:** Jiff 0.2.38 observed; exact timezone dataset identity UNKNOWN.

**Needed capability:** Rust-authoritative calendar arithmetic/timezone candidate.

**Qualification / limitation:** Pin actual timezone data bytes/source/version, not only crate number. Q19 fold/gap, interval, calendar increment, dataset-drift and persisted-boundary tests. Host auto-updated data cannot reinterpret history.

**License / provenance:** Exact bundled/system dataset provenance and all source notices need selection and B03 review.

**Closure:** Q19, Q31; exact selected features, source and build must accompany results. Advisory scanning is `NOT_RUN` without a selected resolved graph. **Primary observations:** [V029](#v029), [V030](#v030), [V038](#v038)

<a id="t20"></a>
### T20 — chrono-tz with chrono

**Class:** `CURRENT_VERIFICATION_BLOCKED` · **LocalFlow:** `NOT_QUALIFIED`  
**Observed identity:** chrono / chrono-tz alternative; exact pair and timezone dataset not reverified.

**Needed capability:** Alternative timezone/calendar backend.

**Qualification / limitation:** Credible calendar-library alternative, not a qualified fallback. Verify selected sources/API/dataset first, then identical TIME-1 corpus; never round ambiguous boundaries silently.

**License / provenance:** No current exact license/source/redistribution inventory; branch stays blocked at dependency freeze until reviewed.

**Closure:** Q19, Q31; exact selected features, source and build must accompany results. Advisory scanning is `NOT_RUN` without a selected resolved graph. **Primary observations:** No fresh exact package/API assertion; selection-time current verification is required.

<a id="t21"></a>
### T21 — Linux local process/containment APIs

**Class:** `CANDIDATE_REQUIRING_SPIKE` · **LocalFlow:** `NOT_QUALIFIED`  
**Observed identity:** Linux cgroup v2 / process identity capabilities; actual kernel/delegation UNKNOWN.

**Needed capability:** Candidate owner locking, process identity, containment and resource lane.

**Qualification / limitation:** B02 target approval plus Q01/Q02 actual gated launch, fork races, kill and populated/death observation, delegation denial, PID reuse and uninterruptible/escape handling. Kernel API availability is not configured capability.

**License / provenance:** OS access is not a license approval for copied source; selected bindings and distributed native code require B03 review.

**Closure:** Q01, Q02, Q15, Q18; exact selected features, source and build must accompany results. Advisory scanning is `NOT_RUN` without a selected resolved graph. **Primary observations:** [V031](#v031)

<a id="t22"></a>
### T22 — Windows Job Objects

**Class:** `CANDIDATE_REQUIRING_SPIKE` · **LocalFlow:** `NOT_QUALIFIED`  
**Observed identity:** Windows Job Objects; exact target/build/configuration unapproved.

**Needed capability:** Alternative platform process containment/termination mechanism.

**Qualification / limitation:** Actual job assignment before code release; test nested jobs, breakaway, inherited handles and process-tree observation. Notification absence or owner death is not proof all execution stopped.

**License / provenance:** Platform distribution/bindings and permissions are selected-profile matters; no Windows support declaration.

**Closure:** Q01, Q02, Q18, Q31; exact selected features, source and build must accompany results. Advisory scanning is `NOT_RUN` without a selected resolved graph. **Primary observations:** [V032](#v032)

<a id="t23"></a>
### T23 — External effect adapter contract

**Class:** `CANDIDATE_REQUIRING_SPIKE` · **LocalFlow:** `NOT_QUALIFIED`  
**Observed identity:** Destination-specific effect/dedup contract; no production service supplied.

**Needed capability:** Typed intent, scoped idempotency, approval and reconciliation interface.

**Qualification / limitation:** Q25 fake-service core mandatory. Real service claim needs exact target/API/configuration, key scope/expiry/collision/concurrency/reconciliation evidence. Missing production destination does not block core backup or local use.

**License / provenance:** Service terms/API access/current behavior must be reviewed only when an actual adapter is chosen; none are invented.

**Closure:** Q21, Q25; exact selected features, source and build must accompany results. Advisory scanning is `NOT_RUN` without a selected resolved graph. **Primary observations:** No fresh exact package/API assertion; selection-time current verification is required.

<a id="t24"></a>
### T24 — Passive archive and codec layer

**Class:** `CANDIDATE_REQUIRING_SPIKE` · **LocalFlow:** `NOT_QUALIFIED`  
**Observed identity:** Passive logical archive; container/codec version not yet frozen.

**Needed capability:** Independent code-free export/inspection/replay metadata.

**Qualification / limitation:** Q09/Q24 select plain logical directory or constrained container, enforce actual expanded resource/path limits and passive schema; public interoperability cannot be only a native database backup.

**License / provenance:** Exact parser/compressor/archive libraries and redistributed content notices require B03; no implicit executable codec.

**Closure:** Q09, Q15, Q24, Q26, Q32; exact selected features, source and build must accompany results. Advisory scanning is `NOT_RUN` without a selected resolved graph. **Primary observations:** No fresh exact package/API assertion; selection-time current verification is required.

<a id="t25"></a>
### T25 — Axum

**Class:** `CANDIDATE_REQUIRING_SPIKE` · **LocalFlow:** `NOT_QUALIFIED`  
**Observed identity:** Axum 0.8.9 observed.

**Needed capability:** Optional finite loopback read-only browser server.

**Qualification / limitation:** Optional-server implementation choice for required R1 browser capability. Minimal feature graph, loopback/session/host/origin/read-only/escaping/bounded-read tests in Q29. Small server-rendered implementation remains an alternative.

**License / provenance:** MIT manifest observed. Actual transitive/server assets/JavaScript notices and B03 review still required.

**Closure:** Q23, Q29, Q31; exact selected features, source and build must accompany results. Advisory scanning is `NOT_RUN` without a selected resolved graph. **Primary observations:** [V033](#v033)

<a id="t26"></a>
### T26 — proptest / independent test harness

**Class:** `CANDIDATE_REQUIRING_SPIKE` · **LocalFlow:** `NOT_QUALIFIED`  
**Observed identity:** proptest 1.12.0 observed.

**Needed capability:** Dev-only generators/shrinking and independent expected-state fixtures.

**Qualification / limitation:** Development only. Seeded generated traces support Q06/Q30 but assertions need an independently defined oracle; shrinking/replaying retained counterexamples is not hardware/fault proof.

**License / provenance:** MIT/Apache source notices observed; exact dev dependency graph and source review remain open.

**Closure:** Q06, Q09, Q30; exact selected features, source and build must accompany results. Advisory scanning is `NOT_RUN` without a selected resolved graph. **Primary observations:** [V034](#v034)

<a id="t27"></a>
### T27 — Competent comparison baseline and statistical tooling

**Class:** `CURRENT_VERIFICATION_BLOCKED` · **LocalFlow:** `NOT_QUALIFIED`  
**Observed identity:** Performance baselines/statistical analysis implementation not selected.

**Needed capability:** PERF-1 contract-equivalent comparative measurement.

**Qualification / limitation:** B01/Q34 first choose competent matched runner and exact protocol; verify actual upstream versions/maintenance/advisories/configuration. Direct Python alone cannot support orchestration superiority. No statistical library, benchmark or claimed speedup invented.

**License / provenance:** Baseline/tools/source or service permissions require exact review before running/redistributing them.

**Closure:** Q33, Q34; exact selected features, source and build must accompany results. Advisory scanning is `NOT_RUN` without a selected resolved graph. **Primary observations:** No fresh exact package/API assertion; selection-time current verification is required.

<a id="t28"></a>
### T28 — Cargo vendoring and build provenance

**Class:** `CANDIDATE_REQUIRING_SPIKE` · **LocalFlow:** `NOT_QUALIFIED`  
**Observed identity:** Cargo vendor / source and build provenance contract.

**Needed capability:** Prepared offline release source inputs, exact dependency graph and build provenance.

**Qualification / limitation:** Vendor/lock exact sources where chosen, record build/toolchain/source/native options, then test clean/offline build. Vendor alone does not attest every non-Cargo build dependency or bit-identical output.

**License / provenance:** B03 exact graph, inherited notices, generated code/native/assets and advisory disposition required.

**Closure:** Q31, Q32; exact selected features, source and build must accompany results. Advisory scanning is `NOT_RUN` without a selected resolved graph. **Primary observations:** [V035](#v035), [V001](#v001)

<a id="t29"></a>
### T29 — CPython runtime and thin SDK compatibility

**Class:** `CANDIDATE_REQUIRING_SPIKE` · **LocalFlow:** `NOT_QUALIFIED`  
**Observed identity:** 3.15.0 release observed; Q-LINUX-1 3.12/3.13 families remain proposals, not latest or approved.

**Needed capability:** Execute explicitly authorized construction and fresh task processes; native passive inspection stays independent.

**Qualification / limitation:** B02 chooses exact interpreter families/patches/ABI. Record actual interpreter, code/import identities and feature flags; test clean native+pip distribution and subprocess conformance. No latest-version or free-threaded support is inferred.

**License / provenance:** Exact interpreter distribution and bundled/native notices require full B03 review before redistribution.

**Closure:** Q07, Q10, Q12, Q21, Q31, Q35; exact selected features, source and build must accompany results. Advisory scanning is `NOT_RUN` without a selected resolved graph. **Primary observations:** [V002](#v002)

## Current-source findings and selection rules

The redb landing/release pages identify 4.4.0, while the retrieved `latest/source` manifest declares 4.3.0. The fixed 4.4.0 source fetch did not succeed. Therefore the version observation is current but the retrieved source/experimental-feature attestation is explicitly version-scoped. Do not call this a validated 4.4.0 multi-process configuration. Q03 requires actual selected source and feature evidence. The alternative remains credible through an owner-only database and sealed read-snapshot strategy, conditional on real compatibility tests.

saphyr-parser's current package page identifies 0.2.1 and inherited notice obligations; its version-specific source fetch was blocked. The candidate's 0.1.0 observation is preserved historically, not silently reused as current. The PyO3 observation is now 0.30.1, but the extension route is still deferred; a newer release does not create a reason to add it. CPython now has a dedicated T29 entry so its approval/actual-loaded-code boundary cannot disappear inside a packaging row.

SQLite fix evidence remains conditional to WAL, while common durability, corruption and reader gates apply to every engine. Version comparison alone cannot show the actual binary has the fix; the correct backport/source/compile linkage matters. File bytes and metadata still require the application-level ordered installation contract. Online backup and passive database security are distinct capabilities, not inferred from the single phrase “embedded database.”

No licenses are approved by this report. Recent package/release activity is not proof of broad maintenance quality, security or future support. The exact source graph must be checked for upstream advisories, yanked/withdrawn releases, incompatible defaults, transitive features, generated/native code, bundled assets, notice obligations and release provenance at selection and release. Failed material verification blocks the specific source-dependent decision/profile, rather than being converted into qualified evidence or blocking unrelated portable work.

## Primary-source observation register

The following records are paraphrased observations, not archived copies of whole upstream pages. A SHA-256 of this package seals these records; it does not cryptographically attest the remote pages. Product selection must retain exact dependency/source artifacts and access dates. No code is imported or redistributed by merely listing a source.

<a id="v001"></a>
### V001 — Rust official release list

**Status:** `CURRENT_PRIMARY_OBSERVATION`. [Primary source](https://github.com/rust-lang/rust/releases).  
Official list observed 1.99.0, October 1, 2026; no exact project toolchain/target/linker selected.

<a id="v002"></a>
### V002 — CPython releases

**Status:** `CURRENT_PRIMARY_OBSERVATION`. [Primary source](https://www.python.org/downloads/release/python-3150/).  
3.15.0 release page observed, October 9, 2026. This does not approve LocalFlow interpreter families.

<a id="v003"></a>
### V003 — SQLite 3.54.0 release

**Status:** `CURRENT_PRIMARY_OBSERVATION`. [Primary source](https://www.sqlite.org/releaselog/3_54_0.html).  
3.54.0, October 9, 2026. Source ID be8d059e9a49089ab2dce5ed26dd87aaf598fdc5fbe0b107c0dd758464bcd5e3 observed; no locally linked build.

<a id="v004"></a>
### V004 — SQLite WAL behavior and WAL-reset fix

**Status:** `CURRENT_PRIMARY_OBSERVATION`. [Primary source](https://www.sqlite.org/wal.html).  
WAL requires same-host coordination; fix documented in 3.51.3 and backports 3.44.6/3.50.7. Check actual source/configuration rather than package ordering.

<a id="v005"></a>
### V005 — SQLite online backup API

**Status:** `CURRENT_PRIMARY_OBSERVATION`. [Primary source](https://www.sqlite.org/backup.html).  
An incremental backup may restart after another connection writes; final copied metadata must determine copied references.

<a id="v006"></a>
### V006 — SQLite untrusted-file defenses

**Status:** `CURRENT_PRIMARY_OBSERVATION`. [Primary source](https://www.sqlite.org/security.html).  
Read-only is not complete hostile-database protection; defensive/trusted-schema/extension and resource policies require explicit implementation.

<a id="v007"></a>
### V007 — redb releases

**Status:** `CURRENT_PRIMARY_OBSERVATION`. [Primary source](https://github.com/cberner/redb/releases).  
4.4.0 observed October 13; 4.3 release documents experimental multi-process feature. Release history includes correctness and memory-growth fixes relevant to requalification.

<a id="v008"></a>
### V008 — redb source manifest returned by latest/source

**Status:** `VERSION_VIEW_MISMATCH`. [Primary source](https://docs.rs/crate/redb/latest/source/Cargo.toml.orig).  
Returned source declares 4.3.0, not landing-page 4.4.0; experimental-multiprocess/experimental-api feature and dual MIT/Apache-2.0 declaration observed. Do not transfer this exact source attestation to 4.4.0.

<a id="v009"></a>
### V009 — redb package landing

**Status:** `CURRENT_PRIMARY_OBSERVATION`. [Primary source](https://docs.rs/crate/redb/latest).  
4.4.0 landing page corroborates release observation; selected exact source/features remain unpinned.

<a id="v010"></a>
### V010 — rusqlite package

**Status:** `CURRENT_PRIMARY_OBSERVATION`. [Primary source](https://docs.rs/crate/rusqlite/latest).  
0.40.2 observed. Actual libsqlite3-sys/SQLite linkage and enabled feature graph absent.

<a id="v011"></a>
### V011 — Tokio package

**Status:** `CURRENT_PRIMARY_OBSERVATION`. [Primary source](https://docs.rs/crate/tokio/latest).  
1.53.3 observed; asynchronous transport machinery is not a workflow scheduler or process-termination proof.

<a id="v012"></a>
### V012 — Tokio blocking-task termination limit

**Status:** `CURRENT_PRIMARY_OBSERVATION`. [Primary source](https://docs.rs/tokio/latest/tokio/task/fn.spawn_blocking.html).  
A started spawn_blocking task cannot generally be aborted; a timeout around it does not establish stopped native work.

<a id="v013"></a>
### V013 — yaml-rust2 package

**Status:** `CURRENT_PRIMARY_OBSERVATION`. [Primary source](https://docs.rs/crate/yaml-rust2/latest).  
0.13.0 observed; full YAML support is not the restricted LocalFlow YAML-1 policy.

<a id="v014"></a>
### V014 — saphyr-parser package and notices

**Status:** `CURRENT_PRIMARY_OBSERVATION`. [Primary source](https://docs.rs/crate/saphyr-parser/latest).  
0.2.1 dated October 12, 2026 observed; package notes two inherited license sets and requires inclusion of a license from each on redistribution.

<a id="v015"></a>
### V015 — YAML 1.2.2 specification

**Status:** `FIXED_PRIMARY_SPECIFICATION`. [Primary source](https://yaml.org/spec/1.2.2/).  
1.2.2 fixed specification used as external context; narrower TRS YAML-1 remains normative for this product.

<a id="v016"></a>
### V016 — jsonschema Rust package

**Status:** `CURRENT_PRIMARY_OBSERVATION`. [Primary source](https://docs.rs/crate/jsonschema/latest).  
0.58.6 observed; no full-vocabulary promise for LocalFlow.

<a id="v017"></a>
### V017 — jsonschema resolver features

**Status:** `CURRENT_PRIMARY_OBSERVATION`. [Primary source](https://docs.rs/crate/jsonschema/latest/features).  
Observed defaults include file/HTTP resolution; disable default external resolvers and deny unauthorized resolution at profile and runtime boundaries.

<a id="v018"></a>
### V018 — JSON Schema 2020-12

**Status:** `FIXED_PRIMARY_SPECIFICATION`. [Primary source](https://json-schema.org/draft/2020-12).  
Draft 2020-12 documents structural vocabularies; selected supported subset/default handling must be explicit.

<a id="v019"></a>
### V019 — serde_json package

**Status:** `CURRENT_PRIMARY_OBSERVATION`. [Primary source](https://docs.rs/crate/serde_json/latest).  
1.0.154 observed; typed lossless envelope and separate canonicalization still required.

<a id="v020"></a>
### V020 — serde_jcs package

**Status:** `CURRENT_PRIMARY_OBSERVATION`. [Primary source](https://docs.rs/crate/serde_jcs/latest).  
0.2.0 observed; matching the required cross-language encoding is untested.

<a id="v021"></a>
### V021 — RFC 8785 JCS

**Status:** `FIXED_PRIMARY_SPECIFICATION`. [Primary source](https://www.rfc-editor.org/rfc/rfc8785.html).  
Informational RFC; finite IEEE-754 JSON numeric constraints and UTF-16 property sorting; no Unicode normalization. Preserve other semantic types explicitly.

<a id="v022"></a>
### V022 — RFC 8949 CBOR

**Status:** `FIXED_PRIMARY_SPECIFICATION`. [Primary source](https://www.rfc-editor.org/rfc/rfc8949.html).  
CBOR standard; a specific deterministic encoding/tag/type policy is still necessary.

<a id="v023"></a>
### V023 — Maturin package

**Status:** `CURRENT_PRIMARY_OBSERVATION`. [Primary source](https://docs.rs/crate/maturin/latest).  
1.15.0 observed; no complete LocalFlow wheel install evidence.

<a id="v024"></a>
### V024 — Maturin binary bindings

**Status:** `CURRENT_PRIMARY_OBSERVATION`. [Primary source](https://www.maturin.rs/bindings.html).  
bin binding packages native applications as wheel scripts; complete thin-SDK/native layout and discovery require clean-install testing.

<a id="v025"></a>
### V025 — PyO3 package

**Status:** `CURRENT_PRIMARY_OBSERVATION`. [Primary source](https://docs.rs/crate/pyo3/latest).  
0.30.1 landing observation; deferred alternative, not a selected extension dependency or ABI support claim.

<a id="v026"></a>
### V026 — SHA-2 crate

**Status:** `CURRENT_PRIMARY_OBSERVATION`. [Primary source](https://docs.rs/sha2).  
0.11.1 package documentation observed; digest implementation is not authentication.

<a id="v027"></a>
### V027 — uv releases

**Status:** `CURRENT_PRIMARY_OBSERVATION`. [Primary source](https://github.com/astral-sh/uv/releases).  
0.13.1 release observation, October 14, 2026; optional preparation tool only.

<a id="v028"></a>
### V028 — uv synchronization behavior

**Status:** `CURRENT_PRIMARY_OBSERVATION`. [Primary source](https://docs.astral.sh/uv/concepts/projects/sync/).  
uv run normally locks/syncs. --locked prevents lock update, --frozen skips freshness checking, and --no-sync concerns environment synchronization; these are not equivalent guarantees.

<a id="v029"></a>
### V029 — Jiff crate

**Status:** `CURRENT_PRIMARY_OBSERVATION`. [Primary source](https://docs.rs/jiff/latest/jiff/struct.Timestamp.html).  
0.2.38 observed; exact timezone dataset source/hash is not selected.

<a id="v030"></a>
### V030 — Jiff explicit ambiguity policy

**Status:** `CURRENT_PRIMARY_OBSERVATION`. [Primary source](https://docs.rs/jiff/latest/jiff/tz/enum.Disambiguation.html).  
Explicit disambiguation choices are available; product boundary/gap/fold rules still need pinned-data vectors.

<a id="v031"></a>
### V031 — Linux cgroup v2

**Status:** `CURRENT_PRIMARY_OBSERVATION`. [Primary source](https://docs.kernel.org/admin-guide/cgroup-v2.html).  
cgroup.kill and populated state documented. Actual delegation/permissions/kernel and stop observation require target testing; this is not same-user hostile-code containment.

<a id="v032"></a>
### V032 — Windows Job Objects

**Status:** `CURRENT_PRIMARY_OBSERVATION`. [Primary source](https://learn.microsoft.com/en-us/windows/win32/procthread/job-objects).  
Job association, breakaway exceptions and kill-on-close behavior documented; configured target/process-tree observations remain mandatory.

<a id="v033"></a>
### V033 — Axum package/source license

**Status:** `CURRENT_PRIMARY_OBSERVATION`. [Primary source](https://docs.rs/crate/axum/latest/source/Cargo.toml.orig).  
0.8.9 and MIT source declaration observed; minimal chosen features and actual web security behavior are unqualified.

<a id="v034"></a>
### V034 — proptest source

**Status:** `CURRENT_PRIMARY_OBSERVATION`. [Primary source](https://docs.rs/proptest/latest/src/proptest/arbitrary/sample.rs.html?search=).  
1.12.0 source page and MIT/Apache notices observed; developer tool only, not an independent semantic oracle.

<a id="v035"></a>
### V035 — Cargo vendor

**Status:** `CURRENT_PRIMARY_OBSERVATION`. [Primary source](https://doc.rust-lang.org/cargo/commands/cargo-vendor.html).  
Cargo documents vendoring source dependencies. This does not prove license approval, offline completeness of all build tools or bit-reproducibility.

<a id="v036"></a>
### V036 — SQLite copyright

**Status:** `CURRENT_PRIMARY_OBSERVATION`. [Primary source](https://www.sqlite.org/copyright.html).  
SQLite core public-domain dedication documented; actual combined distribution still needs complete notice/provenance review.

<a id="v037"></a>
### V037 — rusqlite source manifest

**Status:** `CURRENT_PRIMARY_OBSERVATION`. [Primary source](https://docs.rs/crate/rusqlite/latest/source/Cargo.toml.orig).  
0.40.2 source manifest inspected; actual selected feature/native linkage not supplied.

<a id="v038"></a>
### V038 — Jiff source manifest

**Status:** `CURRENT_PRIMARY_OBSERVATION`. [Primary source](https://docs.rs/crate/jiff/latest/source/Cargo.toml.orig).  
0.2.38 source manifest inspected; selected timezone-bundle provenance/feature graph still requires exact pin.

<a id="v039"></a>
### V039 — saphyr-parser source fetch limitation

**Status:** `CURRENT_VERIFICATION_BLOCKED`. [Primary source](https://docs.rs/crate/saphyr-parser/0.2.1/source/Cargo.toml).  
Version-specific source fetch failed in this session; package release and notice observations V014 remain usable, exact source checksum not established.

<a id="v040"></a>
### V040 — redb source fetch limitation

**Status:** `CURRENT_VERIFICATION_BLOCKED`. [Primary source](https://docs.rs/crate/redb/4.4.0/source/Cargo.toml).  
Version-specific source fetch failed; fallback latest/source returned 4.3.0. Release 4.4.0 is corroborated separately, but exact selected source attestation remains open.
