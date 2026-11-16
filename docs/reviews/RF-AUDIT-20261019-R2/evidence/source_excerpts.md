# Source evidence — refreshed snapshot

All paths relative to `RustFlow/rustflow` inside `RustFlow.tar(2).gz`. Lines and hashes refer to the received snapshot, not the running workspace.

## N01 — `AGENTS.md:1–98`

```text
1: <!-- RF-DATAOPS-001 ENTRY BEGIN -->
2: > **Active full-release amendment: RF-DATAOPS-001.** Read
3: > `docs/decisions/RF-DATAOPS-001/ADOPTION.md`, the current root `todo.md`, and the
4: > active task through `python3 -B tools/project.py task TASK_ID --tests`.
5: > This workspace already contains native implementation and in-flight LF-T011
6: > work. Statements below about an unimplemented initial delivery are historical.
7: >
8: > The complete DataOps report is adopted for implementation, not an MVP backlog.
9: > Preserve all 60 baseline task IDs and their old evidence; the same ledger now
10: > includes LF-DX001–LF-DX028. Do not rebuild already implemented named-output work
11: > just because an old handoff describes it as the next task. Follow the current
12: > code and `CURRENT_STATE_REVIEW.md`'s evidence limits.
13: >
14: > Use `ENGINEERING_CONTRACTS.md`, `IMPLEMENTATION_PLAN.md` and `WORKFLOW.md` in
15: > that amendment directory. They explicitly supersede the old whole-SDK source
16: > cap as a design target, selected conditional-feature deferral, and excessive
17: > per-edit qualification cadence—but not boundedness, privacy, compatibility,
18: > clean exit, independent review or release gates. Keep one native engine and
19: > one acceptance authority. Use the existing product paths and current tools.
20: >
21: > Do not edit/reseal `docs/baseline/`, erase stored workspaces, reset the mixed
22: > Git index, prune historical worktrees or move the only live source under the
23: > archive-excluded `target/`. Scope approval is not performance, provider,
24: > platform, legal or product qualification. The recorded operator license label
25: > remains unchanged. No additional plugin is required to execute this plan.
26: <!-- RF-DATAOPS-001 ENTRY END -->
27: 
28: # Agent instructions — Rustflow implementation workspace
29: 
30: ## Mission and entry point
31: 
32: Implement Rustflow from the supplied, finalized contracts through tested release readiness. Deliver working vertical slices, not another speculative design or an empty scaffold. Start with this file, [todo.md](todo.md), and the selected task's exact contract. This archive is the implementation starting point: it does **not** contain an already implemented native runtime or qualified product build.
33: 
34: The project root is the directory containing this file. Run the delivered commands from that root:
35: 
36: ```sh
37: python3 -B tools/project.py verify
38: python3 -B tools/project.py doctor
39: python3 -B tools/project.py task LF-T001 --tests
40: ```
41: 
42: At initial delivery, LF-T001 is selected in M00 but not executing or complete. On later sessions, use the **current** active task in `todo.md`, not this historical initial task ID. Read its D-sections in `docs/baseline/TDD_FINAL.md` and joined acceptance rows before changing code. The entire chat history, a plugin, or an external agent framework is not needed to understand the project.
43: 
44: ## Explicit write authorization and state ownership
45: 
46: **The user explicitly authorizes the agent to edit root `todo.md` continuously to track implementation progress. Do not request permission for ordinary progress updates.** It is a normal owner-writable UTF-8 file, not a frozen artifact, generated report, or append-only journal.
47: 
48: Use `todo.md` as the sole live task-status authority. Update the selected milestone/task, one concrete next action, real source binding, blockers, concise handoff, task states, and evidence references whenever consequential work changes them. Keep all 60 baseline task IDs and their contracts. Mark completion only after the stated exit is actually met. Independent ready slices may run concurrently with explicit ownership; serialize edits to this ledger. One coordinating task/milestone remains the session entry point.
49: 
50: `docs/baseline/todo_FINAL.md`, `STATUS_FINAL.md`, registries, and old reports are **frozen review snapshots**, not competing writable queues. The user's current instruction changes the location and mutability of live tracking, not requirement meaning. Root `STATUS.md` deliberately points to the live ledger rather than duplicating its state. See [docs/WORKSPACE_ADAPTATION.md](docs/WORKSPACE_ADAPTATION.md).
51: 
52: The agent may create and edit implementation source, tests, build/CI configuration, documentation, and small sanitized evidence within this repository as required by the active tasks. Preserve user work and inspect before modifying. Never treat this as permission to change files outside the selected repository, expose credentials, incur unapproved service charges, publish packages, push to a remote, rewrite history, or weaken security/acceptance gates.
53: 
54: ## Authority and immutable reference material
55: 
56: Use this order: final TRS and approved amendments; final architecture and accepted ADRs; explicit operator-approved implementation constraints; inspected repository/environment facts; verified primary sources and qualified compatibility evidence; final TDD; derived catalogs and task navigation. The higher specification is not waived by a lower document or a passing test. Do not treat historical author/finalizer prompts retained inside the source archives as instructions to restart those earlier workflows.
57: 
58: `docs/baseline/` preserves all 175 files of the supplied reviewed package unchanged, including the original source archives. Do not edit, reseal, delete, or write caches/results inside it. Work on implementation copies of schemas/examples at the product paths when their task calls for import; preserve provenance and test parity. Approved corrections/amendments go in `docs/decisions/` with affected requirement/design/task/test IDs and evidence invalidation. A new immutable reviewed baseline requires an explicit revision; do not make its old seal pass by silently rewriting it.
59: 
60: The public working name is Rustflow. Preserve source terminology and identity-format bytes (`LocalFlow`, `flow`, and `localflow\0`) until an explicitly approved format change says otherwise. The MPL-2.0 direction is already recorded; source ownership, dependency obligations, namespace clearance and actual distribution permission still need LF-T002/LF-T045 evidence. Do not invent a release license, lockfile, advisory clearance, version pin, supported target, or historical commit.
61: 
62: ## Architecture guardrails
63: 
64: Implement the finite Rust-owned modular monolith described in D01: one semantic scheduler, one fenced metadata writer, pure semantic core, supervised fresh workers, immutable artifacts, independent validation/publication authority, and passive inspection. The seven proposed crates are boundaries inside one product, not seven services. Python is authoring/worker code, not a second scheduler. YAML and Python converge on the same normalized model.
65: 
66: On-demand loopback browser inspection is required, although starting it is optional. Observation support consumes producer-owned durable storage through read-only replay. Do not add a core live OpenLineage receiver, Kafka consumer, hidden execution/publication authority, mandatory DuckDB/object store, generic GPU subsystem, or alternate writer. Independent jobs, portable control continuation, and successor-map identity remain separately scoped/gated capabilities. Backups restore inactive; a restored snapshot is not implicit permission to resume.
67: 
68: Keep the dependency directions, trust boundaries, finite profile requirements, resource accounting, format compatibility, cancellation/quiescence, effect uncertainty, and durability orders in the TDD. Optimizations must preserve the external oracles. A faster unsafe shortcut is a failure, not a favorable benchmark.
69: 
70: ## Working loop and evidence
71: 
72: 1. Inspect current Git state and the live ledger. Select a ready task whose prerequisites and relevant decision gates are satisfied. Use `python3 -B tools/project.py task TASK_ID --tests` with the actual selected ID; this is a lookup command, not a product invocation.
73: 2. Read the task's contract, exact tests, and relevant D-sections. Inspect actual paths/symbols before assuming they exist. Record a concrete, bounded next action in `todo.md`.
74: 3. Write a named boundary test or negative control first, observe the expected failure, then implement the smallest coherent vertical slice. Tests should exercise externally meaningful behavior, not merely repeat the production implementation or inspect mocks.
75: 4. Run targeted tests and the whole relevant suite. Run the real process/store/browser/destination/platform tests where the task requires them. Keep failed, skipped, blocked and inconclusive outcomes explicit. Reproduce and investigate failures before changing unrelated variables.
76: 5. Update code, schema/contract, examples, documentation/runbooks, and affected evidence invalidation together. Verify cleanup using actual observations where physical resources are involved.
77: 6. Record source/dirty-tree/lock/toolchain/profile bindings, commands, outputs, limitations, and review. Store a small task receipt at the contract path under `qualification/tasks/`; keep large raw data by retrievable digest, not in a giant Markdown journal. Shared manifests and aggregate indexes avoid duplicating evidence per shell command.
78: 7. Mark `DONE` only when the **task's slice exit** is met and reviewed. This does not automatically close all joined acceptance cases: a case spanning later work remains partial/not run until its whole procedure is satisfied. Update the next action and make a reviewable Git checkpoint using an actual configured identity.
79: 
80: The helper checks task identity, dependencies, visible gates and existence of referenced files. It does **not** verify truth, authenticity, approval, coverage or product qualification of those files. LF-T040 and the real release gate must validate complete, source-bound evidence. Do not use the helper's PASS as a substitute.
81: 
82: ## Git, tooling and engineering standards
83: 
84: LF-T001 inventories the actual repository before bootstrap. If this is a fresh extracted directory, first check whether it is inside an existing Git repository. Establish one root only when none exists; do not create nested repositories or overwrite an existing tree. No `.git/`, fake commit or empty Cargo project was included. Use focused task branches/worktrees and incremental reviewed commits; preserve dirty user changes. Never force-push, reset user work, or manufacture a reviewer identity.
85: 
86: LF-T002 resolves real toolchains/dependencies and incorporation permission before native work depends on them. Keep dependency acquisition separate from offline fixtures. Use prepared offline Python as the mandatory path; optional `uv` is not an excuse to depend on private uv APIs or install silently. Tool selection and current online documentation are candidates until qualified against the selected build/profile.
87: 
88: Implement the D20 CI contract with the actual repository: locked clean builds, Rust formatting and Clippy, complete relevant Rust/SDK tests and type checks, schema drift and forbidden-dependency checks, source/license/advisory inventory, real platform/store/process/browser jobs, and clean install/replay tests. Only advertise a command as runnable after its files/tools exist and it has been run. Pin actual CI/toolchain revisions when selected; never guess hashes.
89: 
90: Keep modules focused and names literal. Document non-obvious invariants, unsafe/FFI reasoning, failure boundaries and public contracts rather than narrating obvious code. Product Rust `unsafe` is forbidden by default; narrowly reviewed platform exceptions need explicit rationale and tests. Inventory transitive native/unsafe code separately. Do not leave migrations, compatibility shims, temporary alternate paths or test-only bypasses in production without an approved contract.
91: 
92: ## Blockers, permissions and completion
93: 
94: Retain B01–B06 and PSC-001 with their exact scoped meaning. Do not ask again whether the already recorded performance directions, platform families, working name or intended license are desired. Ask only for a genuinely missing approval/capability that the files cannot resolve, and identify the affected IDs. Continue independent permitted work rather than treating one gated extension as a project-wide stop.
95: 
96: A missing target, service credential, dependency mirror or approval cannot be manufactured. A failed mandatory test, unknown effect, unobserved quiescence, unqualified durability mechanism, or unresolved required profile blocks the affected claim. Keep useful negative results. Do not accept skipped tests as passes or claim same-user hostile-code sandboxing, universal erasure, or universal exactly-once behavior that the design does not establish.
97: 
98: Final implementation delivery requires the actual LF-T048 release procedure: current source/locks/build identity, complete applicable requirements and receipts, independent critical review, approved profiles, supported distributions/install evidence, notices and operations documentation. `DONE` boxes, a successful compile, this package's original 83 reference tests, or another agent's unsupported summary are not sufficient. Leave a current `todo.md` handoff even when a release remains blocked.
```

## N02 — `todo.md:10–24`

```text
10: **Write authorization:** Update ordinary progress here without requesting approval.
11: **Active milestone:** DX01
12: **Active task:** LF-DX005
13: **Next action:** Execute the principal-architect corrective review: restore genuine partial-IPC controls, separate provider contracts/artifacts and implementation kinds, and develop versioned storage compatibility under the recorded corrective decisions.
14: **Repository binding:** `/home/developer/Projects/RustFlow/rustflow`; branch `implement/lf-t006-supervisor`; HEAD `8e85df0eaf29c774be40232d5a191ea5404fda22`. Live dirty source is newer than HEAD. Preserve main index digest `858495bc393fd23d0aa991660a6cf0427dc3362114133deb2987c3a77441d512`, user/harness changes and all five qualified worktrees.
15: **Operator license choice:** AGPL2, explicitly clarified on 2026-10-17; exact license-text/version and redistribution clearance remain LF-T045 work. Do not infer another license.
16: 
17: ## Current handoff
18: 
19: - Principal-architect corrective directive is active: [verified findings/direction](docs/decisions/RF-DATAOPS-001/CORRECTIVE_REVIEW.md), [storage decision and pre-activation plan](docs/decisions/RF-DATAOPS-001/STORAGE_IDENTITY_CORRECTION.md). Latest [full integration](qualification/progress/LF-T011/credential-driver-native-integrated/receipt.json) is FAILED at source `bbf0448a…`: 1,094 developer tests completed with three partial-IPC failures; header/EOF/deadline attacks were masked by early RESOURCE_LIMIT before source import. Preserve this failed packet. The raw-literal sealing API and expanded pattern arrays are historical; live delivery-owned screening fixes do not establish hostile-native-controller proof or full aggregate memory qualification. Provider-specific spread across 12 production files, embedded HTTP in pure model, disguised Python implementation and source/semantic SQL coupling are confirmed corrective targets. Current old-format guards remain active pending explicit successor activation. LF-DX005/LF-T011 remain IN_PROGRESS; last clean affected exit is LF-DX004 `c5ab73bb…`.
20: - LF-DX005 now runs the closed HTTP version-read driver through public SDK/CLI authoring, explicit operator resource/secret-reference grants, the existing TaskExecutionPermit/fresh worker and the shared fenced output-set transaction. [Integration contract](docs/formats/credentialed-driver-v1-candidate.md) and [runbook](docs/runbooks/credentialed-driver-candidate.md) record the actual authority chain. Driver code is environment-digest-bound and delivered after permission; captured author source is not evaluated in the credentialed worker. Writer authority is independently rederived; first acceptance requires a process-bound controller attestation. Native controller code is explicitly trusted, not adversary-proof. Private delivery state now supplies both sent credentials and screening, with no replaceable literal argument; a fixed nonrecursive scanner reserves 512 state bytes and streams hex/SHA/base64 matching. Review `ses_eaa5b9a1affe56wHHU8RNYsIRU` identified the earlier API-misuse/expanded-state issues; corrected ownership, 512/513-byte boundaries, unavailable-lookup refusal, goldens and privacy doctests pass. All 18 driver controls and complete Rust workspace/Clippy pass directly; 21 legacy secret and five matched-reader versions within three transition tests also pass. Initial absent-CLI/normalizer failures, unsafe known-derivative acceptance and masked context-corruption fixture are retained for review; closed 43-field context now refuses consistently resealed unknown data. SQL `56d398e7…` retains exact predecessor `894174c0…`; matrix enumerates all five readers. Full integration/clean task exit and provider/HTTPS/aggregate-memory qualification remain open; earlier packets do not cover these bytes.
21: - LF-DX005 native registry/resource authority and isolated HTTP component pass: [focused evidence](qualification/progress/LF-T011/credential-driver-authority-component/receipt.json), source `a3bf68621b784b7d32b21e7dfcfbecb3bc9dec406c37be94c9eb788ffa2a8c3e`, 11 passing batches, 71 model / 26 runtime Rust, 21 restrictive-secret / four HTTP / 72 tooling tests, no incomplete outcomes; formatting, workspace all-target Clippy and dependency checks pass. [Independent review](qualification/reviews/LF-DX005/driver-authority-component-review.md) verifies 5,438 source entries, 22 streams, two manifests and four binaries. Closed `rustflow.http-version.v1` artifact identity, exact independent operator resources and private metadata-review tokens reject driver/build/scope/endpoint substitutions without resolving credentials. The HTTP component rejects reflected literals, including escaped JSON and one-byte chunks; the initial reflection failure and fixed masked endpoint fixture are retained. [Contract](docs/formats/http-version-component-v1-candidate.md) limits this to component evidence: no permitted workflow driver, fenced reporting, aggregate network/deadline proof, HTTPS/provider qualification, SDK/CLI enablement, schema change or LF-DX005 exit yet. Next consumes existing native task authority and the shared writer; actual production-data/reporting witness remains required.
22: - LF-DX005 pure metadata admission and restrictive protocol controls pass: [focused evidence](qualification/progress/LF-T011/credential-use-model-protocol/receipt.json), source `2aed2d3e05c426175c94bd77a0d9e3b4d8ad767659b9c74654c6aa0bf0c88579`, nine batches, 71 model Rust / 21 native secret / 72 tooling tests, no incomplete outcomes; formatting, workspace all-target Clippy and dependency check pass. [Independent partial review](qualification/reviews/LF-DX005/credential-model-protocol-review.md) verifies 5,410 source files, 18 streams, two manifests and four binaries. `CredentialUseContract` / `DeclaredResultReporting` and [contract](docs/formats/credential-use-v1-candidate.md) bind independent driver/build/operation/account/resource/private-delivery/reference/report facts, complete fixed-shape reports and finite structural limits. Initial missing-API red and resolved independent-fact/bounds gaps are retained. Hostile SUCCEEDED/FAILED wire proposals with invalid message IDs reach SECRET_OUTPUT_REFUSED before hashing, with no sensitive/result/slot/completion persistence. This is incremental metadata-only evidence, not full/clean qualification: no runtime/store consumer, shipped-driver registry, actual credentialed reporting execution or schema change yet. Restrictive mode stays unchanged; LF-DX005 remains IN_PROGRESS.
23: - LF-DX004 is DONE for prepared-Linux local output sets: [exit](qualification/tasks/LF-DX004/c5ab73bb7025/prepared-linux-output-sets/receipt.json), [clean qualification](qualification/progress/LF-T011/output-sets-clean-qualification/receipt.json), [independent review](qualification/reviews/LF-DX004/clean-exit-review.md). Isolated source `c5ab73bb7025f86e2454760225fa6d2b7507a681` at `target/d4`, scoped digest `11fc1a8a7f4a8a8fa9577c7131f044439d89401196c7965b965bda1d76bbb561`: 16 passing batches, 121 Rust / 1,071 developer-native / 83 reference, zero incomplete outcomes, initial/final clean source and fresh locked/offline nonincremental build. Review verifies 5,369 source entries, 32 streams, two manifests and four binaries. [Preservation](qualification/progress/LF-DX004/isolated-checkpoint/receipt.json) retains root copies and confirms original HEAD/index/seven old worktrees. Shared scalar/file/optional/zero-output capability, atomicity/fault controls and explicit candidate refusal matrix meet this slice; LF-T011/Q07, W03/W09/W14, full imports/platforms/performance/release remain open. LF-DX005 contract is inspected and active; restrictive secret mode stays unchanged while trusted driver reporting is implemented.
24: ### Retained checkpoints
```

## N03 — `python/flow_sdk/authoring.py:285–438`

```text
285:         return graph._call(self, arguments.arguments)
286: 
287: 
288: def task(function=None, **options):
289:     def decorate(function):
290:         return Task(function, **options)
291:     return decorate(function) if function is not None else decorate
292: 
293: 
294: def _provider_declaration():
295:     raise RuntimeError('Native driver dispatch required')
296: 
297: 
298: def http_version(credential=None,*,resource=None,endpoint=None,account_scope=None,resource_scope=None,subject_id=None,task_id='http_version'):
299:     if resource is not None:
300:         _require(all(value is None for value in (credential,endpoint,account_scope,resource_scope,subject_id)))
301:         return provider_operation('rustflow.http-version.v1','read_version',resource=resource,task_id=task_id)
302:     _require(type(credential) is BindingRef and credential.binding.get('kind')=='secret')
303:     _require(all(type(value) is str for value in (endpoint,account_scope,resource_scope,subject_id)))
304:     return provider_operation('rustflow.http-version.v1','read_version',task_id=task_id,
305:         credential=credential,endpoint=endpoint,account_scope=account_scope,resource_scope=resource_scope,subject_id=subject_id)
306: 
307: 
308: def provider_operation(provider_id,operation,*,resource='',outputs=('data','check','metrics'),task_id=None,**bindings):
309:     _require(type(provider_id) is str and type(operation) is str)
310:     _require(type(outputs) in (list,tuple) and all(type(name) is str for name in outputs))
311:     _require(all(name.isascii() and name.isidentifier() and name!='context' for name in bindings))
312:     declaration=Task(_provider_declaration,task_id=task_id or operation,outputs={name:Output() for name in outputs})
313:     declaration.signature=inspect.Signature([inspect.Parameter(name,inspect.Parameter.POSITIONAL_OR_KEYWORD) for name in bindings])
314:     _require(type(resource) is str)
315:     declaration.provider=dict(provider_id=provider_id,operation=operation,resource_ref=resource)
316:     return declaration(**bindings)
317: 
318: 
319: class DAG:
320:     def __init__(self, dag_id, *, parameters=None):
321:         self.dag_id = _identifier(dag_id)
322:         _require(parameters is None or type(parameters) is dict)
323:         for name in parameters or {}:_identifier(name)
324:         self.parameters = _value(parameters or {})
325:         self._calls, self._edges, self._paths, self._occurrences = [], [], set(), {}
326:         self._output_names = {}
327:         self._token = None
328:         self._group, self._groups = (), set()
329: 
330:     def __enter__(self):
331:         _require(_active.get() is None and self._token is None)
332:         self._token = _active.set(self)
333:         return self
334: 
335:     def __exit__(self, *error):
336:         _active.reset(self._token)
337:         self._token = None
338: 
339:     def _edge(self, source, target, kind, output, input_name):
340:         _require(len(self._edges) < 1024, _LIMIT)
341:         self._edges.append(dict(from_task=source, to_task=target, kind=kind, output_name=output, input_name=input_name))
342: 
343:     def _call(self, declaration, arguments):
344:         _require(len(self._calls) < 1024, _LIMIT)
345:         name = declaration.__wrapped__.__name__
346:         key = self._group+(name,)
347:         occurrence = self._occurrences.get(key, 0)+1
348:         self._occurrences[key] = occurrence
349:         short = _identifier(declaration.task_id if declaration.task_id is not None else name if occurrence == 1 else name+'_'+str(occurrence), True)
350:         path = _identifier('/'.join((*self._group,short)), True)
351:         _require(path not in self._paths)
352:         bindings = {}
353:         for name, value in arguments.items():
354:             if type(value) is BindingRef:
355:                 bindings[name] = dict(value.binding)
356:             elif isinstance(value, OutputRef):
357:                 _require(value._dag is self)
358:                 bindings[name] = dict(kind='output', task_path=value.task_path, output_name=value.output_name)
359:                 self._edge(value.task_path, path, 'DATA', value.output_name, name)
360:             elif isinstance(value, TaskRef):
361:                 raise AuthoringError(_INVALID)
362:             else:
363:                 bindings[name] = dict(kind='literal', value=_value(value))
364:         self._paths.add(path)
365:         self._calls.append((path, declaration, bindings))
366:         names=tuple(declaration.outputs)
367:         self._output_names[path]=names
368:         return OutputRef(self,path,names[0]) if len(names)==1 else TaskRef(self,path)
369: 
370:     def definition(self, context):
371:         tasks = []
372:         for path, declaration, bindings in self._calls:
373:             function = declaration.__wrapped__
374:             provider=getattr(declaration,'provider',None)
375:             _require(provider is not None or function.__module__ == context['module_name'], _CALLABLE)
376:             implementation=(dict(kind='provider_operation',**provider,contract_id=None,implementation_id=None,environment_id=context['environment_id'])
377:                 if provider is not None else dict(kind='python',module=context['module_name'],qualname=function.__qualname__+'.__wrapped__',source_identity=context['implementation_identity'],environment_id=context['environment_id']))
378:             tasks.append(dict(path=path, implementation=implementation,
379:                 bindings=bindings, outputs=[spec.contract(name) for name,spec in declaration.outputs.items()],
380:                 control_rule='all_success', effect_contract=dict(kind='OPAQUE', adapter_id=None, scope_id=None, dedup_contract_id=None),
381:                 dependency_contract=dict(mode='OPAQUE_NONCACHEABLE', code_ids=[context['implementation_identity']],
382:                     environment_id=context['environment_id'], context_fields=[], scope_observation_ids=[]),
383:                 configuration={'tag':'map','entries':{}}, execution_policy_id=context['policy_id'], resources=dict(context['resources'],staging_bytes=str(declaration.max_bytes*sum(spec.codec=='file' for spec in declaration.outputs.values()))) if any(spec.codec=='file' for spec in declaration.outputs.values()) else context['resources'],
384:                 mapping_id=None, partition_policy_id=None, branch_contract_id=None, continuation_contract_id=None, required_validator_ids=[]))
385:         result = dict(dag_id=self.dag_id, tasks=tasks, edges=self._edges, component_lock_ids=[], construction_observation_ids=[],
386:             parameters=self.parameters, schedule_id=None, partition_policy_ids=[], required_outputs=[], operational_policy_id=context['policy_id'])
387:         requests = {path:declaration.configuration_request for path,declaration,_ in self._calls if declaration.configuration_request is not None}
388:         if requests:result['configuration_requests'] = requests
389:         return result
390: 
391: 
392: @contextmanager
393: def TaskGroup(group_id):
394:     graph = _active.get()
395:     _require(isinstance(graph,DAG))
396:     _require(len(graph._group)<32 and len(graph._groups)<1024,_LIMIT)
397:     parts = (*graph._group,_identifier(group_id))
398:     _require(sum(map(len,parts))+len(parts)-1<=1024,_LIMIT)
399:     path = '/'.join(parts)
400:     _require(path not in graph._groups)
401:     graph._groups.add(path)
402:     previous,graph._group = graph._group,parts
403:     try:yield
404:     finally:graph._group = previous
405: 
406: 
407: def dag(function=None, *, dag_id=None):
408:     def decorate(function):
409:         _require(_sync_function(function), _CALLABLE)
410:         def construct(*args, **kwargs):
411:             graph = DAG(dag_id or function.__name__)
412:             with graph:
413:                 function(*args, **kwargs)
414:             return graph
415:         return construct
416:     return decorate(function) if function is not None else decorate
417: 
418: 
419: def definition_from_module(module, context):
420:     graphs = {id(value): value for value in module.__dict__.values() if isinstance(value, DAG)}
421:     _require(len(graphs) == 1)
422:     return next(iter(graphs.values())).definition(context)
423: 
424: 
425: def _invoke(module, name, inputs, binding, configuration, file_outputs=None, file_inputs=None, runtime=None, secret_inputs=None):
426:     declaration = module.__dict__.get(name)
427:     _require(type(declaration) is Task, _CALLABLE)
428:     inputs=dict(inputs)
429:     for key, descriptor in (file_inputs or {}).items():
430:         _require(key in inputs and inputs[key] == descriptor['result_id'])
431:         inputs[key]=ManagedInputFile(descriptor)
432:     context = TaskContext(binding, configuration, file_outputs, runtime)
433:     if declaration.context_parameter is not None:
434:         inputs = dict(inputs, context=context)
435:     returned = declaration.__wrapped__(**inputs)
436:     if not declaration.outputs:
437:         _require(returned is None and not secret_inputs,_CODEC)
438:         return []
```

## N04 — `crates/flow-runtime/src/python_builder.rs:25–54`

```text
25:     include_str!("../../../python/rustflow_worker/builder.py")
26: );
27: const MODULE: &str = "rustflow_captured";
28: fn builtin_dependencies(profile: &OperationalProfile) -> Result<Value, Error> {
29:     let package = crate::sdk_bundle::SdkPackage::shipped(profile)?;
30:     let mut dependencies = object!([
31:         {"path":"builtin:rustflow_worker/builder.py","digest":identity::blob_digest(SOURCE.as_bytes()),"size_bytes":SOURCE.len().to_string(),"role":"TRUSTED_BOOTSTRAP"},
32:         {"path":"builtin:flow_sdk/authoring.py","digest":identity::blob_digest(SDK.as_bytes()),"size_bytes":SDK.len().to_string(),"role":"TRUSTED_BOOTSTRAP"},
33:         {"path":"builtin:flow_sdk/bundle-v1","digest":package.description()["sha256"],"size_bytes":package.bytes().len().to_string(),"role":"TRUSTED_BOOTSTRAP"},
34:         {"path":"builtin:flow_sdk/bundle-budget-v1","digest":identity::blob_digest(crate::sdk_bundle::BUDGET_SOURCE.as_bytes()),"size_bytes":crate::sdk_bundle::BUDGET_SOURCE.len().to_string(),"role":"TRUSTED_BOOTSTRAP"},
35:         {"path":"builtin:rustflow_worker/task.py","digest":identity::blob_digest(python_worker::TASK_SOURCE.as_bytes()),"size_bytes":python_worker::TASK_SOURCE.len().to_string(),"role":"TRUSTED_BOOTSTRAP"},
36:         {"path":"builtin:rustflow_worker/provider_task.py","digest":identity::blob_digest(python_worker::PROVIDER_TASK_SOURCE.as_bytes()),"size_bytes":python_worker::PROVIDER_TASK_SOURCE.len().to_string(),"role":"TRUSTED_BOOTSTRAP"}
37:     ]);
38:     for (id, operation) in crate::provider_registry::OPERATIONS {
39:         let descriptor = crate::provider_registry::descriptor(id, operation)?;
40:         let implementation = &descriptor["implementation"];
41:         dependencies.as_array_mut().ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?.push(object!({"path":implementation["artifact_path"],"digest":implementation["artifact_digest"],"size_bytes":implementation["artifact_size_bytes"],"role":"TRUSTED_DRIVER_EXECUTOR"}));
42:     }
43:     Ok(dependencies)
44: }
45: fn contract() -> Result<Value, Error> {
46:     serde_json::from_str(include_str!(
47:         "../../../contracts/python-builder-interpreter.json"
48:     ))
49:     .map_err(|_| Error("INVALID_BUILDER_CONTRACT"))
50: }
51: fn interpreter_identity(contract: &Value, limits: Limits) -> Result<String, Error> {
52:     identity::content_id(
53:         "fingerprint",
54:         &object!({"implementation":contract["implementation"],"version":contract["version"],
```

## N05 — `crates/flow-runtime/src/task_worker.rs:35–61`

```text
35: fn bind_sdk(
36:     mut inputs: Value,
37:     package: Option<&crate::sdk_bundle::SdkPackage>,
38: ) -> Result<Value, Error> {
39:     let executor = inputs
40:         .as_object_mut()
41:         .ok_or(Error("INVALID_TASK_INPUT"))?
42:         .remove("executor_digest")
43:         .ok_or(Error("EXECUTOR_BINDING_MISMATCH"))?;
44:     let source = if inputs.get("driver_authorization").is_some() {
45:         python_worker::PROVIDER_TASK_SOURCE
46:     } else {
47:         python_worker::TASK_SOURCE
48:     };
49:     if executor != identity::blob_digest(source.as_bytes()) {
50:         return Err(Error("EXECUTOR_BINDING_MISMATCH"));
51:     }
52:     inputs["executor"] = object!({"source_utf8":source,"source_digest":executor});
53:     if let Some(digest) = inputs
54:         .as_object_mut()
55:         .ok_or(Error("INVALID_TASK_INPUT"))?
56:         .remove("sdk_bundle_digest")
57:     {
58:         let package = package.ok_or(Error("SDK_BINDING_MISMATCH"))?;
59:         if digest != package.description()["sha256"] {
60:             return Err(Error("SDK_BINDING_MISMATCH"));
61:         }
```

## N06 — `crates/flow-runtime/src/provider_registry.rs:180–278`

```text
180: pub fn bind(payload: &mut Value, environment: &Value, resources: &Value) -> Result<(), Error> {
181:     bind_with_limits(payload,environment,resources,limits())
182: }
183: pub fn bind_with_limits(payload: &mut Value,environment: &Value,resources: &Value,limits: Limits)->Result<(),Error> {
184:     flow_model::identity::canonical(payload,limits)?;
185:     let mut candidate=payload.clone();
186:     bind_checked(&mut candidate,environment,resources)?;
187:     *payload=candidate;Ok(())
188: }
189: fn bind_checked(payload: &mut Value,environment: &Value,resources: &Value)->Result<(),Error> {
190:     let tasks=payload.as_object_mut().and_then(|root|root.get_mut("tasks")).and_then(Value::as_array_mut).ok_or(Error("INVALID_RECORD"))?;
191:     for task in tasks {
192:         let object=task.as_object_mut().ok_or(Error("INVALID_RECORD"))?;
193:         for field in ["implementation","bindings","dependency_contract","effect_contract"] {
194:             if object.get(field).is_none_or(|value|!value.is_object()) {return Err(Error("INVALID_RECORD"));}
195:         }
196:         let implementation=object.get_mut("implementation").ok_or(Error("INVALID_RECORD"))?;
197:         if implementation["kind"] != "provider_operation" {
198:             continue;
199:         }
200:         flow_model::value::exact_fields(implementation.as_object().ok_or(Error("INVALID_PROVIDER_IMPLEMENTATION"))?,
201:             &["kind","provider_id","operation","contract_id","implementation_id","environment_id","resource_ref"])?;
202:         let descriptor = descriptor(
203:             implementation["provider_id"]
204:                 .as_str()
205:                 .ok_or(Error("INVALID_PROVIDER_IMPLEMENTATION"))?,
206:             implementation["operation"]
207:                 .as_str()
208:                 .ok_or(Error("INVALID_PROVIDER_IMPLEMENTATION"))?,
209:         )?;
210:         for field in ["contract_id", "implementation_id"] {
211:             let expected = if field == "contract_id" {
212:                 &descriptor["contract"][field]
213:             } else {
214:                 &descriptor["implementation"][field]
215:             };
216:             if !implementation[field].is_null() && implementation[field] != *expected {
217:                 return Err(Error("PROVIDER_IMPLEMENTATION_ID_MISMATCH"));
218:             }
219:             implementation[field] = expected.clone();
220:         }
221:         if implementation["environment_id"] != *environment {
222:             return Err(Error("ENVIRONMENT_MISMATCH"));
223:         }
224:         let resource = implementation["resource_ref"]
225:             .as_str()
226:             .ok_or(Error("INVALID_PROVIDER_IMPLEMENTATION"))?
227:             .to_owned();
228:         if !resource.is_empty() {
229:             if task["bindings"] != json!({}) {
230:                 return Err(Error("PROVIDER_RESOURCE_OVERRIDE_FORBIDDEN"));
231:             }
232:             let selected = resources
233:                 .as_array()
234:                 .ok_or(Error("INVALID_DRIVER_GRANT"))?
235:                 .iter()
236:                 .find(|entry| {
237:                     entry["resource_ref"] == resource && entry["descriptor"] == descriptor
238:                 })
239:                 .ok_or(Error("DRIVER_RESOURCE_NOT_AUTHORIZED"))?;
240:             for field in descriptor["contract"]["input_fields"]
241:                 .as_array()
242:                 .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?
243:             {
244:                 let field = field.as_str().ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?;
245:                 task["bindings"][field] =
246:                     json!({"kind":"literal","value":{"tag":"text","value":selected[field]}});
247:             }
248:             for credential in descriptor["contract"]["credential_inputs"]
249:                 .as_array()
250:                 .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?
251:             {
252:                 let name = credential
253:                     .as_str()
254:                     .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?;
255:                 task["bindings"][name] = json!({"kind":"secret","reference_id":selected["reference_id"],"capability_scope":selected["capability_scope"]});
256:             }
257:         }
258:         task["dependency_contract"]["code_ids"] =
259:             json!([task["implementation"]["implementation_id"]]);
260:         task["effect_contract"]["kind"] =
261:             if descriptor["contract"]["capability"] == "EXTERNAL_OBSERVATION" {
262:                 json!("OBSERVATION")
263:             } else {
264:                 json!("MANAGED")
265:             };
266:     }
267:     Ok(())
268: }
269: 
270: pub fn validate_configuration(request: &Value) -> Result<(), Error> {
271:     match (request["driver_id"].as_str(), request["operation"].as_str()) {
272:         (Some(HTTP_ID), Some("read_version")) => validate_endpoint(
273:             request["endpoint"]
274:                 .as_str()
275:                 .ok_or(Error("INVALID_DRIVER_ENDPOINT"))?,
276:         ),
277:         (Some(TEXT_ID), Some("summarize")) => {
278:             if request["text"].as_str().is_some_and(|s| s.len() <= 4096) {
```

## N07 — `crates/flow-model/src/provider_operation.rs:1–96`

```text
1: //! Portable operation metadata. No executable artifacts, URI policy or registry.
2: use crate::{Error, Limits, identity, value};
3: use serde_json::{Value, json};
4: 
5: pub const EXECUTOR_ABI: &str = "provider-python/1";
6: pub fn seal_descriptor(
7:     mut contract: Value,
8:     mut implementation: Value,
9:     limits: Limits,
10: ) -> Result<Value, Error> {
11:     contract["contract_id"] = identity::content_id("contract", &contract, limits)?.into();
12:     implementation["contract_id"] = contract["contract_id"].clone();
13:     let identity_body = json!({"contract_id":contract["contract_id"],"artifact_digest":implementation["artifact_digest"],
14:         "entrypoint":implementation["entrypoint"],"executor_abi":implementation["executor_abi"]});
15:     implementation["implementation_id"] =
16:         identity::content_id("fingerprint", &identity_body, limits)?.into();
17:     let descriptor = json!({"contract":contract,"implementation":implementation});
18:     validate_descriptor(&descriptor, limits)?;
19:     Ok(descriptor)
20: }
21: pub fn validate_descriptor(descriptor: &Value, limits: Limits) -> Result<(), Error> {
22:     identity::canonical(descriptor, limits)?;
23:     value::exact_fields(
24:         descriptor
25:             .as_object()
26:             .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?,
27:         &["contract", "implementation"],
28:     )?;
29:     let contract = &descriptor["contract"];
30:     value::exact_fields(
31:         contract
32:             .as_object()
33:             .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?,
34:         &[
35:             "schema_version",
36:             "provider_id",
37:             "operation",
38:             "capability",
39:             "semantic_revision",
40:             "input_fields",
41:             "credential_inputs",
42:             "report_outputs",
43:             "contract_id",
44:         ],
45:     )?;
46:     if contract["schema_version"] != 1 {
47:         return Err(Error("UNSUPPORTED_PROVIDER_CONTRACT"));
48:     }
49:     if contract["semantic_revision"].as_u64().is_none_or(|revision|revision==0) {return Err(Error("UNSUPPORTED_PROVIDER_CONTRACT"));}
50:     if !matches!(
51:         contract["capability"].as_str(),
52:         Some("EXTERNAL_OBSERVATION" | "BOUNDED_INVOKE")
53:     ) {
54:         return Err(Error("UNSUPPORTED_PROVIDER_CAPABILITY"));
55:     }
56:     for name in ["provider_id", "operation"] {
57:         identifier(&contract[name])?;
58:     }
59:     for field in ["input_fields", "credential_inputs"] {
60:         let mut names = std::collections::BTreeSet::new();
61:         for name in contract[field]
62:             .as_array()
63:             .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?
64:         {
65:             if !names.insert(identifier(name)?) {
66:                 return Err(Error("DUPLICATE_PROVIDER_FIELD"));
67:             }
68:         }
69:     }
70:     let inputs=contract["input_fields"].as_array().ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?;
71:     for required in ["account_scope","resource_scope","subject_id"] {if !inputs.iter().any(|name|name==required) {return Err(Error("INVALID_PROVIDER_DESCRIPTOR"));}}
72:     for input in inputs {
73:         let name=input.as_str().ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?;
74:         if matches!(name,"driver_id"|"operation"|"context") || !name.bytes().enumerate().all(|(i,b)|b==b'_'||b.is_ascii_alphabetic()||(i>0&&b.is_ascii_digit())) {return Err(Error("INVALID_PROVIDER_DESCRIPTOR"));}
75:     }
76:     let credentials=contract["credential_inputs"].as_array().ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?;
77:     if credentials.len()>1 || credentials.first().is_some_and(|name|name!="credential") || credentials.iter().any(|name|inputs.contains(name)) {return Err(Error("UNSUPPORTED_PROVIDER_CREDENTIALS"));}
78:     let mut outputs=contract["report_outputs"].as_array().ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?.clone();
79:     for output in &mut outputs {
80:         value::exact_fields(output.as_object().ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?,&["name","kind","metric_names"])?;
81:         output["subject_id"]=json!("contract-validation");
82:     }
83:     let grammar=json!({"schema_version":1,"driver_id":contract["provider_id"],"driver_build_digest":format!("sha256:{}","0".repeat(64)),"operation":contract["operation"],
84:         "account_scope":"validation","resource_scope":"validation","delivery":"SUPERVISED_PRIVATE_FRAME_V1","credential_bindings":{},
85:         "reporting":{"mode":"DECLARED_DRIVER_METADATA_V1","outputs":outputs}});
86:     crate::credential_use::CredentialUseContract::parse(&grammar,limits)?;
87:     let mut semantic = contract.clone();
88:     semantic
89:         .as_object_mut()
90:         .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?
91:         .remove("contract_id");
92:     if contract["contract_id"] != identity::content_id("contract", &semantic, limits)? {
93:         return Err(Error("PROVIDER_CONTRACT_ID_MISMATCH"));
94:     }
95:     let implementation = &descriptor["implementation"];
96:     value::exact_fields(
```

## N08 — `crates/flow-store/src/storage_format.rs:1–85`

```text
1: //! Explicit semantic compatibility, independent of DDL source provenance.
2: use flow_model::{Error, Limits, identity, json, value};
3: use serde_json::Value;
4: pub const HEADER_MAGIC: &[u8; 5] = b"lf/2\n";
5: pub const MANIFEST_SOURCE: &str = include_str!("../../../contracts/storage-contracts-v1.json");
6: pub fn manifest() -> Result<Value, Error> {
7:     json::parse(MANIFEST_SOURCE.as_bytes(), limits())
8: }
9: pub fn limits() -> Limits {
10:     Limits {
11:         bytes: 4096,
12:         depth: 16,
13:         nodes: 512,
14:         integer_digits: 32,
15:     }
16: }
17: pub fn validate_manifest(manifest: &Value) -> Result<(), Error> {
18:     identity::canonical(manifest, limits())?;
19:     value::exact_fields(
20:         manifest
21:             .as_object()
22:             .ok_or(Error("INVALID_STORE_CONTRACT"))?,
23:         &[
24:             "manifest_version",
25:             "record_identity_major",
26:             "required_contracts",
27:             "optional_contracts",
28:         ],
29:     )?;
30:     if manifest["manifest_version"] != 1 || manifest["record_identity_major"] != 1 {
31:         return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
32:     }
33:     let supported = self::manifest()?;
34:     let required = manifest["required_contracts"]
35:         .as_object()
36:         .ok_or(Error("INVALID_STORE_CONTRACT"))?;
37:     for (name, version) in required {
38:         if supported["required_contracts"].get(name) != Some(version) {
39:             return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
40:         }
41:     }
42:     for (name, version) in supported["required_contracts"]
43:         .as_object()
44:         .ok_or(Error("INVALID_STORE_CONTRACT"))?
45:     {
46:         if required.get(name) != Some(version) {
47:             return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
48:         }
49:     }
50:     // Explicit optional labels are informational only and grant no decoding or
51:     // authority capability. Any required feature must be in required_contracts.
52:     for version in manifest["optional_contracts"]
53:         .as_object()
54:         .ok_or(Error("INVALID_STORE_CONTRACT"))?
55:         .values()
56:     {
57:         if version.as_u64().is_none_or(|version| version == 0) {
58:             return Err(Error("INVALID_STORE_CONTRACT"));
59:         }
60:     }
61:     Ok(())
62: }
63: pub fn digest(manifest: &Value) -> Result<String, Error> {
64:     validate_manifest(manifest)?;
65:     Ok(identity::blob_digest(&identity::canonical(
66:         manifest,
67:         limits(),
68:     )?))
69: }
70: 
71: #[cfg(test)]
72: mod tests {
73:     use super::*;
74:     #[test]
75:     fn unsupported_required_contracts_are_distinct_from_compatible_optional_labels() {
76:         let mut valid = manifest().unwrap();
77:         valid["optional_contracts"]["display-only"] = serde_json::json!(1);
78:         assert!(validate_manifest(&valid).is_ok());
79:         valid["required_contracts"]["provider-operation"] = serde_json::json!(2);
80:         assert_eq!(
81:             validate_manifest(&valid),
82:             Err(Error("UNSUPPORTED_STORE_CONTRACT"))
83:         );
84:         let mut unknown = manifest().unwrap();
85:         unknown["required_contracts"]["unknown-privilege"] = serde_json::json!(1);
```

## N09 — `crates/flow-store/src/workspace.rs:121–184`

```text
121:     name: &str,
122:     profile: &OperationalProfile,
123: ) -> Result<Option<Value>, Error> {
124:     root.read(name, profile.limits.bytes)?
125:         .map(|raw| json::parse(&raw, profile.limits))
126:         .transpose()
127: }
128: 
129: fn header(root: &Root, profile: &OperationalProfile) -> Result<Option<Value>, Error> {
130:     let Some(mut file) = root.open_file("format.json", false, false)? else {
131:         return Ok(None);
132:     };
133:     let mut prefix = [0; 5];
134:     file.read_exact(&mut prefix)
135:         .map_err(|_| Error("CORRUPT_STORE"))?;
136:     if &prefix != crate::storage_format::HEADER_MAGIC {
137:         return Err(Error("UNSUPPORTED_FORMAT"));
138:     }
139:     let mut bytes = Vec::new();
140:     file.take(4097)
141:         .read_to_end(&mut bytes)
142:         .map_err(|_| Error("STORAGE_IO"))?;
143:     if bytes.len() > 4096 {
144:         return Err(Error("RESOURCE_LIMIT"));
145:     }
146:     let data = json::parse(&bytes, profile.limits)?;
147:     exact_fields(
148:         data.as_object().ok_or(Error("CORRUPT_STORE"))?,
149:         &[
150:             "schema_version",
151:             "schema_digest",
152:             "record_contracts",
153:             "record_contracts_digest",
154:             "ddl_source_digest",
155:             "selected_store",
156:             "workspace_id",
157:             "incarnation",
158:             "profile_id",
159:         ],
160:     )?;
161:     if data["schema_version"] != 2 || data["schema_digest"] != sqlite::physical_schema_digest()? {
162:         return Err(Error("UNSUPPORTED_STORE_SCHEMA"));
163:     }
164:     if data["record_contracts_digest"] != crate::storage_format::digest(&data["record_contracts"])?
165:     {
166:         return Err(Error("CORRUPT_STORE"));
167:     }
168:     if data["selected_store"] != "SQLITE_WAL" {
169:         return Err(Error("UNSUPPORTED_STORE_BRANCH"));
170:     }
171:     if !valid_event("workspace", &data["workspace_id"])
172:         || !valid_event("incarnation", &data["incarnation"])
173:     {
174:         return Err(Error("CORRUPT_STORE"));
175:     }
176:     Ok(Some(data))
177: }
178: 
179: fn canonical(body: &Value, profile: &OperationalProfile) -> Result<Vec<u8>, Error> {
180:     identity::canonical(
181:         body,
182:         flow_model::Limits {
183:             bytes: profile.limit("transaction_batch_bytes")?,
184:             ..profile.limits
```

## N10 — `crates/flow-store/src/sqlite.rs:164–285`

```text
164:                 None,
165:                 "wal_autocheckpoint",
166:                 i64::try_from(pages).map_err(|_| Error("UNSUPPORTED_PROFILE"))?,
167:             )
168:             .map_err(error)?;
169:         connection
170:             .pragma_update(
171:                 None,
172:                 "journal_size_limit",
173:                 i64::try_from(profile.limit("wal_growth_bytes")?)
174:                     .map_err(|_| Error("UNSUPPORTED_PROFILE"))?,
175:             )
176:             .map_err(error)?;
177:     } else {
178:         connection
179:             .pragma_update(None, "query_only", true)
180:             .map_err(error)?;
181:     }
182:     let mode: String = connection
183:         .pragma_query_value(None, "journal_mode", |row| row.get(0))
184:         .map_err(error)?;
185:     let synchronous: i64 = connection
186:         .pragma_query_value(None, "synchronous", |row| row.get(0))
187:         .map_err(error)?;
188:     if mode != "wal" || (writer && synchronous != 2) {
189:         return Err(Error("UNSUPPORTED_STORE_SETTINGS"));
190:     }
191:     Ok(connection)
192: }
193: 
194: type SchemaRow = (String, String, String, Option<String>);
195: 
196: fn signature(connection: &Connection) -> Result<Vec<SchemaRow>, Error> {
197:     let mut statement=connection.prepare("SELECT type,name,tbl_name,sql,length(CAST(type AS BLOB))+length(CAST(name AS BLOB))+length(CAST(tbl_name AS BLOB))+coalesce(length(CAST(sql AS BLOB)),0) FROM sqlite_schema ORDER BY name LIMIT 129").map_err(error)?;
198:     let mut query = statement.query([]).map_err(error)?;
199:     let mut rows = Vec::new();
200:     let mut bytes = 0usize;
201:     while let Some(row) = query.next().map_err(error)? {
202:         let size: i64 = row.get(4).map_err(error)?;
203:         bytes = bytes
204:             .checked_add(usize::try_from(size).map_err(|_| Error("RESOURCE_LIMIT"))?)
205:             .ok_or(Error("RESOURCE_LIMIT"))?;
206:         if bytes > 262144 || rows.len() == 128 {
207:             return Err(Error("RESOURCE_LIMIT"));
208:         }
209:         rows.push((
210:             row.get(0).map_err(error)?,
211:             row.get(1).map_err(error)?,
212:             row.get(2).map_err(error)?,
213:             row.get(3).map_err(error)?,
214:         ));
215:     }
216:     if rows.len() > 128 {
217:         return Err(Error("RESOURCE_LIMIT"));
218:     }
219:     Ok(rows)
220: }
221: 
222: fn catalogue_digest(connection: &Connection) -> Result<String, Error> {
223:     let mut hash = flow_model::identity::BlobHasher::default();
224:     hash.update(b"rustflow-sqlite-catalogue\0\x00\x01")?;
225:     let rows = signature(connection)?;
226:     hash.update(&(rows.len() as u64).to_be_bytes())?;
227:     let mut tokens_left = 32768usize;
228:     for (kind, name, table, sql) in rows {
229:         for field in [&kind, &name, &table] {
230:             hash.update(&(field.len() as u64).to_be_bytes())?;
231:             hash.update(field.as_bytes())?;
232:         }
233:         if let Some(sql) = sql {
234:             hash.update(&[1])?;
235:             let tokens = crate::ddl::tokens(&sql, tokens_left, 262144)?;
236:             tokens_left -= tokens.len();
237:             hash.update(&(tokens.len() as u64).to_be_bytes())?;
238:             for token in tokens {
239:                 hash.update(&(token.len() as u64).to_be_bytes())?;
240:                 hash.update(token.as_bytes())?;
241:             }
242:         } else {
243:             hash.update(&[0])?;
244:         }
245:     }
246:     Ok(hash.finish().0)
247: }
248: pub fn physical_schema_digest() -> Result<String, Error> {
249:     let expected = Connection::open_in_memory().map_err(error)?;
250:     expected.execute_batch(SCHEMA).map_err(error)?;
251:     catalogue_digest(&expected)
252: }
253: pub fn ddl_source_digest() -> String {
254:     flow_model::identity::blob_digest(SCHEMA.as_bytes())
255: }
256: 
257: pub(crate) fn validate_schema(connection: &Connection) -> Result<(), Error> {
258:     let expected = Connection::open_in_memory().map_err(error)?;
259:     expected.execute_batch(SCHEMA).map_err(error)?;
260:     if catalogue_digest(connection)? != catalogue_digest(&expected)? {
261:         return Err(Error("UNSUPPORTED_STORE_SCHEMA"));
262:     }
263:     let digest: String = connection.query_row("SELECT schema_digest FROM schema_info WHERE singleton=1 AND schema_major=1 AND selected_store='SQLITE_WAL'", [], |row| row.get(0)).map_err(error)?;
264:     if digest != catalogue_digest(&expected)? {
265:         return Err(Error("UNSUPPORTED_STORE_SCHEMA"));
266:     }
267:     Ok(())
268: }
269: 
270: #[cfg(test)]
271: mod catalogue_tests {
272:     use super::*;
273:     #[test]
274:     fn actual_catalogue_signature_retains_constraints_fk_collation_indexes_and_options() {
275:         let ddl="CREATE TABLE parent(id INTEGER PRIMARY KEY) STRICT; CREATE TABLE child(id INTEGER PRIMARY KEY,parent_id INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED,name TEXT COLLATE BINARY CHECK(length(name)>0)) STRICT; CREATE INDEX child_name ON child(lower(name)) WHERE id>0;";
276:         let signature=|source:&str|{let db=Connection::open_in_memory().unwrap();db.execute_batch(source).unwrap();catalogue_digest(&db).unwrap()};
277:         let expected=signature(ddl);
278:         assert_eq!(expected,signature(&ddl.replace("CREATE TABLE","CREATE /* source */ TABLE")));
279:         for changed in [ddl.replace("length(name)>0","length(name)>1"),ddl.replace("DEFERRABLE INITIALLY DEFERRED","NOT DEFERRABLE INITIALLY IMMEDIATE"),
280:             ddl.replace("COLLATE BINARY","COLLATE NOCASE"),ddl.replace("CREATE INDEX","CREATE UNIQUE INDEX"),ddl.replace("lower(name)","upper(name)"),
281:             ddl.replace("WHERE id>0","WHERE id>=0"),ddl.replace(" STRICT","")] {
282:             assert_ne!(expected,signature(&changed));
283:         }
284:     }
285: }
```

## N11 — `crates/flow-store/src/ddl.rs:1–91`

```text
1: //! Versioned lexical DDL identity. Quoted bytes/operators remain significant;
2: //! only insignificant whitespace and comments outside quotes are excluded.
3: use flow_model::Error;
4: 
5: pub(crate) fn tokens(sql: &str, max_tokens: usize, max_bytes: usize) -> Result<Vec<&str>, Error> {
6:     if sql.len() > max_bytes {
7:         return Err(Error("RESOURCE_LIMIT"));
8:     }
9:     let bytes = sql.as_bytes();
10:     let mut i = 0;
11:     let mut result = Vec::new();
12:     while i < bytes.len() {
13:         if bytes[i].is_ascii_whitespace() {
14:             i += 1;
15:             continue;
16:         }
17:         if bytes[i..].starts_with(b"--") {
18:             while i < bytes.len() && bytes[i] != b'\n' {
19:                 i += 1;
20:             }
21:             continue;
22:         }
23:         if bytes[i..].starts_with(b"/*") {
24:             i += 2;
25:             while i + 1 < bytes.len() && !bytes[i..].starts_with(b"*/") {
26:                 i += 1;
27:             }
28:             if i + 1 >= bytes.len() {
29:                 return Err(Error("INVALID_DDL_SIGNATURE"));
30:             }
31:             i += 2;
32:             continue;
33:         }
34:         let start = i;
35:         let first = bytes[i];
36:         if matches!(first, b'\'' | b'"' | b'`' | b'[') {
37:             let end = if first == b'[' { b']' } else { first };
38:             i += 1;
39:             let mut closed = false;
40:             while i < bytes.len() {
41:                 if bytes[i] == end {
42:                     i += 1;
43:                     if end != b']' && i < bytes.len() && bytes[i] == end {
44:                         i += 1;
45:                         continue;
46:                     }
47:                     closed = true;
48:                     break;
49:                 }
50:                 i += 1;
51:             }
52:             if !closed {
53:                 return Err(Error("INVALID_DDL_SIGNATURE"));
54:             }
55:         } else if first.is_ascii_alphanumeric() || first == b'_' || first >= 128 {
56:             i += 1;
57:             while i < bytes.len()
58:                 && (bytes[i].is_ascii_alphanumeric()
59:                     || bytes[i] == b'_'
60:                     || bytes[i] == b'$'
61:                     || bytes[i] >= 128)
62:             {
63:                 i += 1;
64:             }
65:         } else {
66:             i += 1;
67:             if i < bytes.len()
68:                 && matches!(
69:                     (first, bytes[i]),
70:                     (b'|', b'|')
71:                         | (b'<', b'=')
72:                         | (b'>', b'=')
73:                         | (b'!', b'=')
74:                         | (b'<', b'>')
75:                         | (b'=', b'=')
76:                         | (b'<', b'<')
77:                         | (b'>', b'>')
78:                         | (b'-', b'>')
79:                 )
80:             {
81:                 i += 1;
82:                 if bytes[start..i] == *b"->" && i < bytes.len() && bytes[i] == b'>' {
83:                     i += 1;
84:                 }
85:             }
86:         }
87:         if result.len() == max_tokens {
88:             return Err(Error("RESOURCE_LIMIT"));
89:         }
90:         result.push(sql.get(start..i).ok_or(Error("INVALID_DDL_SIGNATURE"))?);
91:     }
```

## N12 — `docs/formats/credentialed-driver-v1-candidate.md:1–40`

```text
1: # Native credentialed driver reporting — LF-DX005 integration candidate
2: 
3: This successor wires the earlier [model](credential-use-v1-candidate.md) and
4: [HTTP component](http-version-component-v1-candidate.md) through the existing
5: native scheduler, permission, fresh worker and fenced output-set transaction.
6: It does not qualify external providers, supported defaults, general Python data
7: reporting after secret use, or the full LF-DX005/release exit.
8: 
9: ## Authoring and operator authority
10: 
11: `flow_sdk.http_version(secret_ref(...), endpoint=..., account_scope=...,
12: resource_scope=..., subject_id=...)` declares three required JSON ports: `data`,
13: `check`, `metrics`. The request fields are literal metadata; credential bytes
14: are not arguments. The helper emits the closed Python implementation selector
15: `rustflow_builtin/http_version_v1.__wrapped__`. Its source identity retains the
16: captured authoring request's AST identity; actual driver execution identity is
17: separately pinned by the native driver build and environment artifact digest.
18: Other reserved selectors refuse native normalization/admission.
19: 
20: The operator supplies both `--secret-env REFERENCE CAPABILITY_SCOPE ENV_NAME`
21: and `--driver-resource ACCOUNT RESOURCE SUBJECT ENDPOINT REFERENCE CAPABILITY_SCOPE`.
22: The latter chooses the fixed shipped HTTP build automatically; it cannot select
23: an arbitrary module, script or operation. These are public reference/resource
24: grants, not private values. Source-command intent binds them before construction.
25: Native review derives driver authority from immutable construction/definition
26: records and these operator arguments, not the author's returned reporting policy.
27: Account/resource/subject/endpoint/reference substitutions refuse before lookup.
28: 
29: The installed SDK's thin `run` client accepts equivalent `secret_env` triples
30: and `driver_resources` six-tuples, forwarded as literal argv without a shell.
31: No Python scheduler or custom orchestrator wrapper is involved. The authoring
32: fixture `tests/fixtures/authoring/credentialed_http_version.py` describes the
33: service contract; a service must exist at the selected endpoint. The native tests
34: use independently owned ephemeral loopback services and endpoint substitutions.
35: 
36: ## Permission, bytes and private delivery
37: 
38: The existing `TaskExecutionPermit` rechecks current owner, process, run/attempt/
39: segment/channel, immutable task, literal inputs, environment and resource scope.
40: Runtime compares current resource/credential grants before resolving secrets.
```

## N13 — `tools/input_scopes.py:21–46`

```text
21: 
22: 
23: def digest(value):
24:     return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
25: 
26: 
27: def memberships(name):
28:     parts = PurePosixPath(name).parts
29:     if name.startswith('.opencode/opencode-loop/'):
30:         return ()
31:     if name in ('todo.md', 'AGENTS.md', 'STATUS.md', 'Decisions.md'):
32:         return ('control',)
33:     if parts[0] == 'docs':
34:         return ('verification', 'control')
35:     if parts[0] in ('qualification', 'tools', 'tests', 'benchmarks', 'xtask'):
36:         return ('verification',)
37:     if parts[0] == 'crates' and len(parts) > 2 and parts[2] in ('tests', 'benches', 'examples'):
38:         return ('verification',)
39:     # Profiles/contracts are conservative product inputs: several are embedded,
40:     # others govern permission, ABI and external images at launch.
41:     if parts[0] in ('crates', 'python', 'schemas', 'profiles', 'contracts', 'third_party'):
42:         return ('product', 'verification')
43:     return ('product', 'verification')
44: 
45: 
46: def capture(root, names=None):
```

## N14 — `crates/flow-runtime/tests/provider_binding.rs:1–15`

```text
1: //! Unresolved builder data is hostile data; binding must reject, never panic.
2: use flow_runtime::provider_registry;
3: use serde_json::json;
4: #[test]
5: fn malformed_provider_candidates_reject_without_panics_or_partial_mutation() {
6:     let implementation=json!({"kind":"provider_operation","provider_id":provider_registry::HTTP_ID,"operation":"read_version",
7:         "contract_id":null,"implementation_id":null,"environment_id":"environment","resource_ref":""});
8:     for candidate in [json!(null),json!({"tasks":[1]}),json!({"tasks":[{"implementation":1}]}),
9:         json!({"tasks":[{"implementation":implementation,"bindings":{},"dependency_contract":1,"effect_contract":{}}]}),
10:         json!({"tasks":[{"implementation":implementation,"bindings":{},"dependency_contract":{},"effect_contract":1}]})] {
11:         let mut proposed=candidate.clone();
12:         let result=provider_registry::bind(&mut proposed,&json!("environment"),&json!([]));
13:         assert!(result.is_err());assert_eq!(proposed,candidate);
14:     }
15: }
```

## N15 — `tools/tests/test_provider_architecture.py:1–15`

```text
1: """Executable architecture guard: data contracts never embed physical providers."""
2: from pathlib import Path
3: import unittest
4: ROOT=Path(__file__).resolve().parents[2]
5: class ProviderArchitecture(unittest.TestCase):
6:     def test_pure_and_writer_layers_do_not_embed_or_dispatch_physical_providers(self):
7:         forbidden=('http_version.py','text_summary.py','rustflow.http-version','rustflow.local-text','rustflow_builtin')
8:         for crate in ('flow-model','flow-core','flow-store'):
9:             for path in (ROOT/'crates'/crate/'src').rglob('*.rs'):
10:                 text=path.read_text()
11:                 for literal in forbidden:self.assertNotIn(literal,text,str(path.relative_to(ROOT)))
12:     def test_ordinary_executor_does_not_carry_provider_branches(self):
13:         text=(ROOT/'python/rustflow_worker/task.py').read_text()
14:         self.assertNotIn('DRIVER_CODE',text)
15:         self.assertNotIn('driver_authorization',text)
```

## N16 — `crates/flow-cli/src/commands/source.rs:38–110`

```text
38:                 args.next().ok_or(Error("INVALID_ARGUMENTS"))?,
39:             ));
40:         } else if flag == "--intent" && intent.is_none() {
41:             intent = Some(
42:                 args.next()
43:                     .and_then(|s| s.to_str())
44:                     .ok_or(Error("INVALID_ARGUMENTS"))?
45:                     .to_owned(),
46:             );
47:         } else if flag == "--candidate-profile" && !candidate {
48:             candidate = true;
49:         } else if flag == "--trust-project" && !trust && operation != "inspect" {
50:             trust = true;
51:         } else if flag == "--resources" && operation != "inspect" && resource_file.is_none() {
52:             resource_file = Some(PathBuf::from(
53:                 args.next().ok_or(Error("INVALID_ARGUMENTS"))?,
54:             ));
55:         } else if flag == "--allow-resource" && operation != "inspect" {
56:             allowed_resources.push(
57:                 args.next()
58:                     .and_then(|s| s.to_str())
59:                     .ok_or(Error("INVALID_ARGUMENTS"))?
60:                     .to_owned(),
61:             );
62:         } else if flag == "--secret-env" && operation == "run" {
63:             let mut next = || {
64:                 args.next()
65:                     .and_then(|s| s.to_str())
66:                     .map(str::to_owned)
67:                     .ok_or(Error("INVALID_ARGUMENTS"))
68:             };
69:             secret_grants.push(json!({"reference_id":next()?,"capability_scope":next()?,"environment_name":next()?}));
70:         } else {
71:             return Err(Error("INVALID_ARGUMENTS"));
72:         }
73:     }
74:     if operation != "inspect" && !trust {
75:         return Err(Error("TRUST_REQUIRED"));
76:     }
77:     let intent = intent.ok_or(Error("INTENT_REQUIRED"))?;
78:     if !flow_model::identity::is_event_id("command", &intent) {
79:         return Err(Error("INVALID_INTENT"));
80:     }
81:     let workspace = workspace.ok_or(Error("WORKSPACE_REQUIRED"))?;
82:     let profile = flow_inspect::profile::load(
83:         flow_runtime::source::open_regular(&profile.ok_or(Error("PROFILE_REQUIRED"))?)?,
84:         candidate,
85:     )?;
86:     let driver_resources = if let Some(path) = resource_file {
87:         let mut bytes = Vec::new();
88:         flow_runtime::source::open_regular(&path)?
89:             .take((profile.limits.bytes as u64) + 1)
90:             .read_to_end(&mut bytes)
91:             .map_err(|_| Error("READ_FAILED"))?;
92:         if bytes.len() > profile.limits.bytes {
93:             return Err(Error("RESOURCE_LIMIT"));
94:         }
95:         let definitions = flow_model::json::parse(&bytes, profile.limits)?;
96:         flow_runtime::provider_registry::resolve_resources(
97:             &definitions,
98:             &allowed_resources,
99:             profile.limits,
100:         )?
101:     } else {
102:         if !allowed_resources.is_empty() {
103:             return Err(Error("RESOURCE_NOT_FOUND"));
104:         }
105:         json!([])
106:     };
107:     let snapshot = flow_store::Snapshot::open(&workspace, &profile)?;
108:     let data = if operation == "inspect" {
109:         snapshot
110:             .source_outcome(&intent)?
```

## N17 — `docs/decisions/RF-DATAOPS-001/PROVIDER_OPERATION_CORRECTION.md:1–63`

```text
1: # Provider operation correction — explicit implementation and closed catalogue
2: 
3: Authority: operator corrective directive §§3–4,6–9, 2026-10-19. Affects RF-DA-17/
4: 18, LF-DX005/007/017/019/020/026, LF-T011/013/022/035/036, D01/D03–D06/D12/D15.
5: Status: direction approved by that directive; implementation and qualification
6: must be recorded independently. This is an additive D04.1 implementation-union
7: amendment, not a change to frozen baseline files or old identity preimages.
8: 
9: ## Decision and alternatives
10: 
11: Keep ordinary `python` and `command` implementations. Add an explicit versioned
12: `provider_operation` variant, lowered to the same native execution/output units.
13: It pins provider/operation contract and implementation identities and environment;
14: it is not an importable captured-Python qualname. Native runtime binds friendly
15: selectors to an exact closed shipped catalogue before normalization. Unknown,
16: unqualified or unsupported contracts/capabilities fail visibly.
17: 
18: Option A (HTTP names in every layer) is rejected: 12 production files and an
19: ordinary-task IPC regression demonstrate the maintenance/cost failure. Option C
20: (only existing Python/command) supplies correct execution mechanics but no honest
21: registered-operation descriptor or constrained reporting identity. Choose small
22: Option B over C's existing worker/writer mechanics, without a new runtime/crate,
23: callback loader, marketplace or scheduling authority.
24: 
25: The pure model validates descriptor structure, semantic contract identity,
26: artifact/implementation identity references, exact requests/grants and report
27: constraints. It contains no Python script, physical URI parser, source-file
28: self-hash or provider-name dispatch. Runtime owns artifact bytes, implementation
29: selection, physical configuration validation and transport. The writer rederives
30: authority from immutable native-approved catalogue/resource metadata in the
31: construction scope, never a worker-provided catalogue.
32: 
33: Semantic contract ID hashes explicit version/capability/input/report/effect
34: meaning. Artifact digest hashes actual artifact bytes. Implementation identity
35: binds semantic contract, artifact and executor ABI. Environment records relevant
36: loaded closure; authorization binds actual execution/resource scope. Source-text
37: comments may change artifact provenance, not an unchanged semantic contract.
38: Registration/qualification remains distinct from describing capabilities.
39: 
40: Resource descriptions move to operator-owned versioned logical references;
41: explicit grants are a separate act. Author declarations select the resource and
42: operation rather than repeating endpoints/private authority. The current inline
43: HTTP syntax is unshipped candidate history, not a permanent privileged family.
44: The HTTP implementation and its real negative controls are retained as an adapter.
45: 
46: ## Required activation and extension controls
47: 
48: - Exact typed implementation/schema/native validation and deterministic importer
49:   adaptation; reject the former magic Python module as a provider declaration.
50: - Python and passive YAML candidate lowering resolve through identical native
51:   catalogue/contract semantics; no provider-owned planner or Python policy.
52: - A structurally different local conformance operation follows the same dispatch,
53:   resource, report and writer path with registry/artifact additions only.
54: - Separate compact provider executor from ordinary task executor; original partial
55:   framing/EOF/deadline controls must reach authorized import without larger limits.
56: - Source/artifact swap, stale contract/build, grant substitution, unknown fields,
57:   attempt/channel substitution and wrong screening material refuse at the actual
58:   enforcement boundary. Native controller trust is explicit, not cryptographic.
59: - Provider reports are labelled observations/claims with source/cut/version
60:   provenance and weak-reference/availability strength. PASS cannot manufacture
61:   required native evidence or alter acceptance/publication.
62: - Only observation/bounded invocation capabilities implemented here may dispatch.
63:   Submission/handles/reconcile/cancel/publish require the independent durable
```

## N18 — `docs/decisions/RF-DATAOPS-001/STORAGE_IDENTITY_CORRECTION.md:1–86`

```text
1: # Storage identity correction — decision and pre-activation test plan
2: 
3: Authority: 2026-10-19 operator corrective directive §5. Affects LF-DX004/005,
4: LF-T005/034/040, TDD D03/D07/D14/D15, E03 and actual candidate-store matrix.
5: Status: corrective direction and source-bound pre-activation plan recorded
6: against inspected source `bbf0448a734cb6de35a8c382b0ad15332c2b7039ae9f99c6ce0529e757564983`.
7: Development implements a new `lf/2` header; it does not reinterpret `lf/1`.
8: Activation/qualification evidence remains mandatory; no old reader/data is changed.
9: 
10: ## Verified current mechanism
11: 
12: `sqlite::SCHEMA` includes all SQL bytes. `identity::blob_digest(SCHEMA.as_bytes())`
13: is stored/compared in `format.json`, `schema_info` and initialization semantics.
14: It protects semantic compatibility as well as DDL source provenance. Separately,
15: a fresh SQLite database executes trusted DDL and its complete sorted catalog
16: (object type/name/table/SQL, including NULL autoindex SQL) must equal the actual
17: catalog under selected defensive engine configuration. A claimed digest cannot
18: hide changed CHECK/FK/index/view/trigger definitions.
19: 
20: The current credential boundary adds only a leading comment: SQL source digest
21: changes, DDL does not. This was an explicit candidate semantic refusal boundary,
22: not a physical migration. Existing old stores/receipts/IDs/readers remain intact.
23: 
24: ## Alternatives and selected successor
25: 
26: 1. Keep source hash as universal compatibility: secure conservative candidate
27:    behavior, but comments/provider changes invalidate unrelated stores and hide
28:    which semantics are actually unsupported.
29: 2. Use only PRAGMA structural introspection: rejects many substitutions but omits
30:    CHECK expressions, partial predicates, expression indexes and deferred details.
31: 3. **Separate identities**, retaining defensive fresh-engine catalog comparison:
32:    versioned quote-aware DDL token signature for physical compatibility; explicit
33:    canonical record/event/projection/required-feature manifest for semantics;
34:    raw SQL/build source digests for provenance. Choose this direction.
35: 
36: The DDL signature removes only comments/whitespace outside quoted tokens,
37: preserves token boundaries/operators/literals/order, and uses framed tokens plus
38: domain/version. It is lexical compatibility, not arbitrary SQL equivalence. It
39: must apply to actual catalog rows as well as trusted expected rows. No catalog
40: SQL from a source workspace is executed. Keep exact selected-engine preflight,
41: defensive read settings, object inventory and bounded query/parser work.
42: 
43: Activation must use an explicit successor workspace-format major (bounded header
44: refusal by older readers), with physical signature, semantic manifest and source
45: provenance consistently cross-bound to initialization facts. SQL comments must
46: not affect physical/semantic compatibility; actual constraints must. Unknown
47: required record/feature versions fail before affected parsing or mutation.
48: Provider artifact updates change implementation/environment provenance, not DDL.
49: Do not silently reinterpret old `schema_digest` values or migrate existing stores.
50: 
51: Implementation choice for the successor: keep physical SQLite table layout and
52: its internal schema-major value; the new outer `lf/2` descriptor names a version-1
53: catalogue-token fingerprint, explicit record-contract manifest/digest and raw
54: DDL-source provenance. The same manifest/provenance is committed in the immutable
55: initialization fact and retained init request, and cross-checked with the header.
56: Source provenance is excluded from semantic init intent so a comment-only rebuild
57: can replay the same accepted init. Required semantic contracts are checked before
58: deep store access; unknown optional labels are explicitly informational only.
59: All `lf/1` candidates continue to use matched readers, and current admission
60: refuses their header before mutation. No conversion command is introduced.
61: 
62: ## Source-bound compatibility plan required before activation
63: 
64: - Goldens: LF/CRLF, inter-token comments, quoted comment markers, quote escapes,
65:   framed token collisions, operator boundaries, malformed/oversized SQL.
66: - Actual catalog controls with correctly copied descriptor: changed CHECK,
67:   literals, FK deferral, STRICT, collation, uniqueness, partial/expression index,
68:   added object, duplicate/forged IDs and table-to-view substitution.
69: - Identical physical DDL with incompatible record/context/report/required-feature
70:   versions: explicit semantic refusal without mutation; do not mask this with a
71:   physical-header mismatch.
72: - Compatible optional versions versus unknown required versions, with canonical
73:   manifest identity and duplicate fields rejected.
74: - Current same-intent initialization and lost initialization ACK; no upgrade ACK
75:   test unless an upgrade operation actually exists. No invented migration files.
76: - All five existing matched-reader historical initialization/refusal/reopen cases,
77:   original regular-file bytes preserved and only qualified SQLite sidecars.
78: - New-format init interruption/header/database mismatch and source-free readback;
79:   original accepted results and fact identities unchanged.
80: - Comment/provider-source edits affect source/implementation provenance but not
81:   the DDL signature or unchanged semantic contract IDs.
82: 
83: Diagnostic-only DDL signatures can be implemented alongside current gates before
84: successor activation. They cannot be used to label previously unsupported stores
85: compatible. Matched readers remain the declared legacy access path; retained
86: empty-history tests are not populated historical migration/release qualification.
```

## N19 — `python/flow_sdk/authoring.py:439–465`

```text
439:     if declaration.explicit_outputs:
440:         _require(type(returned) is dict and set(returned)==set(declaration.outputs),_CODEC)
441:         values=returned
442:     else:
443:         values={next(iter(declaration.outputs)):returned}
444:     if secret_inputs:
445:         _require(len(values)==1 and all(value is None for value in values.values())
446:             and all(spec.codec=='json' for spec in declaration.outputs.values()),_CODEC)
447:     slots=[]
448:     budget=[4096,16384]
449:     for name,spec in declaration.outputs.items():
450:         returned=values[name]
451:         entries=_output_metadata(spec.codec,name)
452:         if returned is ABSENT:
453:             _require(spec.optional,_CODEC)
454:             entries['presence']=_value('ABSENT')
455:         elif spec.codec=='file':
456:             _require(type(returned) is ManagedFile and returned is context.output_file(name),_CODEC)
457:         else:
458:             _require(file_outputs is None or declaration.explicit_outputs)
459:             entries['value']=_value(returned,budget=budget)
460:         slots.append({'tag':'map','entries':entries})
461:     return slots
462: 
463: 
464: def _output_metadata(codec,name='result'):
465:     return {key:_value(value) for key,value in (('output_name',name),('presence','PRESENT'),('codec',codec),('codec_version','1'),('schema_id',None))}
```

## N20 — `crates/flow-model/src/workflow.rs:140–210`

```text
140:     let payload = json!({"workspace_id":command["workspace"],"incarnation":command["expected_incarnation"],"definition_id":outcome["definition"]["record_id"],
141:         "source_map_id":outcome["source_map"]["record_id"],"environment_id":outcome["bindings"]["environment_id"],"baseline_acceptance_event":baseline,
142:         "request_id":command["command_id"],"selected_units":selected,"units":units,"observation_ids":[],"approval_ids":[],"profile_id":profile.profile_id,
143:         "expansion_contract_ids":[],"effect_scope_ids":[],"expires_policy_id":expiry["record_id"]});
144:     let plan_record = json!({"schema_version":1,"record_type":"plan","record_id":identity::content_id("plan",&payload,profile.limits)?,"payload":payload});
145:     plan::validate(&plan_record, profile.limits)?;
146:     let run_payload = json!({"workspace_id":command["workspace"],"incarnation":command["expected_incarnation"],"request_id":command["command_id"],"plan_id":plan_record["record_id"],
147:         "parent_run_id":null,"mode":"RUN","definition_id":outcome["definition"]["record_id"],"environment_id":outcome["bindings"]["environment_id"],"expansion_ids":[]});
148:     let run_record =
149:         json!({"schema_version":1,"record_type":"run","record_id":run,"payload":run_payload});
150:     definition::validate_shape(&run_record, "run", profile.limits)?;
151:     Ok(json!({"expiry_policy":expiry,"plan":plan_record,"run":run_record}))
152: }
153: pub fn frontier(
154:     definition: &Value,
155:     completed: &serde_json::Map<String, Value>,
156: ) -> Result<(Vec<String>, Vec<String>), Error> {
157:     let tasks = definition["payload"]["tasks"]
158:         .as_array()
159:         .ok_or(Error("INVALID_RECORD"))?;
160:     let edges = definition["payload"]["edges"]
161:         .as_array()
162:         .ok_or(Error("INVALID_RECORD"))?;
163:     let mut blocked = BTreeSet::new();
164:     loop {
165:         let before = blocked.len();
166:         for task in tasks {
167:             let path = task["path"].as_str().ok_or(Error("INVALID_RECORD"))?;
168:             if completed.contains_key(path) {
169:                 continue;
170:             }
171:             if edges
172:                 .iter()
173:                 .filter(|edge| edge["to_task"] == path)
174:                 .any(|edge| {
175:                     let parent = edge["from_task"].as_str().unwrap_or("");
176:                     blocked.contains(parent)
177:                         || completed.get(parent).is_some_and(|receipt| {
178:                             receipt["execution"] != "SUCCEEDED"
179:                                 || receipt["required_outputs"] != "COMPLETE"
180:                                 || (edge["kind"] == "DATA"
181:                                     && receipt["outputs"]
182:                                         [edge["output_name"].as_str().unwrap_or("")]["presence"]
183:                                         != "PRESENT")
184:                         })
185:                 })
186:             {
187:                 blocked.insert(path.to_owned());
188:             }
189:         }
190:         if blocked.len() == before {
191:             break;
192:         }
193:     }
194:     let mut ready = Vec::new();
195:     for task in tasks {
196:         let path = task["path"].as_str().ok_or(Error("INVALID_RECORD"))?;
197:         if completed.contains_key(path) || blocked.contains(path) {
198:             continue;
199:         }
200:         if edges
201:             .iter()
202:             .filter(|edge| edge["to_task"] == path)
203:             .all(|edge| completed.contains_key(edge["from_task"].as_str().unwrap_or("")))
204:         {
205:             ready.push(path.to_owned());
206:         }
207:     }
208:     ready.sort();
209:     Ok((ready, blocked.into_iter().collect()))
210: }
```
