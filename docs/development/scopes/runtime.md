# Runtime boundary
Use with the [development workflow](../WORKFLOW.md) and [native acceptance decision](../../adr/native-acceptance.md).

Runtime owns processes, scoped permission, private credential delivery, prepared environments, bounded resources and physical execution. Native scheduling/acceptance meanings come from the common core/store, not a provider worker.

Ordinary prepared Python/SDK code is the default integration route. Keep the existing optional provider_operation dispatcher coherent but do not expand the shipped provider list without a justified product/support decision. Bind actually selected artifacts and avoid unnecessary unrelated-provider environment invalidation. Resource description is not authorization.

Maintain permission-before-execution, source/environment binding, correct selected executor, clean shutdown and honest remote uncertainty. Do not solve third-party imports with ambient startup hooks or network installs during execution. Match LSP/check tools to the prepared toolchain; editor processes are not a justification for a resident product service. Exercise actual partial-frame/EOF/deadline and cleanup gates, not an earlier rejection that masks them.

Supply the provisioned fixed Linux interpreter as an absolute path in
`RUSTFLOW_TEST_FIXED_PYTHON`. The probes check `contracts/python-fixed-runtime.json`
before launching; no `PATH` lookup or worker-reported paths are used. Run the
embedded worker boundary probes explicitly:
`cargo test --locked -p flow-runtime --test worker_framing --test sdk_bundle -- --ignored --nocapture`.
They use real sockets and the current native sealed SDK. The bundle probe observes
simultaneous representations before installation; it does not measure or bound RSS.
