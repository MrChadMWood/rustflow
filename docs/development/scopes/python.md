# Python boundary
Use with the [development workflow](../WORKFLOW.md) and [native acceptance decision](../../adr/native-acceptance.md).

Python is a readable public authoring and worker interface, not a second scheduler. Users must be able to organize normal prepared multi-module projects and call established third-party SDKs after permission. YAML must converge on the same native semantics; parse-only success is not runnable parity.

Keep passive manifest adaptation separate from ordinary declaration validation.
`flow_sdk.definition_from_manifest` delegates to the private `_manifest` adapter,
which checks the prepared module inventory before importing producers and lowers
them to ordinary DAG declarations. Closure creation and sealed installation stay
in `prepare` and `_prepared`; native validation still decides what can run.

Never shorten whitespace/docstrings or public signatures to fit transport. Preserve the verified SDK bundle; use an explicit formatter/lint policy for maintained Python only. Restore discoverable task/output/resource APIs and installed/bundled parity.

Declaration is transactional: failed calls leave all graph/naming state unchanged. Useful credentialed results require the approved explicit trusted-Python policy, not global redaction bypass, a privileged HTTP exemption or arbitrary-code secrecy promises. Keep raw secrets out of logs/provenance; retain safe, bounded diagnostics. Positive ordinary-SDK journeys are as important as rejection tests.
