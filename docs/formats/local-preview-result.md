# Local preview scalar results

An ordinary successful task can return `None`, either Boolean, or a signed
64-bit integer. `None` and `False` are values, not missing results or task
failures. No output publication or check is required for ordinary success.

The native `result-bundle-v1` success record has `status: "SUCCEEDED"`, the
workspace identity, and empty `outputs` and `checks` lists on this route. Its
`returned` member is one of:

| Value | Native JSON `returned` member |
| --- | --- |
| `None` | `{"kind":"null"}` |
| `False` | `{"kind":"bool","value":false}` |
| `True` | `{"kind":"bool","value":true}` |
| Signed integer | `{"kind":"integer","value":-9223372036854775808}` |

Integer values range from `-9223372036854775808` to `9223372036854775807`,
inclusive. They use exact decimal JSON integers, not floating-point JSON numbers,
exponent notation, Boolean values or strings. Readers must preserve the full
signed range (a binary64-only JSON number reader cannot do so). A bare JSON
`null` in `returned` instead denotes no return proposal and is not an inline
ordinary result. This format does not change the range for generic structural
JSON or the meanings of asset, artifact and check evidence.

Native acceptance binds the exact canonical bundle bytes to the receipt digest
and commits the receipt, bundle and outcome event together. Dependent reads use
the accepted predecessor commit and digest, not a name-only lookup or a rerun of
the predecessor. Exact replay acknowledges the same acceptance; it cannot
replace a value or emit a new outcome event. This format is not a public
PostgreSQL execution or deployment claim.
