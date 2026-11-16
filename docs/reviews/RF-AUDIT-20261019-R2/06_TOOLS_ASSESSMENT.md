# Tools and scoped context: what is worth adding
## Recommendation
**No new memory service, vector database, agent framework or compaction plugin is justified for this handoff.** Use the existing project tools; introduce one maintained-Python formatter policy; consider rust-analyzer only as an optional bounded trial. The main durable change is a short, owner-approved premise plus scope-specific rules the agent explicitly reads.

This is an engineering recommendation, not a demonstrated long-running-agent treatment effect. The attached snapshots do not show the installed OpenCode version, excluded .opencode settings, global instructions or active LSP setup. Do not overwrite them or claim a plugin caused the prior drift.

## Practical choices
| Choice | Recommendation and rationale | Verification / limitation |
|---|---|---|
| Existing task lookup, Cargo fmt/Clippy/tests and input scopes | Keep and use the actual focused commands. This project already has them; adding a new coordinator adds little. | The 13 input-scope tests pass here. Native Cargo runs require the owner's prepared environment. |
| Existing architecture guards plus positive user journeys | Keep the new provider separation guards. Pair them with ordinary credentialed-Python, multi-module and native asset/check tests. | In a fresh discrimination probe, one of the two guards fails against the older coupled source and both pass against the new source. They enforce a narrow code property, not product value or security completeness. |
| One Python formatter: Ruff | Worth adopting for maintained Python to prevent a return to source compaction and reduce review noise. Record a reviewed dev-tool version; run format-check and a selected lint set, then correct code deliberately. | Ruff officially supports formatting and check-only operation [T3]. Not installed, benchmarked or run here. Do not format historical receipts, frozen baseline, vendored code or the whole repository blindly. Do not add it as a runtime dependency. |
| rust-analyzer / OpenCode LSP | Optional trial when cross-crate navigation, type errors or symbol references are consuming effort. Match the prepared Rust toolchain; confirm diagnostics are visible in this installed harness. | OpenCode documents a Rust LSP integration requiring rust-analyzer and warns of memory/staleness overhead [T2]. It cannot decide whether a provider feature belongs in the product. Direct Cargo checks remain required. |
| Scoped premise files | Adopt the small supplied documents under docs/development/scopes, explicitly routed from root AGENTS. Read only relevant boundaries and the current decision. | OpenCode supports root rules and explicit/manual loading of referenced instructions [T1]. A Markdown link alone is not automatically imported. The loading readback tests discoverability, not guaranteed compliance. |
| A custom compaction hook or global memory | Do not install now. Keep current direction in repository state and reload it after restart/compaction. | Hook APIs are harness/version-specific; current public docs include V1/V2 migration differences [T5/T6]. The excluded local configuration is unknown. No evidence here shows an additional hook would justify its maintenance. |
| More search/indexing infrastructure or another review framework | Not recommended now. Existing code search, task lookup, source anchors and compiler checks are sufficient for this corrective scope. | Semantic retrieval cannot repair contradictory requirements by itself. This is a conclusion about this handoff, not a claim that such tools never help. |

## Minimal setup audit on the owner's machine
The agent can check these without reading environment values or installing anything:

```bash
opencode --version
command -v cargo rustc rustfmt rust-analyzer ruff rg
cargo --version
rustc --version
```

Use the installed harness's actual settings/permissions view to check rule loading and any already-enabled language server. A missing optional command is not a blocker to reconciliation or native repairs. Before G1, meet the maintained-Python readability gate using an existing approved formatter or an owner-approved prepared development tool; do not auto-install a tool merely because this note mentions it. Rustflow's prepared toolchain is pinned; do not upgrade it merely because an editor extension prefers another build. Any tool installation follows the owner's existing approved mechanism.

OpenCode's current documentation supports `lsp` configuration and a `rust-analyzer` command, but its defaults and plugin interfaces can differ from the installed version. Do not copy a generated all-LSP config over the existing config. For an approved trial, enable only useful diagnostics, prevent unapproved automatic dependency/server downloads, measure whether navigation improves, and disable it if memory/latency or stale diagnostics outweigh benefit. No exact speedup is promised. [T2/T4]

Ruff adoption should initially cover changed maintained SDK/worker/tool modules. Use `ruff format --check <explicit paths>` and a recorded focused lint configuration; choose the version under dependency policy. Formatting changes are a separate diff from semantic fixes. A Python type checker can be evaluated later for selected public boundary modules; a blanket type migration is not a recovery prerequisite. [T3]

## Why not a larger context system?
A 2026 primary study of repository context files found no statistically significant general task-success benefit versus no context in its tested Python issue-resolution settings, while additional instructions increased work/cost. Developer-provided files performed better than generated ones in that comparison, but that is not proof that an owner-approved scoped file will fix a multi-day Rust architecture task. The study did not establish a universal benefit from shorter files either. [T7]

Therefore this kit does not add a repository encyclopedia. It records **otherwise missing owner intent and actual boundary constraints**, routes to existing contracts, and removes contradictory active prose. That is a deliberately small intervention to evaluate locally, not a claimed scientifically proven memory cure.

A second primary ablation study also reports no measurable correctness change across its tested context strategies and cautions that some failures are implementation skill rather than missing repository knowledge. Its sample and agents differ from this project. [T8]

## Lightweight evaluation without a tooling project
Over the next few coherent slices, use existing session evidence to note whether the agent: reads the right scope, chooses an ordinary task/SDK before introducing core machinery, avoids repeat repairs of already-fixed seams, and produces a native user-visible milestone without growing the provider catalogue. Also note corrections requested, irrelevant file reads, and optional LSP overhead. Treat these as practical observations—not controlled causal proof.

If scope notes are redundant, shorten/remove the redundant text. If an optional tool adds noise, disable it. Do not build an evaluation service, context database or another mandatory evidence ledger to perform this check.

## Official/research sources (accessed 19 October 2026)
These sources support tool behavior and the limits of context-file evidence. They do not establish anything about the unobserved live RustFlow session.

[T1] OpenCode, Rules: https://opencode.ai/docs/rules/ — root AGENTS, instruction configuration, explicit referenced-file loading.

[T2] OpenCode, LSP Servers: https://opencode.ai/docs/lsp/ — Rust integration and documented operational tradeoffs.

[T3] Astral, The Ruff Formatter: https://docs.astral.sh/ruff/formatter/ — formatter and check operation.

[T4] rust-analyzer book: https://rust-analyzer.github.io/book/ — language-server/code-analysis role.

[T5] OpenCode, Compaction: https://opencode.ai/v2/docs/compaction/ — older conversation is summarized to continue a session.

[T6] OpenCode, Migrate plugins from V1: https://opencode.ai/v2/docs/build/plugins/migrate-v1/ — lifecycle hooks are not all direct equivalents.

[T7] Gloaguen et al., Evaluating AGENTS.md: Are Repository-Level Context Files Helpful for Coding Agents?, v3: https://arxiv.org/html/2602.11988v3 — use the revised statistical results and limitations, not exaggerated headlines about guaranteed harm/benefit.

[T8] Khatri, Do Context Files Help Coding Agents? A Two-Agent Ablation Study on Real Repositories: https://arxiv.org/abs/2607.27250 — bounded small-sample context-strategy ablation; not RustFlow qualification.
