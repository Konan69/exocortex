# Evidence, safety proofs, and evaluation

Exocortex enforces three separate verification layers: deterministic structural validation on every document and mapping, finite-state formal verification of its publication protocols, and empirical evaluation against human-labeled claims and retrieval gold sets.

## Verbatim evidence contract

`validateExtraction` and `validateRecord` in `src/knowledge.ts` enforce these invariants before any observation enters storage or the read index:

1. **Exact original bytes.** Every stored source carries a SHA-256 `sourceHash`. `openIndex().record(i)` re-verifies `sourceHash` (and `contextHash` for bookmark threads) on read.
2. **Complete contiguous coverage.** `record.coverage` must partition `0..source.content.length` with zero gaps and zero overlaps.
3. **Unambiguous UTF-16 spans.** Every entity, alias, identifier, and claim quote must appear verbatim in the source. `evidenceOf` rejects quotes that match more than once in their extraction window so every citation pins one exact `[start, end]` UTF-16 range.
4. **Total verdict accounting.** Every extracted entity and claim must appear in `entityVerdicts` and `verdicts` exactly once. Every mapped claim in a generation must appear in `mappingVerdicts` and carry `verdict === "supported"` before activation succeeds.

### Known limits

- Exact quote checks and full window coverage prove provenance, not exhaustive recall. Context split across a transport window boundary can still affect extraction.
- Model verdicts (Jev) gate candidate observations and mapped edges, and structural comparability checks detect broken ontology rules. Neither establishes a corpus-wide semantic accuracy rate.

## Formal safety models (TLA+ / Everystate)

Exocortex models its concurrency and gating protocols in four TLA+ specifications under `proofs/`, checked exhaustively by [scripts/prove.py](../scripts/prove.py) using Everystate (`c1544c8dc536fb3460badab96db354f1165700ed`, built locally via Cargo with no state pruning, `VIEW`, `SYMMETRY`, or `CONSTRAINT` directives).

Latest recorded run in `.audit/proofs/manifest.json` (`44,857` distinct states exhausted across the four safe models):

| Model | Safety property proved | Safe distinct states | Adversarial checks (must fail with named counterexample) |
| --- | --- | ---: | --- |
| `Publication` | The active corpus retains existing documents and every committed addition across concurrent publishers and retries. | 153 | `PublicationBroken` (`KeepsPublished`), `PublicationCoverageBroken` (`KeepsPublished`), `PublicationReachable` (`NeverPublishes`) |
| `Generation` | Every published generation is complete; a stopped or delayed builder cannot corrupt or overwrite the active head. | 39,494 | `GenerationBroken` (`ActiveComplete`), `GenerationReachable` (`NeverPublishes`) |
| `Mapping` | Unmapped observations stay retained; unsupported or ambiguous observations never become published claims. | 5,184 | `MappingBroken` (`SupportedClaimsOnly`), `MappingReachable` (`NeverPublishes`) |
| `Revision` | Mismatched corpora are rejected, and structurally incompatible ontology changes are never reported as comparable. | 26 | `RevisionBroken` (`StaleNeverCompared`) |

### Bugs caught by the models

1. **Lost-update race in `Publication`.** The first draft allowed two concurrent ingests to read the same head and publish sequentially, causing the second write to drop the first writer's documents. `Graph.activate` now checks `expectedHead` inside one conditional `writeBatch`.
2. **Shared-scope clobber in `Generation`.** The first draft allowed a delayed retry to clear a shared generation scope between activation reads and publication. `Graph.build` now allocates a fresh UUID scope per attempt.

### Proof bounds and assumptions

Every `*Broken.cfg` removes one required guard and must produce a concrete counterexample trace. Every `*Reachable.cfg` asserts `NeverPublishes` and must fail so that a deadlocked model cannot pass vacuously.

As documented in [proofs/README.md](../proofs/README.md), these are bounded finite-state safety proofs. They assume atomic, isolated, durable Helix `writeBatch` execution, collision-free UUIDs and SHA-256 hashes, and no arbitrary external database mutations. They do not prove liveness, universal TypeScript correctness across arbitrary inputs, or AI semantic accuracy.

Run the full proof suite:

```sh
python3 scripts/prove.py /path/to/everystate-source
```

## Empirical evaluation

### Measured benchmarks (4,278-document corpus)

Measured on a live 4,278-document generation (67,422 verified entities, 48,651 accepted claims, 8,005 mapped claims held back by Jev's second gate, 114,387 unmapped claims retained, 4,278 document vectors + 48,651 claim vectors via `@cf/qwen/qwen3-embedding-0.6b`) using the compiled `dist/exo` binary on Linux:

| Benchmark | Result | Setup |
| --- | --- | --- |
| `exo stream` (`show --at`) | `1.19 ms` median, `0.86 ms` min, `3.55 ms` p95 | 40 warmed `show --at` calls over persistent `exo stream` |
| `exo stream` (`search --mode text`) | `3.68 ms` median, `2.22 ms` min, `8.48 ms` p95 | 40 warmed local BM25 queries over persistent `exo stream` |
| `exo stream` (`grep --fixed`) | `18.37 ms` median, `14.84 ms` min | 20 warmed fixed-string source scans over persistent `exo stream` |
| Fresh `dist/exo` CLI via Unix-socket reader | `35.9 ms` `show --at`, `44.0 ms` `search --mode text`, `53.5 ms` `grep --fixed` (medians) | Fresh compiled-binary spawns including Bun startup and process exit |
| Ranking eval (`scripts/rank-eval.ts`) | `0.709` nDCG@10, `0.931` MRR, `0.522` recall@10 | 40 graded queries on a private corpus gold set via `dist/exo search --json` (BM25 + Qwen3-0.6B cosine + RRF `k=60`, zero tuned heuristics) |

### Labeled claim evaluation

`scripts/eval.ts` checks stored claims in a generation against a human-labeled JSONL file of positive and negative claim cases (`documentId`, `subject`, `relation`, `object`, `expected`, `quote`). It verifies that positive claims exist with valid verbatim spans matching the gold quote and that negative claims are absent.

```sh
bun scripts/eval.ts /path/to/human-labeled-claims.jsonl [generation-id]
```

### Retrieval ranking evaluation

`scripts/rank-eval.ts` runs the compiled `dist/exo` binary against a graded gold JSONL file (defaulting to `EXO_EVAL_GOLD` or the synthetic `fixtures/eval/gold.jsonl`, or `--gold <file>`), recording `nDCG@10`, `recall@10` of grade-2 documents, `MRR`, and median end-to-end CLI latency. Exact verbatim passage lookup is handled by `exo grep` rather than a synthetic passage ranking benchmark.

```sh
bun run build
bun scripts/rank-eval.ts <label> --baseline <previous-label>
```

### Static checks

```sh
bun run typecheck
bun run lint
```

`bun run lint` runs `scripts/check-lint.mjs` first (verifying the Rat Stack and anti-slop lint rules catch planted failures) and then runs `effect-tsgo oxlint --type-aware --deny-warnings` across `exo.ts`, `src`, and `scripts` (143 active rules across 32 files).
