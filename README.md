# Exocortex

Ask your personal notes, transcripts, and bookmarks a question and get a verified answer in milliseconds, complete with directed relationships and the exact verbatim quote from the original document.

Exocortex (`exo`) is a local-first knowledge engine for humans and coding agents. Instead of handing you unverified summaries or hallucinated graph edges, every answer traces directly back to exact UTF-16 character offsets in your stored originals. Underneath, extraction runs without an ontology, an independent verifier checks every claim twice, immutable HelixDB generations swap atomically under TLA+ safety models, and reads run locally from an `mmap` index without touching a graph server.

![Exocortex pipeline in motion](docs/media/hero.gif)

[Watch the voiced 1080p walkthrough (MP4)](docs/media/hero.mp4)

## Measured performance and proof footprint

Measured on a live 4,278-document corpus (67,422 verified entities and 48,651 accepted claims) using the compiled `dist/exo` binary on Linux:

| Metric | Measured result | How it was measured |
| --- | --- | --- |
| Streamed read latency (`exo stream`) | **`1.19 ms`** `show --at` · **`3.68 ms`** `search --mode text` · **`18.37 ms`** `grep --fixed` (medians) | Warm pooled `exo stream` over 40 `show`, 40 BM25 `search`, and 20 fixed-string `grep` calls |
| Fresh CLI latency (`dist/exo`) | **`35.9 ms`** `show --at` · **`44.0 ms`** `search --mode text` · **`53.5 ms`** `grep --fixed` (medians) | Fresh process launches through the pooled Unix-socket reader, including Bun binary startup and exit |
| Hybrid retrieval (40 graded queries) | **`0.709` nDCG@10** · **`0.931` MRR** · **`0.522` recall@10** | End-to-end `scripts/rank-eval.ts` on a private 40-query gold set (`--gold` / `EXO_EVAL_GOLD`; synthetic demo queries live in `fixtures/eval/gold.jsonl`) |
| Formal safety models (TLA+ / Everystate) | **4 models · `44,857` distinct states** | Zero state pruning; all 12 configs pass (4 safe models + 8 adversarial `*Broken` and `*Reachable` counterexamples) |
| Static checks | **0 errors · 0 warnings** | `tsc --noEmit` + `effect-tsgo oxlint --type-aware --deny-warnings` across 32 files and 143 active rules (40 Rat Stack and anti-slop rules verified with planted failures) |
| Core codebase | **~4,840 LOC TypeScript** + **211 LOC TLA+** | Bun + Effect 4 (`effect@4.1.2`) + Rat Stack capabilities + HelixDB 3.2.0 |

## Why Exocortex

Most LLM knowledge graphs ask one prompt to classify entities, invent relationships, and mutate a shared database in place. That mixes extraction errors with schema choices, merges unrelated entities that share a name, and turns paragraph co-occurrence into unsupported edges.

Exocortex separates observation from interpretation and gates every write.

| Failure mode in typical LLM graphs | How Exocortex prevents it |
| --- | --- |
| Schema forces lossy or fabricated extractions | `exo extract` never sees the ontology. Free-form kinds and predicates stay stored even when current rules do not map them (on the 4,278-doc corpus, 114,387 unmapped claims stay retained without loss). |
| Hallucinated or misattributed citations | Every entity, alias, identifier, and claim requires exact verbatim quotes that appear uniquely in the window (`src/knowledge.ts`). |
| Co-occurrence promoted into relationships | An independent judge (`typesafe/jev-1.14.0`) checks every observation at extraction time and checks every mapped edge again, including a literal left-to-right role and negation pass (holding back 8,005 unsupported mapped claims on the 4,278-doc build). |
| Silent entity collisions across documents | Entities stay source-local unless they carry an explicit `identityNamespaces` identifier or pass pairwise identity verification. |
| Partial writes or lost updates corrupting the graph | Every build writes to a fresh UUID scope and publishes through one conditional compare-and-swap on `KnowledgeHead`. |
| Slow graph-server round trips on every lookup | Activation materializes an immutable `mmap` read index and serves compiled CLI, `exo stream`, `exo mcp`, and SDK queries through a private Unix-socket daemon (`1.19 ms`–`3.68 ms` streamed). |

## How it works

![Exocortex architecture](docs/media/diagram.png)

1. **Retain verbatim sources.** Every document is stored with its full original text, a SHA-256 checksum, and explicit provenance.
2. **Extract without an ontology.** `exo extract` slices long text cleanly at paragraph boundaries sized to the model's context limit, extracts free-form entities and claims with unique verbatim quotes, and verifies each item against the source with Jev.
3. **Compile through a versioned ontology.** `exo map` applies deterministic matching rules (`src/knowledge.ts`). Ambiguous or unmatched observations stay retained and unmapped instead of guessing. Candidate mapped claims pass two more Jev verification checks before entering the graph.
4. **Publish an immutable generation.** `exo activate` verifies corpus checksums, projection counts, and prior document coverage, then updates `KnowledgeHead` inside one atomic Helix `writeBatch`.
5. **Query locally at memory speed.** Activation writes an immutable binary read index (256-bucket hash-paged records, `Uint32Array` BM25 postings, stemmed and positional tables) and swaps an `active` symlink atomically. Reads are defined once as typed Effect 4 Rat Stack capabilities (`src/capabilities.ts`) covering exact/regex `grep`, transparent BM25 + cosine + RRF `search`, bounded `show --at`, and graph `walk`, and projected onto the CLI, `exo stream`, read-only stdio `exo mcp`, and the TypeScript SDK (`src/sdk.ts`). On Linux, compiled `exo` commands share a background reader over a `0o700` Unix socket.

For single-host Linux embedded builds, [scripts/build-helix.sh](scripts/build-helix.sh) compiles embedded HelixDB with [scripts/helix.patch](scripts/helix.patch), adding a `sequential-vector-scan` Cargo feature that streams filtered vector lanes from disk without polluting the block cache.

Read the full breakdown in [Architecture](docs/architecture.md).

## Quickstart

Requires Bun, HelixDB, an `EXO_TENANT` name, and `OPENROUTER_API_KEY` for extraction and verification. Copy `.env.example` to `.env` before running commands.

```sh
bun install
bun run build
ln -sf "$PWD/dist/exo" ~/.local/bin/exo
```

The repository includes six synthetic notes under `fixtures/notes/` (Cedar Garden and Maple Seed Library) so you can run the full lifecycle with no personal data:

```sh
# 1. Extract ontology-free observations and verify quotes against the source
exo extract fixtures/notes

# 2. Draft an ontology from the observed kinds and predicates
exo ontology draft /path/printed/by/extract --output ontology.json

# 3. Map observations into an isolated generation and verify mapped edges
exo map /path/printed/by/extract --ontology ontology.json

# 4. Inspect counts and activate the verified generation
exo stats --generation <generation-id>
exo activate <generation-id>

# 5. Search, grep exact text, trace directed claims, and jump straight to exact source offsets
exo search "drip irrigation"
exo grep "drip irrigation" --fixed
exo walk "Cedar Garden" --to "tomatoes"
exo claim <claim-id>
exo show demo:greenhouse-irrigation --at 0 --before 600 --after 1200
```

Add new sources later with `exo ingest /path/to/new-source-json` (or `exo ingest --replace` for edited text). Compare an updated ontology against frozen extractions without model calls using `exo ontology revise --ontology revised.json`, then build and activate a full replacement with `exo rebalance` and `exo activate`.

For hybrid/vector semantic retrieval, configure `EXO_CF_ACCOUNT_ID` with a Wrangler login and run `exo embed`. Use `--mode text` for local-only BM25 with no network calls, `--exclude-kind` / `--exclude-source` to filter out noisy source types, `exo catalog --types` to inspect capability TypeScript declarations, `exo mcp` for read-only stdio MCP, or `openExo()` from `src/sdk.ts` in TypeScript.

## Verification commands

```sh
bun run typecheck
bun run lint
python3 scripts/prove.py /path/to/everystate-source
bun run build
bun scripts/rank-eval.ts <label> --baseline <previous-label>
```

## Documentation

- [Architecture](docs/architecture.md) explains the extraction, double verification, ontology compilation, generation storage, `mmap` read index, and Rat Stack capability surfaces.
- [CLI and configuration reference](docs/cli.md) documents every command, `grep`, search modes, scope filters, SDK usage, schemas, bookmark flow, and environment variables.
- [Evidence, safety proofs, and evaluation](docs/evidence-and-safety.md) details the verbatim citation rules, TLA+ bounded safety models, latency benchmarks, and retrieval evals.
- [Bounded safety proofs](proofs/README.md) lists each TLA+ specification, domain bound, and assumption.
