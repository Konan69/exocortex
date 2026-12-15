# Architecture

Exocortex separates raw source observations from ontology mapping and separates graph writes from local reads. HelixDB stores the authoritative records and versioned generations. Compiled CLI queries read an immutable, `mmap`-backed index materialized from the active generation.

![Exocortex architecture](media/diagram.png)

## 1. Source retention and provenance

Every input document is stored verbatim in `KnowledgeSource` along with its SHA-256 `sourceHash` and an explicit `provenance` tag defined in `src/knowledge.ts`:

- `original`: loaded directly from a source file path.
- `assembled`: built from hashed source parts with explicit locators.
- `recovered`: reconstructed from legacy chunks with a verified `originalChecksum`.
- `legacy`: reconstructed from legacy chunks without an original byte checksum.

Documents without extractions can live in a generation as pending records (`pending: true`). Pending documents appear in `sources`, `show`, and `search --mode text`, and add zero entities or claims until extracted.

## 2. Ontology-free extraction and first verification

`src/extraction.ts` runs extraction without showing the ontology to the writer model.

1. **Transport windowing.** `Models.capacity` queries OpenRouter for the selected writer model's advertised context length and `max_completion_tokens`. `windowsOf` splits long documents into contiguous, non-overlapping slices at `\n\n` boundaries using conservative UTF-8 byte counts. Windows carry local IDs (`<start>:<id>`) and never become graph nodes.
2. **Strict quote pinning.** `validateExtraction` requires `complete: true`, non-empty unique entity and claim IDs, literal substring presence for every alias and identifier value, and verbatim quotes. `evidenceOf` rejects any quote that occurs more than once inside its window so every quote resolves to a single UTF-16 `[start, end]` span.
3. **Independent verification.** Every extracted entity and claim goes to `judgeCandidates` (`typesafe/jev-1.13` via `Decision.classify`), bundled under TypeSafe's 32 KiB per-question and 64 KiB per-request budgets. For long sources, `evidenceContext` slices exact sentence neighborhoods around the cited spans using `Intl.Segmenter`.
4. **Content-addressed resumability.** Each document artifact is written atomically under `.exo/<tenant-sha256>/extractions/` keyed by `[source, EXTRACTION_VERSION, writerModel, jevModel]`. A failed document stops the run manifest from completing while retaining every succeeded artifact for replay.

## 3. Deterministic ontology mapping and second verification

`compileOntology` in `src/knowledge.ts` turns retained extractions into a typed graph projection using exact string match lists on entity kinds and claim predicates.

- **No silent guessing.** An observation must be marked `supported` by Jev and match exactly one ontology rule (including `from` and `to` endpoint types, with `value` reserved for literal objects). Zero matches or multiple matches remain retained and unmapped.
- **Source-local identity by default.** `entityKey` merges two entities automatically only when they share a declared `identityNamespaces` value that was literally quoted in the source. Without one, each entity stays scoped to `[type, documentId, observationRevision, localId]`.
- **Pairwise identity resolution.** `project` in `src/graph.ts` groups same-type entities that share a normalized name, alias, or attributed header anchor (`identityAnchor`) and evaluates cross-document pairs through Jev. Merges run in deterministic candidate-hash order. Any `refuted` pair acts as a cluster veto (`held`), and clusters never merge if they share a document or conflict on an identifier namespace.
- **Two-pass mapped-claim check.** Before storing claims in a new generation, `Graph.build` sends each newly mapped claim through Jev twice: first checking the ontology relation and endpoint definitions against the source evidence, and then running a literal left-to-right edge read to catch reversed roles, dropped negation, or speaker attribution errors. Verified verdicts are cached under `.exo/<tenant-sha256>/mapping-reviews/` and inherited across generations for unchanged documents.

## 4. Immutable generations and atomic publication

`src/graph.ts` never mutates an active generation in place.

- **Fresh attempt scopes.** Each call to `Graph.build` allocates a new UUID scope (`<tenant>:<uuid>`). Source, entity, occurrence, alias, and accepted claim rows write in bounded Helix batches (splitting chunks larger than 1 MiB).
- **Paged review metadata.** Helix v0.0.16 blocks index builds on any node larger than 8 MiB. `reviewPages` stores `mappingVerdicts` and `resolution.verdicts` across chained `KnowledgeReviewPage` nodes (2,048 verdicts per page) attached via `HAS_REVIEWS` edges.
- **Finished marker.** A generation is invisible to `loadGeneration` until its final `KnowledgeGeneration` marker node commits.
- **Compare-and-swap activation.** `Graph.activate` reloads the candidate generation from Helix, recomputes `corpusHashOf` and `project`, confirms every stored claim is `supported`, checks that no prior active document is omitted without an explicit `retired` entry, blocks pending revisions that would discard a verified extraction, and updates `KnowledgeHead` inside one conditional `writeBatch` checking `expectedHead`. Previous generations remain intact for rollback or audit.

## 5. Embedded HelixDB and the sequential scan patch

`src/helix.ts` uses the same `@helix-db/helix-db` read and write batches against either an HTTP server or an embedded disk database (`HELIX_URL=file:///absolute/path/to/db`). Embedded read commands open a read-only handle so they never fence a writer.

For single-host Linux builds, [scripts/build-helix.sh](../scripts/build-helix.sh) builds the embedded native addon with [scripts/helix.patch](../scripts/helix.patch). The patch adds a `sequential-vector-scan` Cargo feature that streams filtered vector lanes sequentially from disk via `visit_vectors` without admitting full scans into the block cache.

## 6. Local mmap read index, capabilities, and surfaces

Reads do not query HelixDB on the hot path. Every read operation is defined once as a typed Effect 4 Rat Stack capability in `src/capabilities.ts` and projected onto four surfaces: the CLI, the Unix-socket daemon (`exo stream`), a read-only stdio MCP server (`exo mcp`), and a typed TypeScript SDK (`src/sdk.ts`).

- **Materialized binary index (`src/read-index.ts`, `src/read/index.ts`).** Activation writes a private (`0o700`) generation directory containing `records` (packed JSON blobs), `sources` (document metadata), `entities` and `claims` (`Uint32Array` offset tables), 256-bucket hash-paged lookup tables (`aliases`, `ids`, `claimIds`, `terms`), and `postings` (`Uint32Array` inverted lists for exact terms, Porter-stemmed `#` terms, and `@` token ordinals). Publication swaps the `active` symlink atomically with `symlinkSync` and `renameSync`. `ExoIndex` wraps the `mmap` handle in a scoped Effect service (`src/read/index.ts`).
- **Transparent retrieval (`src/read/retrieval.ts`, `src/read/grep.ts`).**
  - `grep` scans original sources for fixed strings or regular expressions (extracting required literal tokens and alternation branches from regex patterns to pre-filter candidates via the inverted index, with round-robin distribution across matched documents unless `--max-per-doc` is set), returning exact UTF-16 offsets for `show --at`.
  - `search` ranks sources and claims with standard BM25 (`k1 = 1.2`, `b = 0.75`), L2-normalized cosine similarity over `mmap`'d `Float32Array` vectors (Qwen3-Embedding-0.6B via Cloudflare Workers AI), graph entity degree, and parameter-free Reciprocal Rank Fusion (`k = 60`). Every hit exposes its raw per-signal scores (`bm25`, `cosine`, `rrf`), `words`, and an explicit `semantic` status (`Ok`, `Skipped`, or `Unavailable`) instead of silent fallback or hidden heuristic boosts.
  - `show --at` returns a sentence-bounded passage around a UTF-16 offset by default (capped at 600 chars before and 1,200 chars after), spans seamlessly across bookmark `sections` with `totalLength`, and expands to the requested window when explicit `--before` or `--after` bounds are passed.
- **Shared reader daemon (`src/pool.ts`, `src/stream.ts`).** On Linux, the compiled `dist/exo` binary spawns a detached background reader bound to a private `0o700` Unix socket in `~/.cache/exo/`, keyed by executable mtime and environment variables. Cold starts serialize with async `/usr/bin/flock` plus in-process deduplication, and the daemon exits after five idle minutes. `exo stream` accepts one JSON capability request `{ name, input, generation? }` per line and emits one tagged outcome `{ _tag: "Ok", value }` or `{ _tag: "Err", tag, error, message? }` per line.
- **Capability surfaces (`src/capabilities.ts`, `src/surfaces/*`, `src/sdk.ts`).** Nine read-only capabilities (`grep`, `search`, `show`, `sources`, `entities`, `walk`, `claim`, `stats`, `ontology`) share one contract schema and typed error union (`src/read/errors.ts`). `exo catalog --types` emits their TypeScript declarations, `exo mcp` serves all nine plus `catalog` as read-only stdio MCP tools for external harnesses, and `openExo()` in `src/sdk.ts` exposes the same typed proxy in TypeScript.

## Module map

| File | Responsibility |
| --- | --- |
| `exo.ts` | Entrypoint loading `.env` for compiled binaries and routing commands to the CLI, Unix-socket reader, `stream`, or `mcp`. |
| `src/config.ts` | Centralized Effect `Settings` service reading `EXO_TENANT`, `OPENROUTER_API_KEY`, `HELIX_URL`, `EXO_CF_ACCOUNT_ID`, and concurrency knobs. |
| `src/knowledge.ts` | Effect `Schema` definitions, quote pinning, validation, deterministic `RuleMatch` ontology compilation, and comparability checks. |
| `src/extraction.ts` | Source loading, transport windowing, Jev verification batching, artifact manifests, and ontology drafting. |
| `src/graph.ts` | Entity resolution, double mapped-claim verification, Helix generation builds, typed CAS activation refusals, and rule revision replay. |
| `src/read-index.ts` | Immutable `mmap` index builder and low-level binary reader with atomic symlink publication. |
| `src/read/errors.ts` | Tagged read error union (`Schema.TaggedError`) with structured fields and actionable messages. |
| `src/read/schema.ts` | Effect `Schema` contracts for read inputs, outputs, `Scope` filters, `SearchMode`, `SemanticStatus`, and `ShowOutput`. |
| `src/read/index.ts` | Scoped `ExoIndex` Effect service, scope filtering (`kind`, `excludeKind`, `source`, `excludeSource`, `entity`, `minSalience`), bounded `show --at` excerpts, and vector reading. |
| `src/read/grep.ts` | Fixed-string and regex search over original source text with exact UTF-16 offsets and bounded match context. |
| `src/read/retrieval.ts` | Standard BM25, cosine vector scan, parameter-free RRF (`k = 60`), entity lookup, BFS graph walk, and claim inspection. |
| `src/capabilities.ts` | Rat Stack capability contracts and Effect implementations for all 9 read operations. |
| `src/surfaces/invoker.ts` | Shared JSON capability invoker, typed `ToolsProxy`, `catalogTypes`, `catalogSearch`, and `CapabilityCallError`. |
| `src/surfaces/cli.ts` | CLI parser, flag validation, and human/JSON formatters for all read, `catalog`, and `mcp` commands. |
| `src/surfaces/mcp.ts` | Read-only stdio MCP server exposing the 9 capabilities plus `catalog` with `readOnlyHint: true`. |
| `src/sdk.ts` | Programmatic TypeScript SDK (`openExo()`) backed by the pooled Unix-socket reader. |
| `src/semantic.ts` | Write-path `Float32Array` embedding builder and incremental vector coverage reuse across generations. |
| `src/pool.ts` | Private Unix-socket reader daemon with typed JSON RPC and `flock` cold-start coordination. |
| `src/stream.ts` | Line-delimited JSON capability stream over stdio. |
| `src/helix.ts` | Effect `Helix` service with split tagged errors (`HelixUnavailable`, `HelixHttp`, `HelixDecode`, `IndexBlocked`, `HelixStartFailed`), success-only caching, embedded disk handles, and HTTP transport. |
| `src/ai.ts` | Effect `Models` service wrapping OpenRouter generation, Jev decisions, success-cached context limits, and Workers AI embeddings (`src/ai/retrieval.ts`). |
| `src/bookmarks.ts` | Field Theory bookmark import, thread context assembly, Jev category/salience labels, and tombstones. |
| `src/cli.ts` | Effect CLI definitions for write, ontology, activation, embedding, and bookmark commands. |
