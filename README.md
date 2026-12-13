# Exocortex

Exo extracts observations from original documents, then maps those retained observations through a versioned ontology into Helix. Entities have source-supported identities. Relationships carry exact source evidence, direction and qualifiers. Co-occurrence is not a relationship.

## Run

Build with `bun run build` and put `dist/exo` on PATH via a symlink. Rebuild after code changes. The binary reads this checkout's `.env` from any working directory.

Requires Bun, the installed dependencies, Helix, and EXO_TENANT. Extraction and verification require OPENROUTER_API_KEY. Set HELIX_URL to use an existing server. For embedded Linux x64 builds, run `scripts/build-helix.sh` with Rust 1.99.1, set `HELIXDB_EMBEDDED_NODE_PACKAGE` to the printed path and `HELIX_URL=file:///absolute/path/to/db` to an existing database. Use one writer at a time. Configuration lives in .env; source text and extraction artifacts are private and gitignored.

```sh
exo extract /path/to/source-json
exo ontology draft /path/printed/by/extract --output ontology.json
exo map /path/printed/by/extract --ontology ontology.json
exo stats --generation <id>
exo activate <id>
exo ingest /path/to/new-source-json
exo embed
exo search 'garden planner' --entity Atlas
exo walk 'Garden Planner'
```

Source files contain id, title, and content. They can also carry kind, source, url, category, salience, and metadata. Source ids must be unique within an input directory. Replacing changed text requires ingest --replace. Extraction does not receive the ontology. Its free-form kinds and predicates remain available even when the current ontology cannot map them.

Ontology types have name, description, match and identityNamespaces. Relation definitions have name, description, match, from and to. Match lists contain exact extracted kinds or predicates. The reserved endpoint type value denotes a literal value. Unmatched or ambiguous observations remain retained and unmapped. Identity namespaces apply only to explicitly evidenced identifiers; without one, entities remain source-local rather than merging on a name. Alias lookup preserves punctuation and non-Latin characters.

Start with `exo search <words>`. It returns matching entities, accepted claims and original sources separately. Use `--json` to keep IDs, offsets and the generation. Use `--generation <id>` on subsequent calls to stay on that revision.

On Linux, compiled commands share a read-only process over a private Unix socket. The first read starts it, and it exits after five idle minutes. Each request resolves its own generation and filters. For scripts, `exo stream` takes one JSON array of arguments per line and returns one JSON result or error per line.

- `search --mode text` looks for wording across titles and complete sources, including pending documents.
- `search --mode graph` looks up an exact name, alias or ID. A mention can exist without a supported relationship. Inspect same-name candidates with `entities --match <name>` and select the ID with the right type and source.
- `search --mode claims` searches accepted statements. Use `claim <id>` for endpoints, qualifiers, exact quotations and surrounding context. Check whether the original supports the statement.
- `walk <entity-id> --to <target>` follows supported relationships. Use `--relation <predicate>` or `--doc <id>` to narrow the path. Read each edge in its stated direction. `ontology --summary` lists the available types and predicates.
- `show <document> --at <offset>` opens the original around a UTF-16 offset. Omit the offset to read the complete document.

For paraphrases use `search --mode vector`. Run `exo embed` with `EXO_CF_ACCOUNT_ID` and a personal Wrangler login to index titles and supported statements with Qwen3-Embedding-0.6B. Cloudflare Workers AI receives the semantic query and new or changed embedding inputs. Optional phrases in `.exo/<tenant SHA-256>/retrieval-context.json` aid claim matching. A title match is a lead to open the source.

## Revise and rebuild

```sh
exo ontology revise --ontology revised.json
exo rebalance /path/to/complete-corpus --ontology revised.json
exo activate <replacement-id>
```

Revision comparison replays rules on the same stored extraction records without model calls or writes. It reports changed claims, entities and comparability. Removed types or relationships, changed identity rules or changed endpoint contracts make the comparison structurally incompatible. Replay counts are still shown, explicitly separate from semantic accuracy. Mapping a new generation verifies candidate mapped claims before storing supported relationships. Neither model verdicts nor structural checks establish a measured accuracy rate.

Rebalance uses the supplied corpus and writes an isolated generation. Activation verifies the corpus and the stored graph. A candidate can omit an active document if its run manifest lists the document in `retired` with a `documentId` and a `reason`. Previous generations keep their records. A failed extraction run is incomplete, retains successful artifacts and can resume. A failed projection has no finished-generation marker. Each attempt has a fresh scope; retries cannot clear a scope another caller finished. Activation compares the current head with the starting head in its write transaction, rejecting stale publication.

## Pending sources and bookmarks

The hand emitter accepts `emit <out-dir> --include-pending`. It emits checked extractions and the prepared text of outstanding documents into one run. Map that run with `exo map`. The review tool reads the checked extractions from the same run. Pending sources appear in `docs`, `show`, and text search. They add zero entities and claims. `stats` reports mapped and pending document counts.

After you activate a corpus generation, run `exo bookmarks` to import the Field Theory export. The command stores new bookmarks as pending sources, imports Jev category and salience values, and retires tombstoned bookmarks. Run `bookmarks --dry-run` to see the counts before publication. Use `--replace` to refresh pending text. If an import would discard an existing extraction, the batch stops, including in a dry run. Extract and verify the revision before replacing it.

Run `exo bookmarks --graph` to extract pending bookmarks with an article. If the model key is absent, the command prints the pending count and exits successfully. Use `--category` and `--min-salience` with `search` or `docs` to filter labeled sources.

## Evidence and limits

Original text is retained verbatim with a SHA-256 digest. Quotes carry UTF-16 offsets into that exact stored text. Recovered legacy text must identify its provenance; joining old chunks does not prove the original bytes. Full bookmark articles must come from their original source, not the legacy truncated snippets.

Processing windows are sized from the selected provider model's advertised context and output limits, conservatively counting UTF-8 bytes of encoded text. They cover the entire source and are not graph nodes. Interrupted, truncated or invalid model output fails the document. Exact quote and full input coverage checks do not prove exhaustive model recall; context across a transport boundary can still affect extraction.

Helix owns the graph and original observations. Activation builds a read-only index for the verified generation and publishes it after the active head changes. The embedded CLI opens that index without a server. If a generation lacks an index, its first read builds one from Helix. Local searches use BM25 on titles, full documents and statements. Hybrid and claim searches group English word forms. Text search keeps the original words. Entity names and aliases match exactly after case and Unicode normalization. Only explicit semantic queries contact Workers AI during search.

## Commands and implementation

extract replaces link/name. ontology draft/revise replaces generated categories and the old model maintenance flow. ingest, docs, show, entities, search and walk read the new generation. Generation builds review identities and apply the ontology. Activation verifies a finished generation before publication. The separate SQLite reader is unchanged. See proofs/README.md for the bounded safety claims and source mapping.

knowledge.ts owns observation schemas and deterministic mapping. extraction.ts owns source loading, extraction artifacts and model verification. graph.ts owns generation changes. read-index.ts publishes immutable lookup data. query.ts and explore.ts read it. The Models and Helix modules own external service access.

```sh
bunx tsc --noEmit
bun run lint
python3 scripts/prove.py /path/to/everystate-source
bun run build
bun scripts/rank-eval.ts rebuilt --baseline baseline
```

A full rebuild is not verified until the source inventory reconciles, live extraction and mapped-claim verification run, the stored graph passes checks, and an independent review passes at the proved and reviewed commit.
