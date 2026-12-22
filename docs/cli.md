# CLI and configuration reference

Build the compiled binary with `bun run build` and link `dist/exo` onto `PATH`. Rebuild after code changes. The compiled binary loads `.env` from the repository root regardless of your current working directory.

## Environment variables

Copy `.env.example` to `.env`. Personal keys, tenant names, backups, and `.exo/` artifacts are gitignored.

| Variable | Required | Default | Description |
| --- | --- | --- | --- |
| `EXO_TENANT` | Yes | None | Tenant namespace isolating Helix records, generations, and `.exo/` caches. |
| `OPENROUTER_API_KEY` | For extraction, drafting, mapping | None | OpenRouter API key used for writer generations and Jev verification. Read commands work without it. |
| `HELIX_URL` | No | `http://localhost:6972` | Helix HTTP URL or `file:///absolute/path/to/db` for embedded disk mode. Setting this prevents auto-starting local `helix start dev`. |
| `HELIXDB_EMBEDDED_NODE_PACKAGE` | For embedded Linux builds | None | Path printed by `scripts/build-helix.sh` pointing to the locally compiled embedded addon. |
| `EXO_MODEL` | No | `z-ai/glm-5.3-flash` | OpenRouter writer model for extraction and ontology drafting. |
| `EXO_JEV_MODEL` | No | `typesafe/jev-1.13` | OpenRouter Jev decision model for extraction, mapping, and identity verification. |
| `EXO_JEV_CONCURRENCY` | No | `64` | Maximum concurrent Jev decision requests. |
| `EXO_LLM_CONCURRENCY` | No | `32` | Maximum concurrent writer generation and verification document workers. |
| `EXO_CF_ACCOUNT_ID` | For `embed` and `--mode vector` | None | Cloudflare account ID paired with a personal Wrangler login for Qwen3-Embedding-0.6B. |
| `EXO_MCP_LOG` | No | `~/.cache/exo/mcp-log.sqlite` | Absolute SQLite path for tool-call and error logging across read surfaces, or `off` to disable. |
| `EXO_EVAL_GOLD` | No | `fixtures/eval/gold.jsonl` | Default gold JSONL file for `scripts/rank-eval.ts` when `--gold` is omitted. |
| `EXO_BOOKMARKS_JSONL` | For `exo bookmarks` (unless passed as `[jsonl]`) | None | Default bookmarks JSONL file for `exo bookmarks` and `scripts/enrich-bookmarks.mjs`. |
| `EXO_BOOKMARKS_LABELS` | No | None | Optional Jev category/salience labels JSONL file for `exo bookmarks` (`--labels` overrides). |
| `EXO_BOOKMARKS_SKIP` | No | None | Optional tombstone IDs JSON file for `exo bookmarks` and `scripts/enrich-bookmarks.mjs` (`--skip` overrides). |
| `EXO_BOOKMARKS_DB` | No | None | Optional companion SQLite database with bookmark links, quotes, and article text (`--ftdb` overrides). |
| `EXO_X_COOKIES` | For `scripts/enrich-bookmarks.mjs` (or `EXO_X_AUTH_TOKEN` + `EXO_X_CT0`) | None | Path to a `key=value` file with `auth_token` and `ct0` for thread enrichment (`--cookies` overrides). |

## Write and lifecycle commands

| Command | Description |
| --- | --- |
| `exo extract <directory>` | Extract ontology-free entities and claims from every `.json` file in `<directory>`, verify each item with Jev, and print the run directory path. |
| `exo ontology draft <run-dir> --output <file>` | Draft an ontology JSON file from the observed kinds and predicates in a completed extraction run. |
| `exo ontology revise --ontology <file> [--generation <id>]` | Replay revised ontology rules on a frozen generation's extraction records without model calls or writes. Reports structural comparability and candidate diffs. |
| `exo map <run-dir> --ontology <file>` | Map a completed extraction run (and any pending sources or retirements in its manifest) into a new isolated Helix generation. Does not activate. |
| `exo rebalance <directory> --ontology <file>` | Extract (reusing cached artifacts) and build an isolated generation from a complete corpus directory. Does not activate. |
| `exo ingest <directory> [--ontology <file>] [--replace]` | Extract new sources, merge them with the active generation, build a new generation, and activate it atomically. `--replace` is required when an existing document ID has changed text. |
| `exo activate <generation-id>` | Verify a finished generation against its stored records and prior active corpus, materialize its read index, and swap `KnowledgeHead` atomically. |
| `exo embed [--generation <id>]` | Index document titles and supported claim statements (plus optional phrases from `.exo/<tenant-sha256>/retrieval-context.json`) using Cloudflare Workers AI. |
| `exo bookmarks [jsonl] [--labels <file>] [--skip <file>] [--ftdb <file>] [--replace] [--graph] [--limit <n>] [--dry-run]` | Import X bookmarks as pending sources, apply optional Jev category/salience labels, retire tombstones, and extract pending bookmarks with text with `--graph`. |

## Read commands

All read commands accept `--generation <id>` to pin a specific revision and `--json` for compact machine-readable output.

| Command | Description |
| --- | --- |
| `exo grep <pattern> [--fixed] [--case-sensitive] [--no-context] [--context-chars <n>] [--max-per-doc <n>] [--top <n>]` | Find exact text or a regular expression in original sources, returning exact UTF-16 offsets for `show --at`. Pre-filters both literals and regexes using the inverted index and distributes `--top` round-robin across matched documents unless `--max-per-doc` is set. |
| `exo search <words> [--mode hybrid\|text\|graph\|claims\|vector] [--top <n>] [--relation <name>] [--type <type>]` | Rank sources and claims with BM25, entity graph, and Workers AI vectors, showing raw per-signal scores (`bm25`, `cosine`, `rrf`), `words`, and explicit `semantic` status. Default mode is `hybrid`; default `--top` is `10`. |
| `exo show <document-id> [--at <offset>] [--before <n>] [--after <n>]` | Print the complete original source document, or the passage around a UTF-16 character offset (spanning seamlessly across bookmark `sections` and reporting `totalLength`). Omitting `--before`/`--after` snaps to sentence boundaries (capped at 600/1,200 chars); passing either expands to the requested window. |
| `exo claim <claim-id>` | Inspect one supported claim: subject and object endpoints, qualifiers, exact quotes, and surrounding source context. |
| `exo entities [--match <name-or-id>] [--type <type>]` | List supported mapped entities or resolve an exact name, alias, or SHA-256 ID (preserving punctuation and non-Latin characters). |
| `exo walk <entity> [--to <target>] [--hops <n>] [--relation <name>] [--type <type>]` | Traverse supported relationships from an entity or find a shortest directed path to `<target>`. Default `--hops` is `1` (or `4` with `--to`). |
| `exo sources [--top <n>]` | List ingested sources in scope (including pending sources) with `byKind` and `bySource` counts and indexed `words`. |
| `exo stats` | Print document, entity, claim, unmapped, identity resolution, and vector coverage counts for the generation. |
| `exo ontology [--summary]` | Print the generation's ontology rules, or only type names and relation endpoint signatures with `--summary`. |
| `exo catalog [--types \| --query <q> [--limit <n>] [--offset <n>]]` | Print the TypeScript declarations of Exo's capabilities (`--types`), or rank capabilities by intent (`--query`). |
| `exo mcp [--generation <id>]` | Serve all 9 read-only capabilities plus `catalog` over stdio MCP (`readOnlyHint: true`, object `outputSchema`). |
| `exo stream` | Read one JSON capability request per line from stdin (`{"name":"search","input":{"query":"tomatoes","mode":"text","top":5}}`) and write one tagged outcome (`{"_tag":"Ok","value":...}` or `{"_tag":"Err","tag":"...","error":...}`) per line to stdout. |

### Search modes

- `hybrid` (default): fuses local BM25 (`k1 = 1.2`, `b = 0.75`), exact entity matches, and (when `EXO_CF_ACCOUNT_ID` and embedded vectors are available) Workers AI cosine similarity via parameter-free Reciprocal Rank Fusion (`k = 60`). Reports `semantic` as `Ok`, `Skipped`, or `Unavailable` rather than falling back silently.
- `text`: local-only BM25 over titles, full sources, and bookmark context (including pending documents). Makes no network calls.
- `graph`: exact entity name, alias, or ID lookup returning connected claims and document mentions.
- `claims`: local BM25 search restricted to supported claim statements. Supports `--relation` and `--type`.
- `vector`: semantic cosine search over `exo embed` vectors via Cloudflare Workers AI. Requires `EXO_CF_ACCOUNT_ID` and a prior `exo embed` run. Supports `--relation` and `--type`.

### Shared scope filters

Supported on `grep`, `search`, `sources`, `entities`, `walk`, and `claim` (repeatable flags accept multiple values):

- `--kind <kind>` / `--exclude-kind <kind>` (repeatable)
- `--source <source>` / `--exclude-source <source>` (repeatable)
- `--doc <document-id>` (repeatable)
- `--category <category>` (repeatable, normalized against stored Jev categories)
- `--min-salience <number>` (numeric floor on source salience)
- `--entity <name-or-id>` (restricts scope to documents containing supported occurrences of that entity)

### TypeScript SDK

Programs in Bun or Node can call the pooled reader directly with full types via `openExo()` from `src/sdk.ts`:

```ts
import { openExo } from "./src/sdk.ts"

const exo = await openExo()
const hits = await exo.search({ query: "drip irrigation", mode: "text", top: 5 })
const quote = await exo.show({ id: hits.hits[0]!.documentId, at: hits.hits[0]!.start ?? 0, before: 800, after: 1200 })
```

## Input schemas

### Source JSON file

Each `.json` file in an input directory must have a unique `id` (defaults to the filename stem) and `content`:

```json
{
	"id": "demo:greenhouse-irrigation",
	"title": "Greenhouse irrigation",
	"content": "Cedar Garden uses drip irrigation for its greenhouse tomatoes.",
	"kind": "note",
	"source": "synthetic",
	"url": "https://example.invalid/greenhouse-irrigation",
	"category": "gardening",
	"salience": 0.8
}
```

### Ontology JSON file

Match lists contain exact extracted kinds or predicates. Endpoint lists name declared types or the reserved literal type `value`.

```json
{
	"name": "garden-v1",
	"description": "Demo ontology for Cedar Garden notes.",
	"types": [
		{
			"name": "Organization",
			"description": "Named garden or seed organization.",
			"match": ["garden", "seed library"],
			"identityNamespaces": []
		}
	],
	"relations": [
		{
			"name": "USES",
			"description": "Organization uses a tool, technique, or system.",
			"match": ["uses"],
			"from": ["Organization"],
			"to": ["System", "value"]
		}
	]
}
```

## Embedded Linux x64 build

To run against an embedded HelixDB store on disk instead of an HTTP server (use one writer at a time):

```sh
scripts/build-helix.sh
```

Set `HELIXDB_EMBEDDED_NODE_PACKAGE` to the printed path and set `HELIX_URL=file:///absolute/path/to/db` in `.env`.

## Bookmarks and pending sources

- Run `exo bookmarks --dry-run` before publishing to inspect counts (`added`, `replaced`, `updatedMetadata`, `retired`).
- If a bookmark refresh would overwrite a document that already has a verified extraction, `exo bookmarks` stops with `PendingReplacement`, including during `--dry-run`. Extract and verify the new revision first.
- Run `exo bookmarks --graph [--limit <n>]` to extract pending bookmarks with post, quote or article text. If `OPENROUTER_API_KEY` is unset, the command reports the pending count and exits `0`.
- The separate SQLite reader under `reader/server.py` remains unchanged.
