import { Effect, Layer, Schema } from "effect"
import { Settings } from "./config.ts"
import { Ontology } from "./knowledge.ts"
import {
  ClaimNotInScope,
  DocumentNotFound,
  EntityNotInScope,
  EvidenceDrift,
  GenerationMismatch,
  IndexNotPublished,
  InvalidPattern,
  MissingTenant,
  OffsetOutsideSource,
  RetrievalUnavailable,
  VectorCoverageMismatch,
  VectorsNotEmbedded,
} from "./read/errors.ts"
import { grep as grepIndex } from "./read/grep.ts"
import * as Read from "./read/index.ts"
import { QueryEmbedder, search as searchIndex } from "./read/retrieval.ts"
import {
  ClaimInput,
  ClaimOutput,
  EntitiesInput,
  EntitiesOutput,
  GrepInput,
  GrepOutput,
  SearchInput,
  SearchOutput,
  ShowInput,
  ShowOutput,
  SourcesInput,
  SourcesOutput,
  StatsOutput,
  WalkInput,
  WalkOutput,
} from "./read/schema.ts"
import { defineContract, implement, type NameOf } from "./surfaces/invoker.ts"

const located = [MissingTenant, IndexNotPublished, GenerationMismatch] as const
const failing = <const Extra extends ReadonlyArray<Schema.Top>>(...extra: Extra) => Schema.Union([...located, ...extra])

const reading = { readOnly: true, destructive: false, idempotent: true, openWorld: false } as const

export const grep = implement(
  defineContract("grep", {
    description:
      "Find exact text or a regular expression in original source text and bookmark context. Returns every match with its document, character offset and a snippet; pass the offset to `show` as `at` to read around it.",
    input: GrepInput,
    output: GrepOutput,
    failure: failing(InvalidPattern),
    annotations: reading,
    guide: { job: "find where a phrase was said", example: { pattern: "let you know", fixed: true, top: 5 } },
  }),
  grepIndex
)

export const search = implement(
  defineContract("search", {
    description:
      "Rank documents and claims for a question. `hybrid` fuses BM25, entity graph and Workers AI vectors with reciprocal rank fusion; `text`, `graph` and `claims` stay local; `vector` requires embeddings. Every hit carries its raw per-signal scores and the offset to pass to `show`. `semantic` says whether vectors ran.",
    input: SearchInput,
    output: SearchOutput,
    failure: failing(VectorsNotEmbedded, VectorCoverageMismatch, RetrievalUnavailable),
    annotations: { ...reading, openWorld: true },
    guide: { job: "find sources about a topic", example: { query: "schedule the next meeting during the current one", top: 5 } },
  }),
  searchIndex
)

export const show = implement(
  defineContract("show", {
    description:
      "Read one document. Without `at`, returns the full original source. With `at` (a character offset from grep, search or a claim), returns a bounded passage around it with `start` and `end` offsets.",
    input: ShowInput,
    output: Schema.Struct({ result: ShowOutput }),
    failure: failing(DocumentNotFound, OffsetOutsideSource),
    annotations: reading,
    guide: { job: "read the passage around an offset", example: { id: "demo:greenhouse-irrigation", at: 0 } },
  }),
  input => Read.show(input).pipe(Effect.map(result => ({ result })))
)

export const sources = implement(
  defineContract("sources", {
    description: "List the ingested sources in scope with kind/source counts, words, category, salience and provenance.",
    input: SourcesInput,
    output: SourcesOutput,
    failure: failing(),
    annotations: reading,
  }),
  Read.sources
)

export const entities = implement(
  defineContract("entities", {
    description: "List entities in scope, or resolve one name or alias with `match`. Each entity lists its documents, relations and mention offsets.",
    input: EntitiesInput,
    output: EntitiesOutput,
    failure: failing(),
    annotations: reading,
  }),
  Read.entities
)

export const walk = implement(
  defineContract("walk", {
    description:
      "Walk the evidence graph from an entity. Without `to`, returns its neighborhood within `hops` (default 1). With `to`, returns the shortest route of claims between the two (default 4 hops), or says it is unreachable.",
    input: WalkInput,
    output: Schema.Struct({ result: WalkOutput }),
    failure: failing(EntityNotInScope),
    annotations: reading,
  }),
  input => Read.walk(input).pipe(Effect.map(result => ({ result })))
)

export const claim = implement(
  defineContract("claim", {
    description: "Inspect one claim: its statement, qualifiers, endpoints and every piece of original evidence in context, verified against the source text.",
    input: ClaimInput,
    output: ClaimOutput,
    failure: failing(ClaimNotInScope, EvidenceDrift),
    annotations: reading,
  }),
  Read.claim
)

export const stats = implement(
  defineContract("stats", {
    description: "Describe the active read index: generation, corpus hash, mapping model, document, entity and claim counts, and vector coverage.",
    input: Schema.Struct({}),
    output: StatsOutput,
    failure: failing(),
    annotations: reading,
  }),
  () => Read.stats()
)

const OntologyView = Schema.TaggedUnion({
  Full: Ontology.fields,
  Summary: {
    types: Schema.Array(Schema.String),
    relations: Schema.Array(Schema.Struct({ name: Schema.String, from: Schema.Array(Schema.String), to: Schema.Array(Schema.String) })),
  },
})

export const ontology = implement(
  defineContract("ontology", {
    description: "Return the ontology this generation was mapped with. `summary: true` returns only type names and relation endpoints.",
    input: Schema.Struct({ summary: Schema.Boolean.pipe(Schema.withDecodingDefault(Effect.succeed(false))) }),
    output: Schema.Struct({ result: OntologyView }),
    failure: failing(),
    annotations: reading,
  }),
  Effect.fn("Capabilities.ontology")(function* ({ summary }) {
    const full = yield* Read.ontology()
    return {
      result: summary
        ? OntologyView.cases.Summary.make({ types: full.types.map(t => t.name), relations: full.relations.map(({ name, from, to }) => ({ name, from, to })) })
        : OntologyView.cases.Full.make(full),
    }
  })
)

export const capabilities = [grep, search, show, sources, entities, walk, claim, stats, ontology] as const
export type ExoCapabilityName = NameOf<(typeof capabilities)[number]>

const prepared = (generation: string | undefined) =>
  Effect.tryPromise({
    try: () => import("./cli.ts").then(cli => cli.prepareRead(generation)),
    catch: () => new IndexNotPublished(generation === undefined ? {} : { generation }),
  }).pipe(Effect.flatMap(Read.openReadIndex))

const index = (generation: string | undefined) =>
  Read.locateIndex(generation).pipe(Effect.catchTag("IndexNotPublished", () => prepared(generation)))

export const readLayer = (generation?: string) =>
  Layer.mergeAll(Layer.effect(Read.ExoIndex, index(generation)), QueryEmbedder.layer).pipe(Layer.provide(Settings.layer))
