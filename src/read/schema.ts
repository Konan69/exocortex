import { Effect, Schema, SchemaTransformation } from "effect"
import { BookmarkSection, Evidence, Ontology, Retirement, Source } from "../knowledge.ts"

const Count = Schema.Natural
const Rank = Schema.Int.check(Schema.isGreaterThanOrEqualTo(1))
const defaulted = <S extends Schema.Top>(schema: S, value: S["Encoded"]) => schema.pipe(Schema.withDecodingDefault(Effect.succeed(value)))

export const Scope = Schema.Struct({
  kind: Schema.optional(Schema.Array(Schema.String)),
  excludeKind: Schema.optional(Schema.Array(Schema.String)),
  source: Schema.optional(Schema.Array(Schema.String)),
  excludeSource: Schema.optional(Schema.Array(Schema.String)),
  doc: Schema.optional(Schema.Array(Schema.String)),
  category: Schema.optional(Schema.Array(Schema.String)),
  entity: Schema.optional(Schema.String),
  minSalience: Schema.optional(Schema.Finite),
  generation: Schema.optional(Schema.String),
})
export type Scope = typeof Scope.Type

export const PostingField = Schema.Literals(["body", "title", "claim", "context"])
export type PostingField = typeof PostingField.Type
export const PostingFieldCode = Schema.Literals([0, 1, 2, 3])
export type PostingFieldCode = typeof PostingFieldCode.Type
export const FieldCode = { body: 0, title: 1, claim: 2, context: 3 } as const satisfies { readonly [F in PostingField]: PostingFieldCode }
export const PostingFieldFromCode = PostingFieldCode.pipe(
  Schema.decodeTo(
    PostingField,
    SchemaTransformation.transform({ decode: code => PostingField.literals[code], encode: field => FieldCode[field] })
  )
)

export const SearchMode = Schema.Literals(["hybrid", "text", "vector", "graph", "claims"])
export type SearchMode = typeof SearchMode.Type

export const SemanticStatus = Schema.TaggedUnion({
  Ok: { model: Schema.String },
  Skipped: { reason: Schema.String },
  Unavailable: { reason: Schema.String },
})
export type SemanticStatus = typeof SemanticStatus.Type

export const FactSchema = Schema.Struct({
  id: Schema.String,
  documentId: Schema.String,
  subject: Schema.String,
  relation: Schema.String,
  object: Schema.NullOr(Schema.String),
  value: Schema.NullOr(Schema.String),
  statement: Schema.String,
  evidence: Schema.NonEmptyArray(Evidence),
  qualifiers: Schema.Array(Schema.String),
})
export type FactSchema = typeof FactSchema.Type

const DocumentRef = {
  documentId: Schema.String,
  title: Schema.String,
  kind: Schema.String,
  source: Schema.String,
  url: Schema.String,
  sourceHash: Schema.String,
  pending: Schema.Boolean,
  words: Count,
}

export const Bm25Signal = Schema.Struct({ score: Schema.Finite, rank: Rank, start: Schema.optional(Count) })
export const VectorSignal = Schema.Struct({
  cosine: Schema.Finite,
  rank: Rank,
  match: Schema.Literals(["claim", "title"]),
  claimId: Schema.optional(Schema.String),
  start: Schema.optional(Count),
})
export const EntitySignal = Schema.Struct({ degree: Count, rank: Rank, start: Schema.optional(Count) })

export const SearchHit = Schema.Struct({
  ...DocumentRef,
  start: Schema.optional(Count),
  rrf: Schema.optional(Schema.Finite),
  signals: Schema.Struct({
    bm25: Schema.optional(Bm25Signal),
    vector: Schema.optional(VectorSignal),
    entity: Schema.optional(EntitySignal),
  }),
  claim: Schema.optional(FactSchema),
})
export type SearchHit = typeof SearchHit.Type

export const ClaimHit = Schema.Struct({
  ...FactSchema.fields,
  rrf: Schema.optional(Schema.Finite),
  signals: Schema.Struct({
    bm25: Schema.optional(Schema.Struct({ score: Schema.Finite, rank: Rank })),
    vector: Schema.optional(Schema.Struct({ cosine: Schema.Finite, rank: Rank })),
    entity: Schema.optional(Schema.Struct({ entityId: Schema.String })),
  }),
})
export type ClaimHit = typeof ClaimHit.Type

export const EntitySummary = Schema.Struct({
  entityId: Schema.String,
  type: Schema.String,
  name: Schema.String,
  aliases: Schema.Array(Schema.String),
  documents: Schema.Array(Schema.String),
  incoming: Schema.Array(Schema.String),
  outgoing: Schema.Array(Schema.String),
})
export type EntitySummary = typeof EntitySummary.Type

export const SearchInput = Schema.Struct({
  query: Schema.String,
  mode: defaulted(SearchMode, "hybrid"),
  top: defaulted(Rank, 10),
  relation: Schema.optional(Schema.String),
  type: Schema.optional(Schema.String),
  scope: Schema.optional(Scope),
})
export type SearchInput = typeof SearchInput.Type

export const SearchOutput = Schema.Struct({
  generation: Schema.String,
  mode: SearchMode,
  semantic: SemanticStatus,
  entities: Schema.Array(EntitySummary),
  hits: Schema.Array(SearchHit),
  claims: Schema.Array(ClaimHit),
})
export type SearchOutput = typeof SearchOutput.Type

export const GrepInput = Schema.Struct({
  pattern: Schema.String,
  fixed: defaulted(Schema.Boolean, false),
  caseSensitive: defaulted(Schema.Boolean, false),
  includeContext: defaulted(Schema.Boolean, true),
  contextChars: defaulted(Count, 200),
  maxPerDoc: Schema.optional(Rank),
  top: defaulted(Rank, 50),
  scope: Schema.optional(Scope),
})
export type GrepInput = typeof GrepInput.Type

export const SectionRef = Schema.Struct({ label: Schema.String, url: Schema.String })

export const GrepMatch = Schema.Struct({
  documentId: Schema.String,
  title: Schema.String,
  kind: Schema.String,
  source: Schema.String,
  start: Count,
  end: Count,
  match: Schema.String,
  snippet: Schema.String,
  section: Schema.optional(SectionRef),
})
export type GrepMatch = typeof GrepMatch.Type

export const GrepOutput = Schema.Struct({
  generation: Schema.String,
  totalMatches: Count,
  matchedDocs: Count,
  matches: Schema.Array(GrepMatch),
})
export type GrepOutput = typeof GrepOutput.Type

export const Passage = Schema.Struct({
  start: Count,
  end: Count,
  totalLength: Count,
  heading: Schema.optional(Schema.String),
  url: Schema.optional(Schema.String),
  content: Schema.String,
})
export type Passage = typeof Passage.Type

export const ShowInput = Schema.Struct({
  id: Schema.String,
  at: Schema.optional(Count),
  before: Schema.optional(Count),
  after: Schema.optional(Count),
})
export type ShowInput = typeof ShowInput.Type

const ShownSource = {
  documentId: Schema.String,
  title: Schema.String,
  sourceHash: Schema.String,
  contextHash: Schema.optional(Schema.String),
}

export const ShowOutput = Schema.TaggedUnion({
  Source: { ...ShownSource, url: Schema.String, content: Schema.String, sections: Schema.Array(BookmarkSection) },
  Passage: { ...ShownSource, url: Schema.String, start: Count, end: Count, totalLength: Count, heading: Schema.optional(Schema.String), content: Schema.String },
})
export type ShowOutput = typeof ShowOutput.Type

export const SourcesInput = Schema.Struct({ top: Schema.optional(Rank), scope: Schema.optional(Scope) })
export type SourcesInput = typeof SourcesInput.Type

export const SourceSummary = Schema.Struct({
  ...DocumentRef,
  category: Schema.optional(Schema.String),
  salience: Schema.optional(Schema.Finite),
  provenance: Source.fields.provenance,
  contextHash: Schema.optional(Schema.String),
})
export type SourceSummary = typeof SourceSummary.Type

export const SourcesOutput = Schema.Struct({
  generation: Schema.String,
  total: Count,
  byKind: Schema.Record(Schema.String, Count),
  bySource: Schema.Record(Schema.String, Count),
  sources: Schema.Array(SourceSummary),
})
export type SourcesOutput = typeof SourcesOutput.Type

export const EntitiesInput = Schema.Struct({
  match: Schema.optional(Schema.String),
  type: Schema.optional(Schema.String),
  scope: Schema.optional(Scope),
})
export type EntitiesInput = typeof EntitiesInput.Type

export const EntityListing = Schema.Struct({
  ...EntitySummary.fields,
  mentions: Schema.Array(Schema.Struct({ originalId: Schema.String, documentId: Schema.String, start: Count })),
})
export type EntityListing = typeof EntityListing.Type

export const EntitiesOutput = Schema.Struct({ generation: Schema.String, entities: Schema.Array(EntityListing) })
export type EntitiesOutput = typeof EntitiesOutput.Type

export const WalkInput = Schema.Struct({
  from: Schema.String,
  to: Schema.optional(Schema.String),
  hops: Schema.optional(Rank),
  relation: Schema.optional(Schema.String),
  type: Schema.optional(Schema.String),
  scope: Schema.optional(Scope),
})
export type WalkInput = typeof WalkInput.Type

export const WalkNode = Schema.Struct({ entityId: Schema.String, name: Schema.String, type: Schema.String })
export type WalkNode = typeof WalkNode.Type

export const WalkOutput = Schema.TaggedUnion({
  Ambiguous: { generation: Schema.String, name: Schema.String, candidates: Schema.Array(EntitySummary) },
  Route: {
    generation: Schema.String,
    roots: Schema.Array(EntitySummary),
    targets: Schema.Array(EntitySummary),
    path: Schema.Array(WalkNode),
    claims: Schema.Array(FactSchema),
  },
  Unreachable: { generation: Schema.String, roots: Schema.Array(EntitySummary), targets: Schema.Array(EntitySummary), hops: Rank },
  Neighborhood: { generation: Schema.String, root: EntitySummary, nodes: Schema.Array(WalkNode), claims: Schema.Array(FactSchema) },
})
export type WalkOutput = typeof WalkOutput.Type

export const ClaimInput = Schema.Struct({ id: Schema.String, scope: Schema.optional(Scope) })
export type ClaimInput = typeof ClaimInput.Type

export const CitedEvidence = Schema.Struct({ ...Evidence.fields, context: Passage })

export const ClaimOutput = Schema.Struct({
  generation: Schema.String,
  ...FactSchema.fields,
  evidence: Schema.Array(CitedEvidence),
  sourceHash: Schema.String,
  contextHash: Schema.optional(Schema.String),
  title: Schema.String,
  url: Schema.String,
  endpoints: Schema.Array(WalkNode),
})
export type ClaimOutput = typeof ClaimOutput.Type

export const IndexStats = Schema.Struct({
  id: Schema.String,
  fingerprint: Schema.String,
  corpusHash: Schema.String,
  mappingModel: Schema.String,
  mappingVersion: Schema.String,
  embeddingModel: Schema.NullOr(Schema.String),
  documents: Count,
  entities: Count,
  claims: Count,
  unmappedEntities: Count,
  unmappedClaims: Count,
  documentsMapped: Count,
  documentsPending: Count,
  retired: Schema.Array(Retirement),
  resolution: Schema.optional(Schema.Struct({ proposed: Count, accepted: Count, held: Count, reviewed: Count, unreviewed: Count })),
  ontology: Schema.String,
  mappingHeld: Count,
})
export type IndexStats = typeof IndexStats.Type

export const VectorCoverage = Schema.Struct({ model: Schema.String, documents: Count, claims: Count })

export const StatsOutput = Schema.Struct({ ...IndexStats.fields, vectors: Schema.optional(VectorCoverage) })
export type StatsOutput = typeof StatsOutput.Type

export const OntologyOutput = Ontology
export type OntologyOutput = typeof OntologyOutput.Type
