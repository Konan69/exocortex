import { Context, Effect, Layer, Option, Schema } from "effect"
import { existsSync, readFileSync } from "node:fs"
import { join } from "node:path"
import { RETRIEVAL } from "../ai/retrieval.ts"
import { Settings } from "../config.ts"
import { defined, Ontology, type BookmarkSection, type GenerationRecord, type Source } from "../knowledge.ts"
import { categoryKey, indexRoot, openIndex, published, type Document, type Fact, type Index, type Mention, type Node } from "../read-index.ts"
import { matchesEvidence, sectionText, supplement } from "../source-text.ts"
import {
  ClaimNotInScope,
  DocumentNotFound,
  EntityNotInScope,
  EvidenceDrift,
  GenerationMismatch,
  IndexNotPublished,
  MissingTenant,
  OffsetOutsideSource,
  VectorsNotEmbedded,
} from "./errors.ts"
import {
  ClaimOutput,
  type ClaimInput,
  type EntitiesInput,
  type EntitiesOutput,
  type EntitySummary,
  IndexStats,
  type Passage,
  type PostingField,
  type Scope,
  ShowOutput,
  type ShowInput,
  type SourcesInput,
  type SourcesOutput,
  type StatsOutput,
  type WalkInput,
  type WalkNode,
  WalkOutput,
} from "./schema.ts"

export type IndexedDocument = Omit<Document, "contextLength"> & {
  readonly contextLength: number
  readonly words: number
}

export type LoadedSource = Source & {
  readonly sections: ReadonlyArray<typeof BookmarkSection.Type>
  readonly fullText: string
}

export const mentionsOf = (node: Node): ReadonlyArray<Mention> => (node.mentions === undefined ? [] : node.mentions)

export const increment = <K>(counts: Map<K, number>, key: K, delta = 1) => {
  const prev = counts.get(key)
  counts.set(key, prev === undefined ? delta : prev + delta)
}

export type FieldStats = { readonly [F in PostingField]: { readonly documents: number; readonly meanLength: number } }

export type VectorStore = {
  readonly model: string
  readonly documents: number
  readonly claims: number
  readonly width: number
  readonly values: Float32Array
}

export interface ExoIndexService {
  readonly dir: string
  readonly generation: string
  readonly raw: Index
  readonly docs: ReadonlyArray<IndexedDocument>
  readonly idToDoc: ReadonlyMap<string, number>
  readonly stats: IndexStats
  readonly fields: FieldStats
  readonly bodyStarts: Float64Array
  readonly stemSpan: (stem: string) => Option.Option<readonly [number, number]>
  readonly vectors: Effect.Effect<VectorStore, VectorsNotEmbedded>
  readonly vocabulary: Effect.Effect<ReadonlyArray<string>>
  readonly sources: Map<number, LoadedSource>
}

const fieldStats = (lengths: ArrayLike<number>) => {
  let documents = 0
  let total = 0
  for (let i = 0; i < lengths.length; i++) {
    const length = lengths[i]!
    if (length === 0) continue
    documents++
    total += length
  }
  return { documents, meanLength: documents ? total / documents : 1 }
}

const VectorInputs = Schema.Struct({ model: Schema.String, keys: Schema.Array(Schema.String), documents: Schema.Int, claims: Schema.Int })

const loadVectors = Effect.fnUntraced(function* (dir: string) {
  const directory = published(dir, "vectors")
  if (directory === undefined) return yield* new VectorsNotEmbedded()
  const info = yield* Schema.decodeUnknownEffect(VectorInputs)(JSON.parse(readFileSync(join(directory, "inputs"), "utf8"))).pipe(Effect.orDie)
  const file = join(directory, "values")
  const width = RETRIEVAL.dimensions
  if (info.model !== RETRIEVAL.model) return yield* Effect.die(new Error(`Vectors were embedded with ${info.model}; queries embed with ${RETRIEVAL.model}. Fix: run exo embed`))
  if (info.keys.length !== info.documents + info.claims || Bun.file(file).size !== info.keys.length * width * 4)
    return yield* Effect.die(new Error(`Incomplete vector index at ${directory}`))
  const values = info.keys.length ? new Float32Array(Bun.mmap(file, { shared: false }).buffer) : new Float32Array()
  return { model: info.model, documents: info.documents, claims: info.claims, width, values }
})

const loadVocabulary = (raw: Index) => {
  const terms: string[] = []
  for (const page of raw.read<Array<[number, number]>>("terms"))
    for (const key of Object.keys(raw.get<object>(page))) if (key[0] !== "#" && key[0] !== "@") terms.push(key)
  return terms.sort()
}

const normalizeDocument = (doc: Document): IndexedDocument => {
  const contextLength = doc.contextLength === undefined ? 0 : doc.contextLength
  return { ...doc, contextLength, words: doc.length + contextLength }
}

const normalizeSource = (source: Source): LoadedSource => {
  const sections = source.bookmarkContext === undefined ? [] : source.bookmarkContext
  const fullText = sections.length ? source.content + supplement(source) : source.content
  return { ...source, sections, fullText }
}

export const openReadIndex = Effect.fn("openReadIndex")(function* (dir: string) {
  if (!existsSync(join(dir, "sources"))) return yield* new IndexNotPublished({})
  const raw = yield* Effect.sync(() => openIndex(dir))
  const docs = raw.docs.map(normalizeDocument)
  const stats = yield* Schema.decodeUnknownEffect(IndexStats)(raw.read("stats")).pipe(Effect.orDie)
  const claimLengths = Uint32Array.from({ length: raw.factCount }, (_, i) => raw.factLength(i))
  const fields: FieldStats = {
    body: fieldStats(docs.map(doc => doc.length)),
    title: fieldStats(docs.map(doc => doc.titleLength)),
    claim: fieldStats(claimLengths),
    context: fieldStats(docs.map(doc => doc.contextLength)),
  }
  let ordinal = 0
  const bodyStarts = Float64Array.from(docs, doc => {
    ordinal += doc.titleLength
    const start = ordinal
    ordinal += doc.length
    return start
  })
  const stemSpan = (stem: string) => {
    const merged = raw.term("#" + stem)
    if (merged !== undefined) return Option.some(merged)
    return Option.fromUndefinedOr(raw.term(stem))
  }
  const vectors = yield* Effect.cached(loadVectors(dir))
  const vocabulary = yield* Effect.cached(Effect.sync(() => loadVocabulary(raw)))
  return {
    dir,
    generation: stats.id,
    raw,
    docs,
    idToDoc: new Map(docs.map((doc, i) => [doc.id, i])),
    stats,
    fields,
    bodyStarts,
    stemSpan,
    vectors,
    vocabulary,
    sources: new Map<number, LoadedSource>(),
  } satisfies ExoIndexService
})

export const locateIndex = Effect.fn("locateIndex")(function* (generation?: string) {
  const settings = yield* Settings
  const tenant = yield* Option.match(settings.tenant, { onNone: () => Effect.fail(new MissingTenant()), onSome: Effect.succeed })
  const dir = published(indexRoot(settings.helixUrl, tenant), generation)
  if (dir === undefined) return yield* new IndexNotPublished({ generation })
  const index = yield* openReadIndex(dir)
  if (generation !== undefined && generation !== index.generation)
    return yield* new GenerationMismatch({ requested: generation, active: index.generation })
  return index
})

export class ExoIndex extends Context.Service<ExoIndex, ExoIndexService>()("exo/ExoIndex") {
  static readonly layer = Layer.effect(ExoIndex, locateIndex())
  static readonly fromDirectory = (dir: string) => Layer.effect(ExoIndex, openReadIndex(dir))
}

export const readSourceContent = (index: ExoIndexService, doc: number): LoadedSource => {
  const cached = index.sources.get(doc)
  if (cached !== undefined) return cached
  const source = normalizeSource(index.raw.get<GenerationRecord>(index.docs[doc]!.record).source)
  index.sources.set(doc, source)
  return source
}

export const verifiedRecord = (index: ExoIndexService, doc: number) => Effect.sync(() => index.raw.record(doc))

export type Excerpt = { readonly start: number; readonly end: number; readonly heading?: string; readonly content: string }

const BOUNDARY = /\r?\n\s*|(?<=[.!?。！？])[ \t]+(?=[\p{L}\p{N}“"'])/gu
const HEADING = /^#{1,6}[ \t]+.+$/gm
const isHighSurrogate = (code: number) => code >= 0xd800 && code <= 0xdbff
const isLowSurrogate = (code: number) => code >= 0xdc00 && code <= 0xdfff

const DEFAULT_BEFORE = 600
const DEFAULT_AFTER = 1200

const snapStart = (content: string, target: number, ceiling: number) => {
  if (target <= 0) return 0
  let start = target
  const space = content.slice(start, ceiling).match(/\s+/u)
  if (space) start += space.index! + space[0].length
  else if (isLowSurrogate(content.charCodeAt(start))) start--
  return start
}

const snapEnd = (content: string, target: number, floor: number) => {
  if (target >= content.length) return content.length
  let end = target
  let snapped = false
  for (let i = end - 1; i > floor; i--) {
    if (/\s/u.test(content[i]!)) {
      end = i
      snapped = true
      break
    }
  }
  if (!snapped && isHighSurrogate(content.charCodeAt(end - 1))) end++
  return end
}

export const boundedContext = (content: string, at: number, through = at, before?: number, after?: number): Option.Option<Excerpt> => {
  if (content.length === 0 && at === 0) return Option.some({ start: 0, end: 0, content: "" })
  if (!Number.isInteger(at) || at < 0 || at >= content.length) return Option.none()
  const spanEnd = Math.max(at, Math.min(through, content.length))
  let start = 0
  let previous = 0
  let end = content.length
  let enclosing = false
  if (before === undefined || after === undefined) {
    for (const boundary of content.matchAll(BOUNDARY)) {
      const position = boundary.index + boundary[0].length
      if (position <= at) {
        start = previous
        previous = position
      } else if (position >= spanEnd) {
        if (enclosing) {
          end = position
          break
        }
        enclosing = true
      }
    }
  }
  if (before !== undefined) start = snapStart(content, at - before, at)
  else if (at - start > DEFAULT_BEFORE) start = snapStart(content, at - DEFAULT_BEFORE, at)
  if (after !== undefined) end = snapEnd(content, spanEnd + after, spanEnd)
  else if (end - spanEnd > DEFAULT_AFTER) end = snapEnd(content, spanEnd + DEFAULT_AFTER, spanEnd)
  const heading = content.slice(0, at).match(HEADING)?.at(-1)
  return Option.some(defined({ start, end, heading, content: content.slice(start, end) }))
}

const activeSectionAt = (source: LoadedSource, at: number) => {
  if (at < source.content.length) return Option.none<{ readonly label: string; readonly url: string }>()
  let offset = source.content.length
  for (const section of source.sections) {
    const length = sectionText(section).length
    if (at < offset + length) return Option.some({ label: section.label, url: section.url })
    offset += length
  }
  return Option.none<{ readonly label: string; readonly url: string }>()
}

export const readPassage = (source: LoadedSource, at: number, through = at, before?: number, after?: number): Option.Option<Passage> => {
  const active = activeSectionAt(source, at)
  return boundedContext(source.fullText, at, through, before, after).pipe(
    Option.map(excerpt =>
      Option.match(active, {
        onNone: () => defined({ ...excerpt, totalLength: source.fullText.length }),
        onSome: section => defined({ ...excerpt, totalLength: source.fullText.length, heading: section.label, url: section.url }),
      })
    )
  )
}

const fold = (name: string) => name.normalize("NFC").trim().toLowerCase()

const scopedDocument = (index: ExoIndexService, inScope: ReadonlySet<number>) => (documentId: string) => {
  const doc = index.idToDoc.get(documentId)
  return doc !== undefined && inScope.has(doc)
}

export const resolveEntity = (index: ExoIndexService, name: string, inScope: ReadonlySet<number>, type?: string): ReadonlyArray<Node> => {
  const key = fold(name)
  const visible = scopedDocument(index, inScope)
  return index.raw
    .resolve(key)
    .map(index.raw.node)
    .filter(e => (type === undefined || e.type === type) && e.documents.some(visible))
    .filter(
      e =>
        !e.mentions ||
        e.entityId === key ||
        e.mentions.some(m => visible(m.documentId) && (m.key === key || fold(m.name) === key || m.aliases.some(alias => fold(alias) === key)))
    )
}

export const selectScope = (index: ExoIndexService, scope: Scope | undefined): ReadonlySet<number> => {
  const categories = scope?.category?.map(categoryKey)
  const selected = new Set<number>()
  for (const [i, doc] of index.docs.entries()) {
    if (scope?.kind?.length && !scope.kind.includes(doc.kind)) continue
    if (scope?.excludeKind?.length && scope.excludeKind.includes(doc.kind)) continue
    if (scope?.source?.length && !scope.source.includes(doc.source)) continue
    if (scope?.excludeSource?.length && scope.excludeSource.includes(doc.source)) continue
    if (scope?.doc?.length && !scope.doc.includes(doc.id)) continue
    if (categories?.length && (doc.category === undefined || !categories.includes(categoryKey(doc.category)))) continue
    if (scope?.minSalience !== undefined && (doc.salience === undefined || doc.salience < scope.minSalience)) continue
    selected.add(i)
  }
  if (scope?.entity !== undefined) {
    const linked = new Set(resolveEntity(index, scope.entity, selected).flatMap(e => e.documents))
    for (const i of selected) if (!linked.has(index.docs[i]!.id)) selected.delete(i)
  }
  return selected
}

export const scopeOf = Effect.fnUntraced(function* (index: ExoIndexService, scope: Scope | undefined) {
  if (scope?.generation !== undefined && scope.generation !== index.generation)
    return yield* new GenerationMismatch({ requested: scope.generation, active: index.generation })
  return selectScope(index, scope)
})

const scopedIdentity = (e: Node, visible: (documentId: string) => boolean) => {
  const mentions = e.mentions?.filter(m => visible(m.documentId))
  if (!mentions?.length || mentions.length === e.mentions?.length) return { name: e.name, aliases: e.aliases }
  return { name: mentions[0]!.name, aliases: [...new Set(mentions.flatMap(m => [m.name, ...m.aliases]))] }
}

export const describeEntity = (index: ExoIndexService, e: Node, inScope: ReadonlySet<number>): EntitySummary => {
  const visible = scopedDocument(index, inScope)
  const outgoing = new Set<string>()
  const incoming = new Set<string>()
  for (const i of e.claims) {
    const claim = index.raw.fact(i)
    if (!visible(claim.documentId)) continue
    if (claim.subject === e.entityId) outgoing.add(claim.relation)
    if (claim.object === e.entityId) incoming.add(claim.relation)
  }
  return {
    entityId: e.entityId,
    type: e.type,
    ...scopedIdentity(e, visible),
    documents: e.documents.filter(visible),
    incoming: [...incoming],
    outgoing: [...outgoing],
  }
}

const walkNode = (e: Node, visible: (documentId: string) => boolean): WalkNode => ({ entityId: e.entityId, name: scopedIdentity(e, visible).name, type: e.type })

export const walkGraph = Effect.fnUntraced(function* (
  index: ExoIndexService,
  input: { readonly from: string; readonly to: Option.Option<string>; readonly hops: number; readonly relation?: string; readonly type?: string },
  inScope: ReadonlySet<number>
) {
  const visible = scopedDocument(index, inScope)
  const roots = resolveEntity(index, input.from, inScope, input.type)
  if (!roots.length) return yield* new EntityNotInScope({ entity: input.from })
  const targets = yield* Option.match(input.to, {
    onNone: () => Effect.succeed<ReadonlyArray<Node>>([]),
    onSome: to => {
      const found = resolveEntity(index, to, inScope, input.type)
      return found.length ? Effect.succeed(found) : Effect.fail(new EntityNotInScope({ entity: to }))
    },
  })
  const generation = index.generation
  if (Option.isNone(input.to) && roots.length > 1)
    return WalkOutput.cases.Ambiguous.make({ generation, name: input.from, candidates: roots.map(e => describeEntity(index, e, inScope)) })
  const seen = new Map(roots.map(e => [e.entityId, e]))
  const via = new Map<string, { parent: string; edge: Fact }>()
  const found = new Map<string, Fact>()
  const destination = new Set(targets.map(e => e.entityId))
  let frontier: ReadonlyArray<Node> = roots
  let end = frontier.find(e => destination.has(e.entityId))
  for (let depth = 0; depth < input.hops && frontier.length && !end; depth++) {
    const next: Node[] = []
    for (const parent of frontier)
      for (const i of parent.claims) {
        const claim = index.raw.fact(i)
        if (!visible(claim.documentId) || (input.relation !== undefined && claim.relation !== input.relation)) continue
        found.set(claim.id, claim)
        const neighbour = claim.subject === parent.entityId ? claim.object : claim.subject
        if (neighbour === null || seen.has(neighbour)) continue
        const node = index.raw.node(index.raw.resolve(neighbour)[0]!)
        via.set(neighbour, { parent: parent.entityId, edge: claim })
        seen.set(neighbour, node)
        next.push(node)
      }
    frontier = next
    end = next.find(e => destination.has(e.entityId))
  }
  const describe = (nodes: ReadonlyArray<Node>) => nodes.map(e => describeEntity(index, e, inScope))
  if (Option.isNone(input.to))
    return WalkOutput.cases.Neighborhood.make({
      generation,
      root: describeEntity(index, roots[0]!, inScope),
      nodes: [...seen.values()].map(e => walkNode(e, visible)),
      claims: [...found.values()],
    })
  if (end === undefined) return WalkOutput.cases.Unreachable.make({ generation, roots: describe(roots), targets: describe(targets), hops: input.hops })
  const path = [end.entityId]
  while (via.has(path[0]!)) path.unshift(via.get(path[0]!)!.parent)
  return WalkOutput.cases.Route.make({
    generation,
    roots: describe(roots),
    targets: describe(targets),
    path: path.map(id => walkNode(seen.get(id)!, visible)),
    claims: path.slice(1).map(id => via.get(id)!.edge),
  })
})

export const citeClaim = Effect.fnUntraced(function* (index: ExoIndexService, claimIndex: number) {
  const fact = index.raw.fact(claimIndex)
  const doc = index.raw.factDoc(claimIndex)
  const record = yield* verifiedRecord(index, doc)
  const loaded = normalizeSource(record.source)
  const evidence = []
  for (const e of fact.evidence) {
    const context = readPassage(loaded, e.start, e.end)
    if (!matchesEvidence(record.source, e) || Option.isNone(context)) return yield* new EvidenceDrift({ claimId: fact.id })
    evidence.push({ ...e, context: context.value })
  }
  const contextHash = index.docs[doc]!.contextHash
  return defined({
    ...fact,
    evidence,
    sourceHash: record.sourceHash,
    contextHash,
    title: record.source.title,
    url: record.source.url,
  })
})

export const show = Effect.fn("ExoIndex.show")(function* (input: ShowInput) {
  const index = yield* ExoIndex
  const doc = index.idToDoc.get(input.id)
  if (doc === undefined) return yield* new DocumentNotFound({ documentId: input.id })
  const { source: rawSource, sourceHash } = yield* verifiedRecord(index, doc)
  const source = normalizeSource(rawSource)
  const contextHash = index.docs[doc]!.contextHash
  const shown = defined({ documentId: source.id, title: source.title, sourceHash, contextHash })
  if (input.at === undefined) return ShowOutput.cases.Source.make({ ...shown, url: source.url, content: source.content, sections: source.sections })
  const at = input.at
  const passage = readPassage(source, at, at, input.before, input.after)
  if (Option.isNone(passage)) return yield* new OffsetOutsideSource({ documentId: source.id, offset: at, length: source.fullText.length })
  const { url, ...excerpt } = passage.value
  return ShowOutput.cases.Passage.make({ ...shown, ...excerpt, url: url === undefined ? source.url : url })
})

const facetCounts = (values: Iterable<string>) => {
  const counts = new Map<string, number>()
  for (const value of values) increment(counts, value)
  return Object.fromEntries([...counts.entries()].sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0])))
}

export const sources = Effect.fn("ExoIndex.sources")(function* (input: SourcesInput) {
  const index = yield* ExoIndex
  const inScope = yield* scopeOf(index, input.scope)
  const scoped = [...inScope].map(i => index.docs[i]!)
  const byKind = facetCounts(scoped.map(doc => doc.kind))
  const bySource = facetCounts(scoped.map(doc => doc.source))
  const listed = input.top === undefined ? scoped : scoped.slice(0, input.top)
  const items = listed.map(doc =>
    defined({
      documentId: doc.id,
      title: doc.title,
      kind: doc.kind,
      source: doc.source,
      url: doc.url,
      sourceHash: doc.sourceHash,
      pending: doc.pending,
      words: doc.words,
      provenance: doc.provenance,
      category: doc.category,
      salience: doc.salience,
      contextHash: doc.contextHash,
    })
  )
  return { generation: index.generation, total: scoped.length, byKind, bySource, sources: items } satisfies SourcesOutput
})

export const entities = Effect.fn("ExoIndex.entities")(function* (input: EntitiesInput) {
  const index = yield* ExoIndex
  const inScope = yield* scopeOf(index, input.scope)
  const visible = scopedDocument(index, inScope)
  const selected =
    input.match === undefined
      ? new Set([...inScope].flatMap(i => index.docs[i]!.entities)).values().map(i => index.raw.node(i)).filter(e => input.type === undefined || e.type === input.type).toArray()
      : resolveEntity(index, input.match, inScope, input.type)
  const listed = selected.map(e => ({
    ...describeEntity(index, e, inScope),
    mentions: mentionsOf(e).values().filter(m => visible(m.documentId)).map(m => ({ originalId: m.key, documentId: m.documentId, start: m.start })).toArray(),
  }))
  return { generation: index.generation, entities: listed } satisfies EntitiesOutput
})

export const walk = Effect.fn("ExoIndex.walk")(function* (input: WalkInput) {
  const index = yield* ExoIndex
  const inScope = yield* scopeOf(index, input.scope)
  const to = Option.fromUndefinedOr(input.to)
  const hops = Option.fromUndefinedOr(input.hops).pipe(Option.getOrElse(() => Option.match(to, { onNone: () => 1, onSome: () => 4 })))
  return yield* walkGraph(index, { from: input.from, to, hops, relation: input.relation, type: input.type }, inScope)
})

export const claim = Effect.fn("ExoIndex.claim")(function* (input: ClaimInput) {
  const index = yield* ExoIndex
  const inScope = yield* scopeOf(index, input.scope)
  const claimIndex = index.raw.claimId(input.id)
  if (claimIndex === undefined || !inScope.has(index.raw.factDoc(claimIndex))) return yield* new ClaimNotInScope({ claimId: input.id })
  const cited = yield* citeClaim(index, claimIndex)
  const own = scopedDocument(index, new Set([index.raw.factDoc(claimIndex)]))
  const endpoints = [cited.subject, cited.object].flatMap(key => (key === null ? [] : resolveEntity(index, key, inScope).map(e => walkNode(e, own))))
  return ClaimOutput.make({ generation: index.generation, ...cited, endpoints })
})

export const stats = Effect.fn("ExoIndex.stats")(function* () {
  const index = yield* ExoIndex
  const vectors = yield* Effect.option(index.vectors)
  return {
    ...index.stats,
    ...Option.match(vectors, {
      onNone: () => ({}),
      onSome: store => ({ vectors: { model: store.model, documents: store.documents, claims: store.claims } }),
    }),
  } satisfies StatsOutput
})

export const ontology = Effect.fn("ExoIndex.ontology")(function* () {
  const index = yield* ExoIndex
  return yield* Schema.decodeUnknownEffect(Ontology)(index.raw.read("ontology")).pipe(Effect.orDie)
})
