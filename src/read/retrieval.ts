import { Context, Effect, Layer, Option } from "effect"
import { retrieve } from "../ai/retrieval.ts"
import { Settings } from "../config.ts"
import { rootWord, words, type Fact, type Node } from "../read-index.ts"
import { RetrievalUnavailable, VectorCoverageMismatch } from "./errors.ts"
import { describeEntity, ExoIndex, type ExoIndexService, resolveEntity, scopeOf, type VectorStore } from "./index.ts"
import {
  type ClaimHit,
  FieldCode,
  PostingField,
  type SearchHit,
  type SearchInput,
  type SearchMode,
  type SearchOutput,
  SemanticStatus,
} from "./schema.ts"

export const BM25 = { k1: 1.2, b: 0.75 } as const
export const FIELD_WEIGHT = { body: 1, title: 1, context: 0.75, claim: 1 } satisfies { readonly [F in PostingField]: number }
export const RRF_K = 60

export type Embed = (text: string) => Effect.Effect<ReadonlyArray<number>, RetrievalUnavailable>

export class QueryEmbedder extends Context.Service<QueryEmbedder, { readonly embed: Option.Option<Embed> }>()("exo/QueryEmbedder") {
  static readonly layer = Layer.effect(
    QueryEmbedder,
    Effect.gen(function* () {
      const settings = yield* Settings
      return { embed: Option.map(settings.cfAccount, () => workersAiQuery) }
    })
  )
}

const workersAiQuery: Embed = Effect.fn("QueryEmbedder.workersAi")(function* (text: string) {
  const [vector] = yield* Effect.tryPromise({
    try: () => retrieve([text], "queries"),
    catch: cause => new RetrievalUnavailable({ reason: "Workers AI query embedding failed", cause }),
  })
  if (vector === undefined) return yield* new RetrievalUnavailable({ reason: "Workers AI returned no query embedding", cause: new Error("empty result") })
  return vector
})

type Ranking = { readonly scores: ReadonlyMap<number, number>; readonly rank: (score: number) => number; readonly top: (k: number) => ReadonlyArray<number> }

const ranking = (scores: ReadonlyMap<number, number>): Ranking => {
  const ascending = Float64Array.from(scores.values()).sort()
  const rank = (score: number) => {
    let low = 0
    let high = ascending.length
    while (low < high) {
      const mid = (low + high) >>> 1
      if (ascending[mid]! <= score) low = mid + 1
      else high = mid
    }
    return ascending.length - low + 1
  }
  const top = (k: number) => {
    if (!ascending.length) return []
    const threshold = ascending[Math.max(0, ascending.length - k)]!
    const kept = [...scores].filter(([, score]) => score >= threshold)
    kept.sort((a, b) => b[1] - a[1] || a[0] - b[0])
    return kept.slice(0, k).map(([key]) => key)
  }
  return { scores, rank, top }
}

const reciprocalRank = (rankings: ReadonlyArray<Ranking>) => {
  const fused = new Map<number, number>()
  for (const list of rankings)
    for (const [key, score] of list.scores) fused.set(key, (fused.get(key) ?? 0) + 1 / (RRF_K + list.rank(score)))
  return ranking(fused)
}

type Located = { score: number; start?: number; best: number }

const bm25 = (index: ExoIndexService, query: string, withClaims: boolean, inScope: ReadonlySet<number>, allowedClaim: (claim: number) => boolean) => {
  const postings = index.raw.postings()
  const lengthOf = {
    body: row => index.docs[row]!.length,
    title: row => index.docs[row]!.titleLength,
    claim: row => index.raw.factLength(row),
    context: row => index.docs[row]!.contextLength ?? 0,
  } satisfies { readonly [F in PostingField]: (row: number) => number }
  const documents = new Map<number, Located>()
  const claims = new Map<number, number>()
  for (const stem of new Set(words(query).map(rootWord))) {
    const span = index.raw.term("#" + stem) ?? index.raw.term(stem)
    if (span === undefined) continue
    const df = [0, 0, 0, 0]
    for (let p = span[0]; p < span[1]; p += 4) df[postings[p]!]!++
    for (let p = span[0]; p < span[1]; p += 4) {
      const code = postings[p]!
      const row = postings[p + 1]!
      const field = PostingField.literals[code]!
      if (field === "claim" ? !withClaims || !allowedClaim(row) : !inScope.has(row)) continue
      const { documents: n, meanLength } = index.fields[field]
      const idf = Math.log(1 + (n - df[code]! + 0.5) / (df[code]! + 0.5))
      const tf = postings[p + 2]!
      const norm = 1 - BM25.b + (BM25.b * lengthOf[field](row)) / meanLength
      const value = (FIELD_WEIGHT[field] * idf * tf * (BM25.k1 + 1)) / (tf + BM25.k1 * norm)
      if (field === "claim") {
        claims.set(row, (claims.get(row) ?? 0) + value)
        continue
      }
      const located = documents.get(row) ?? { score: 0, best: 0 }
      located.score += value
      if (code !== FieldCode.title && value > located.best) {
        located.best = value
        located.start = postings[p + 3]!
      }
      documents.set(row, located)
    }
  }
  return { documents, claims }
}

type VectorDoc = { cosine: number; match: "claim" | "title"; claim?: number; start?: number }

const usableVectors = Effect.fnUntraced(function* (index: ExoIndexService) {
  const store = yield* index.vectors
  if (store.documents !== index.docs.length || store.claims !== index.raw.factCount)
    return yield* new VectorCoverageMismatch({ documents: store.documents, claims: store.claims })
  return store
})

const normalized = (vector: ReadonlyArray<number>) => {
  const q = Float32Array.from(vector)
  let sum = 0
  for (const x of q) sum += x * x
  const length = Math.sqrt(sum)
  for (let i = 0; i < q.length; i++) q[i]! /= length
  return q
}

const cosine = (store: VectorStore, q: Float32Array, row: number) => {
  const values = store.values
  let dot = 0
  let norm = 0
  for (let j = 0, p = row * store.width; j < store.width; j++, p++) {
    const v = values[p]!
    dot += q[j]! * v
    norm += v * v
  }
  return dot / Math.sqrt(norm)
}

const vectorSearch = Effect.fnUntraced(function* (
  index: ExoIndexService,
  embed: Embed,
  query: string,
  inScope: ReadonlySet<number>,
  titles: boolean,
  allowedClaim: (claim: number) => boolean
) {
  const store = yield* usableVectors(index)
  const q = normalized(yield* embed(query))
  const documents = new Map<number, VectorDoc>()
  const claims = new Map<number, number>()
  for (const doc of inScope) {
    if (titles) documents.set(doc, { cosine: cosine(store, q, doc), match: "title" })
    for (const claim of index.docs[doc]!.claims) {
      if (!allowedClaim(claim)) continue
      const score = cosine(store, q, store.documents + claim)
      claims.set(claim, score)
      const best = documents.get(doc)
      if (best === undefined || score > best.cosine) documents.set(doc, { cosine: score, match: "claim", claim })
    }
  }
  return { model: store.model, documents, claims }
})

type VectorLists = { readonly model: string; readonly documents: ReadonlyMap<number, VectorDoc>; readonly claims: ReadonlyMap<number, number> }

const graphSearch = (index: ExoIndexService, matches: ReadonlyArray<Node>, inScope: ReadonlySet<number>, allowedClaim: (claim: number) => boolean, relation?: string) => {
  const degree = new Map<number, number>()
  const start = new Map<number, number>()
  const witness = new Map<number, Fact>()
  const claims = new Map<number, string>()
  for (const e of matches) {
    for (const claim of e.claims) {
      if (!allowedClaim(claim)) continue
      const doc = index.raw.factDoc(claim)
      degree.set(doc, (degree.get(doc) ?? 0) + 1)
      if (!claims.has(claim)) claims.set(claim, e.entityId)
      if (!witness.has(doc)) {
        const fact = index.raw.fact(claim)
        witness.set(doc, fact)
        start.set(doc, fact.evidence[0]!.start)
      }
    }
    if (relation !== undefined) continue
    for (const id of e.documents) {
      const doc = index.idToDoc.get(id)
      if (doc !== undefined && inScope.has(doc) && !degree.has(doc)) degree.set(doc, 0)
    }
    for (const m of e.mentions ?? []) {
      const doc = index.idToDoc.get(m.documentId)
      if (doc !== undefined && degree.has(doc) && !start.has(doc)) start.set(doc, m.start)
    }
  }
  return { degree: ranking(degree), start, witness, claims }
}

const claimFilter = (index: ExoIndexService, inScope: ReadonlySet<number>, relation: string | undefined, endpoints: Option.Option<ReadonlySet<string>>) =>
  relation === undefined && Option.isNone(endpoints)
    ? (claim: number) => inScope.has(index.raw.factDoc(claim))
    : (claim: number) => {
        if (!inScope.has(index.raw.factDoc(claim))) return false
        const fact = index.raw.fact(claim)
        if (relation !== undefined && fact.relation !== relation) return false
        return Option.match(endpoints, {
          onNone: () => true,
          onSome: ids => ids.has(fact.subject) || (fact.object !== null && ids.has(fact.object)),
        })
      }

const documentRef = (index: ExoIndexService, doc: number) => {
  const d = index.docs[doc]!
  return {
    documentId: d.id,
    title: d.title,
    kind: d.kind,
    source: d.source,
    url: d.url,
    sourceHash: d.sourceHash,
    pending: d.pending,
    words: d.length + (d.contextLength ?? 0),
  }
}

type BM25Documents = Ranking & { readonly located: ReadonlyMap<number, Located> }
type VectorDocuments = Ranking & { readonly found: ReadonlyMap<number, VectorDoc> }
type Graph = ReturnType<typeof graphSearch>

type Results = {
  readonly bm25Documents: BM25Documents
  readonly bm25Claims: Ranking
  readonly vectorDocuments: Option.Option<VectorDocuments>
  readonly vectorClaims: Option.Option<Ranking>
  readonly graph: Graph
  readonly fusedDocuments: Ranking
  readonly fusedClaims: Ranking
}

type ModePlan = {
  readonly bm25: boolean
  readonly graph: boolean
  readonly vectors: "off" | "optional" | "required"
  readonly fused: boolean
  readonly order: (results: Results, top: number, factDoc: (claim: number) => number) => { readonly hits: ReadonlyArray<number>; readonly claims: ReadonlyArray<number> }
}

const topOf = (list: Option.Option<Ranking>, top: number) => Option.match(list, { onNone: () => [], onSome: ranked => ranked.top(top) })

const PLANS = {
  hybrid: {
    bm25: true,
    graph: true,
    vectors: "optional",
    fused: true,
    order: (r, top) => ({ hits: r.fusedDocuments.top(top), claims: r.fusedClaims.top(top) }),
  },
  text: { bm25: true, graph: false, vectors: "off", fused: false, order: (r, top) => ({ hits: r.bm25Documents.top(top), claims: [] }) },
  vector: {
    bm25: false,
    graph: false,
    vectors: "required",
    fused: false,
    order: (r, top) => ({ hits: topOf(r.vectorDocuments, top), claims: topOf(r.vectorClaims, top) }),
  },
  graph: {
    bm25: false,
    graph: true,
    vectors: "off",
    fused: false,
    order: (r, top) => ({ hits: r.graph.degree.top(top), claims: [...r.graph.claims.keys()].slice(0, top) }),
  },
  claims: {
    bm25: true,
    graph: false,
    vectors: "off",
    fused: false,
    order: (r, top, factDoc) => {
      const claims = r.bm25Claims.top(top)
      return { hits: [...new Set(claims.map(factDoc))], claims }
    },
  },
} satisfies { readonly [M in SearchMode]: ModePlan }

const hitFor = (index: ExoIndexService, doc: number, r: Results, plan: ModePlan): SearchHit => {
  const located = plan.bm25 ? r.bm25Documents.located.get(doc) : undefined
  const found = Option.flatMap(r.vectorDocuments, list => Option.map(Option.fromUndefinedOr(list.found.get(doc)), hit => ({ list, hit })))
  const degree = plan.graph ? r.graph.degree.scores.get(doc) : undefined
  const vectorClaim = Option.flatMap(found, ({ hit }) => Option.map(Option.fromUndefinedOr(hit.claim), claim => index.raw.fact(claim)))
  const claim = Option.firstSomeOf([vectorClaim, plan.graph ? Option.fromUndefinedOr(r.graph.witness.get(doc)) : Option.none()])
  return {
    ...documentRef(index, doc),
    rrf: plan.fused ? r.fusedDocuments.scores.get(doc) : undefined,
    signals: {
      bm25: located && { score: located.score, rank: r.bm25Documents.rank(located.score), start: located.start },
      vector: Option.getOrUndefined(
        Option.map(found, ({ list, hit }) => ({
          cosine: hit.cosine,
          rank: list.rank(hit.cosine),
          match: hit.match,
          claimId: Option.getOrUndefined(Option.map(vectorClaim, fact => fact.id)),
          start: Option.getOrUndefined(Option.map(vectorClaim, fact => fact.evidence[0]!.start)),
        }))
      ),
      entity: degree === undefined ? undefined : { degree, rank: r.graph.degree.rank(degree), start: r.graph.start.get(doc) },
    },
    claim: Option.getOrUndefined(claim),
  }
}

const claimHit = (index: ExoIndexService, claim: number, r: Results, plan: ModePlan): ClaimHit => {
  const lexical = plan.bm25 ? r.bm25Claims.scores.get(claim) : undefined
  const semantic = Option.flatMap(r.vectorClaims, list => Option.map(Option.fromUndefinedOr(list.scores.get(claim)), cosine => ({ cosine, rank: list.rank(cosine) })))
  const entityId = plan.graph ? r.graph.claims.get(claim) : undefined
  return {
    ...index.raw.fact(claim),
    rrf: plan.fused ? r.fusedClaims.scores.get(claim) : undefined,
    signals: {
      bm25: lexical === undefined ? undefined : { score: lexical, rank: r.bm25Claims.rank(lexical) },
      vector: Option.getOrUndefined(semantic),
      entity: entityId === undefined ? undefined : { entityId },
    },
  }
}

type SemanticRun = { readonly status: SemanticStatus; readonly lists: Option.Option<VectorLists> }

const ran = (lists: VectorLists): SemanticRun => ({ status: SemanticStatus.cases.Ok.make({ model: lists.model }), lists: Option.some(lists) })
const skipped = (reason: string): SemanticRun => ({ status: SemanticStatus.cases.Skipped.make({ reason }), lists: Option.none() })
const unavailable = (reason: string): SemanticRun => ({ status: SemanticStatus.cases.Unavailable.make({ reason }), lists: Option.none() })

export const search = Effect.fn("ExoIndex.search")(function* (input: SearchInput) {
  const index = yield* ExoIndex
  const { embed } = yield* QueryEmbedder
  const inScope = yield* scopeOf(index, input.scope)
  const plan = PLANS[input.mode]
  const endpoints = Option.map(Option.fromUndefinedOr(input.scope?.entity), name => new Set(resolveEntity(index, name, inScope).map(e => e.entityId)))
  const allowedClaim = claimFilter(index, inScope, input.relation, endpoints)
  const lexical = plan.bm25 ? bm25(index, input.query, input.mode !== "text", inScope, allowedClaim) : { documents: new Map<number, Located>(), claims: new Map<number, number>() }
  const matches = plan.graph ? resolveEntity(index, input.query, inScope, input.type) : []
  const graph = graphSearch(index, matches, inScope, allowedClaim, input.relation)

  const strict = Option.match(embed, {
    onNone: () => Effect.fail(new RetrievalUnavailable({ reason: "Workers AI is not configured", cause: new Error("EXO_CF_ACCOUNT_ID is not set") })),
    onSome: run => vectorSearch(index, run, input.query, inScope, input.relation === undefined, allowedClaim),
  })
  const runs = {
    off: () => Effect.succeed(skipped(`mode ${input.mode} does not use vectors`)),
    required: () => Effect.map(strict, ran),
    optional: () =>
      inScope.size === 0
        ? Effect.succeed(skipped("the scope selects no documents"))
        : Effect.map(strict, ran).pipe(
            Effect.catchTags({
              VectorsNotEmbedded: error => Effect.succeed(skipped(error.message)),
              VectorCoverageMismatch: error => Effect.succeed(unavailable(error.message)),
              RetrievalUnavailable: error => Effect.succeed(Option.isNone(embed) ? skipped(error.message) : unavailable(error.message)),
            })
          ),
  }
  const semantic = yield* runs[plan.vectors]()

  const vectorDocuments = Option.map(semantic.lists, lists => ({
    ...ranking(new Map([...lists.documents].map(([doc, found]) => [doc, found.cosine]))),
    found: lists.documents,
  }))
  const vectorClaims = Option.map(semantic.lists, lists => ranking(lists.claims))
  const bm25Documents = { ...ranking(new Map([...lexical.documents].map(([doc, located]) => [doc, located.score]))), located: lexical.documents }
  const bm25Claims = ranking(lexical.claims)
  const results: Results = {
    bm25Documents,
    bm25Claims,
    vectorDocuments,
    vectorClaims,
    graph,
    fusedDocuments: reciprocalRank([bm25Documents, ...Option.toArray(vectorDocuments), graph.degree]),
    fusedClaims: reciprocalRank([bm25Claims, ...Option.toArray(vectorClaims)]),
  }
  const order = plan.order(results, input.top, index.raw.factDoc)
  const entities = matches
    .map(e => ({ e, degree: e.claims.filter(allowedClaim).length }))
    .sort((a, b) => b.degree - a.degree || a.e.entityId.localeCompare(b.e.entityId))
    .slice(0, input.top)
    .map(({ e }) => describeEntity(index, e, inScope))

  return {
    generation: index.generation,
    mode: input.mode,
    semantic: semantic.status,
    entities,
    hits: order.hits.map(doc => hitFor(index, doc, results, plan)),
    claims: order.claims.map(claim => claimHit(index, claim, results, plan)),
  } satisfies SearchOutput
})
