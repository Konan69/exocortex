import { join } from "node:path"
import { categoryKey, rootWord, words, type Fact, type Index, type Node, type Document } from "./read-index.ts"

export type Filters = {
  kind?: string[]
  source?: string[]
  doc?: string[]
  category?: string[]
  entity?: string
  relation?: string
  type?: string
  minSalience?: number
}

export function select(index: Index, filters: Filters) {
  const categories = filters.category?.map(categoryKey)
  const links = filters.entity ? new Set(index.resolve(filters.entity).flatMap(id => index.node(id).documents)) : undefined
  const scope = new Set<string>()
  for (const doc of index.docs) {
    if (filters.kind?.length && !filters.kind.includes(doc.kind)) continue
    if (filters.source?.length && !filters.source.includes(doc.source)) continue
    if (filters.doc?.length && !filters.doc.includes(doc.id)) continue
    if (categories?.length && (!doc.category || !categories.includes(categoryKey(doc.category)))) continue
    if (filters.minSalience !== undefined && (doc.salience === undefined || doc.salience < filters.minSalience)) continue
    if (!links || links.has(doc.id)) scope.add(doc.id)
  }
  return scope
}

export function describe(index: Index, e: Node, scope: Set<string>) {
  const { claims, documents, ...entity } = e
  const outgoing = new Set<string>(),
    incoming = new Set<string>()
  for (const i of claims) {
    const c = index.fact(i)
    if (!scope.has(c.documentId)) continue
    if (e.entityId === c.subject) outgoing.add(c.relation)
    if (e.entityId === c.object) incoming.add(c.relation)
  }
  return { ...entity, documents: documents.filter(id => scope.has(id)), incoming: [...incoming], outgoing: [...outgoing] }
}

export function resolve(index: Index, name: string, scope: Set<string>, type?: string) {
  return index
    .resolve(name)
    .map(index.node)
    .filter(e => (!type || type === e.type) && e.documents.some(id => scope.has(id)))
}

export function walk(index: Index, name: string, hops: number, to: string | undefined, filters: Filters) {
  const scope = select(index, filters)
  const roots = resolve(index, name, scope, filters.type)
  if (!roots.length) throw Error(`No entity named ${name} in scope`)
  const targets = to ? resolve(index, to, scope) : []
  if (to && !targets.length) throw Error(`No entity named ${to} in scope`)
  const entities = roots.map(e => describe(index, e, scope))
  if (!to && roots.length !== 1) return { ambiguous: true, entities, nodes: [], claims: [] }
  const seen = new Map(roots.map(e => [e.entityId, e]))
  const via = new Map<string, { parent: string; edge: Fact }>()
  const found = new Map<string, Fact>()
  const destination = new Set(targets.map(e => e.entityId))
  let frontier = roots
  let end = frontier.find(e => destination.has(e.entityId))
  for (let depth = 0; depth < hops && frontier.length && !end; depth++) {
    const next: Node[] = []
    for (const parent of frontier)
      for (const i of parent.claims) {
        const c = index.fact(i)
        if (!scope.has(c.documentId) || (filters.relation && c.relation !== filters.relation)) continue
        found.set(c.id, c)
        const id = c.subject === parent.entityId ? c.object : c.subject
        if (!id || seen.has(id)) continue
        const node = index.node(index.resolve(id)[0]!)
        via.set(id, { parent: parent.entityId, edge: c })
        seen.set(id, node)
        next.push(node)
      }
    frontier = next
    end = next.find(e => destination.has(e.entityId))
  }
  const path: string[] = []
  if (end) {
    path.push(end.entityId)
    while (via.has(path[0]!)) path.unshift(via.get(path[0]!)!.parent)
  }
  const nodes = (to ? path : [...seen.keys()]).map(id => {
    const { entityId, name, type } = seen.get(id)!
    return { entityId, name, type }
  })
  const claims = to ? path.slice(1).map(id => via.get(id)!.edge) : [...found.values()]
  return { entities, nodes, path: to ? path : undefined, claims, ambiguous: roots.length > 1 || targets.length > 1 }
}

export function context(content: string, at: number, through = at) {
  if (at < 0 || at >= content.length) throw Error("Offset outside source")
  const heading = content.slice(0, at).match(/^#{1,6}[ \t]+.+$/gm)?.at(-1)
  let start = 0, previous = 0, end = content.length
  let enclosingEnd = false
  for (const boundary of content.matchAll(/\r?\n\s*|(?<=[.!?。！？])[ \t]+(?=[\p{L}\p{N}“"'])/gu)) {
    const position = boundary.index + boundary[0].length
    if (position <= at) {
      start = previous
      previous = position
    } else if (position >= through) {
      if (enclosingEnd) {
        end = position
        break
      }
      enclosingEnd = true
    }
  }
  return { start, end, heading, content: content.slice(start, end) }
}

export function cited(index: Index, fact: Fact) {
  const { source, sourceHash } = index.record(index.factDoc(index.claimId(fact.id)!))
  const evidence = fact.evidence.map(e => {
    if (source.content.slice(e.start, e.end) !== e.quote) throw Error("Evidence no longer matches the original")
    return { ...e, context: context(source.content, e.start, e.end) }
  })
  return { ...fact, sourceHash, title: source.title, url: source.url, evidence }
}

function lexical(index: Index, query: string, scope: Set<string>, withClaims: boolean) {
  const file = join(index.dir, "postings")
  const data = Bun.file(file).size ? new Uint32Array(Bun.mmap(file, { shared: false }).buffer) : new Uint32Array()
  const k1 = 1.2,
    b = 0.75
  const lengths = [
    index.docs.map(d => d.length),
    index.docs.map(d => d.titleLength),
    withClaims ? Array.from({ length: index.factCount }, (_, i) => index.factLength(i)) : [],
  ]
  const means = lengths.map(a => a.reduce((s, v) => s + v, 0) / a.length || 1)
  const documents = new Map<number, number>(),
    statements = new Map<number, number>()
  const locations = new Map<number, { start: number; idf: number }>()
  const tokens = words(query)
  for (const term of new Set(withClaims ? tokens.map(rootWord) : tokens)) {
    const bounds = (withClaims ? index.term("#" + term) : undefined) ?? index.term(term)
    if (!bounds) continue
    const [start, end] = bounds
    const df = [0, 0, 0]
    for (let p = start; p < end; p += 4) {
      const field = data[p]!
      df[field] = df[field]! + 1
    }
    for (let p = start; p < end; p += 4) {
      const field = data[p]!,
        i = data[p + 1]!,
        count = data[p + 2]!
      if (!withClaims && field === 2) continue
      const source = field === 2 ? index.factDoc(i) : i
      if (!scope.has(index.docs[source]!.id)) continue
      const length = lengths[field]!
      const idf = Math.log((length.length + 1) / (df[field]! + 0.5))
      const score = (idf * count * (k1 + 1)) / (count + k1 * (1 - b + (b * length[i]!) / means[field]!))
      if (field === 0 && idf > (locations.get(i)?.idf ?? -Infinity)) locations.set(i, { start: data[p + 3]!, idf })
      const scores = field === 2 ? statements : documents
      scores.set(i, (scores.get(i) ?? 0) + score)
    }
  }
  return { documents, statements, locations }
}

export function sourceResult(doc: Document, score: number) {
  return {
    documentId: doc.id,
    title: doc.title,
    kind: doc.kind,
    source: doc.source,
    url: doc.url,
    sourceHash: doc.sourceHash,
    pending: doc.pending,
    score,
  }
}

export const ordered = (m: Map<number, number>) => [...m].sort((a, b) => b[1] - a[1] || a[0] - b[0])

export function find(index: Index, query: string, mode: string, filters: Filters, top: number, scope = select(index, filters)) {
  const matches = mode === "text" ? [] : resolve(index, query, scope, filters.type)
  const { documents, statements, locations } =
    mode === "graph"
      ? {
          documents: new Map<number, number>(),
          statements: new Map<number, number>(),
          locations: new Map<number, { start: number; idf: number }>(),
        }
      : lexical(index, query, scope, mode !== "text")
  const constrained = filters.entity && new Set(index.resolve(filters.entity).map(i => index.node(i).entityId))
  const allowed = (c: Fact) =>
    scope.has(c.documentId) &&
    (!filters.relation || c.relation === filters.relation) &&
    (!constrained || constrained.has(c.subject) || (c.object && constrained.has(c.object)))
  const witnesses = new Map<number, Fact>()
  const mentions = new Set<string>()
  const ranked = matches
    .map(e => {
      const edges = e.claims.filter(i => allowed(index.fact(i)))
      if (mode === "graph") {
        for (const i of edges) {
          statements.set(i, 1)
          const doc = index.factDoc(i)
          if (!witnesses.has(doc)) witnesses.set(doc, index.fact(i))
        }
        if (!filters.relation) for (const doc of e.documents) mentions.add(doc)
      }
      return { e, degree: edges.length }
    })
    .sort((a, b) => b.degree - a.degree || a.e.entityId.localeCompare(b.e.entityId))
  if (mode === "graph")
    for (const [i, d] of index.docs.entries()) {
      if (scope.has(d.id) && (witnesses.has(i) || mentions.has(d.id))) documents.set(i, witnesses.has(i) ? 1 : 0)
    }
  const entities = ranked.slice(0, top).map(({ e }) => describe(index, e, scope))
  const claims = []
  for (const [i, score] of ordered(statements)) {
    const c = index.fact(i)
    if (!allowed(c)) continue
    claims.push({ ...c, score })
    if (claims.length >= top) break
  }
  const hits =
    mode === "claims"
      ? claims.map(c => ({
          ...sourceResult(index.docs[index.factDoc(index.claimId(c.id)!)]!, c.score),
          match: "claim",
          claim: c,
          start: c.evidence[0]!.start,
        }))
      : ordered(documents)
          .slice(0, top)
          .map(([i, score]) => {
            const loc = locations.get(i)
            const edge = witnesses.get(i)
            const match = mode === "graph" ? (edge ? "claim" : "mention") : loc ? "text" : "title"
            return { ...sourceResult(index.docs[i]!, score), match, start: edge?.evidence[0]?.start ?? loc?.start, claim: edge }
          })
  return { entities, entityCount: matches.length, claims, hits }
}
