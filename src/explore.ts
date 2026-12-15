import { matchesEvidence, sourceBlock } from "./source-text.ts"
import type { Source } from "./knowledge.ts"
import { canonical, categoryKey, rootWord, words, type Fact, type Index, type Node, type Document } from "./read-index.ts"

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
  const scope = new Set<string>()
  for (const doc of index.docs) {
    if (filters.kind?.length && !filters.kind.includes(doc.kind)) continue
    if (filters.source?.length && !filters.source.includes(doc.source)) continue
    if (filters.doc?.length && !filters.doc.includes(doc.id)) continue
    if (categories?.length && (!doc.category || !categories.includes(categoryKey(doc.category)))) continue
    if (filters.minSalience !== undefined && (doc.salience === undefined || doc.salience < filters.minSalience)) continue
    scope.add(doc.id)
  }
  if (filters.entity) {
    const links = new Set(resolve(index, filters.entity, scope).flatMap(e => e.documents))
    for (const id of scope) if (!links.has(id)) scope.delete(id)
  }
  return scope
}

export function scopedIdentity(e: Node, scope: Set<string>) {
  const visible = e.mentions?.filter(m => scope.has(m.documentId))
  if (!visible?.length || visible.length === e.mentions?.length) return { name: e.name, aliases: e.aliases }
  return { name: visible[0]!.name, aliases: [...new Set(visible.flatMap(m => [m.name, ...m.aliases]))] }
}

export function describe(index: Index, e: Node, scope: Set<string>) {
  const { claims, documents, entityId, type } = e
  const outgoing = new Set<string>(),
    incoming = new Set<string>()
  for (const i of claims) {
    const c = index.fact(i)
    if (!scope.has(c.documentId)) continue
    if (e.entityId === c.subject) outgoing.add(c.relation)
    if (e.entityId === c.object) incoming.add(c.relation)
  }
  return { entityId, type, ...scopedIdentity(e, scope), documents: documents.filter(id => scope.has(id)), incoming: [...incoming], outgoing: [...outgoing] }
}

export function resolve(index: Index, name: string, scope: Set<string>, type?: string) {
  return index
    .resolve(name)
    .map(index.node)
    .filter(e => (!type || type === e.type) && e.documents.some(id => scope.has(id)))
    .filter(e => !e.mentions || e.entityId === name || e.mentions.some(m => scope.has(m.documentId) &&
      (m.key === name || canonical(m.name) === canonical(name) || m.aliases.some(a => canonical(a) === canonical(name)))))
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
    const node = seen.get(id)!
    return { entityId: id, name: scopedIdentity(node, scope).name, type: node.type }
  })
  const claims = to ? path.slice(1).map(id => via.get(id)!.edge) : [...found.values()]
  return { entities, nodes, path: to ? path : undefined, claims, ambiguous: roots.length > 1 || targets.length > 1 }
}

export function context(content: string, at: number, through = at) {
  if (at < 0 || at >= content.length) throw Error("Offset outside source")
  const spanEnd = Math.max(at, Math.min(through, content.length))
  const heading = content.slice(0, at).match(/^#{1,6}[ \t]+.+$/gm)?.at(-1)
  let start = 0, previous = 0, end = content.length
  let enclosingEnd = false
  for (const boundary of content.matchAll(/\r?\n\s*|(?<=[.!?。！？])[ \t]+(?=[\p{L}\p{N}“"'])/gu)) {
    const position = boundary.index + boundary[0].length
    if (position <= at) {
      start = previous
      previous = position
    } else if (position >= spanEnd) {
      if (enclosingEnd) {
        end = position
        break
      }
      enclosingEnd = true
    }
  }
  const beforeLimit = 600, afterLimit = 1200
  if (at - start > beforeLimit) {
    start = at - beforeLimit
    const space = content.slice(start, at).match(/\s+/u)
    if (space) start += space.index! + space[0].length
    else if (start > 0 && content.charCodeAt(start) >= 0xdc00 && content.charCodeAt(start) <= 0xdfff) start--
  }
  if (end - spanEnd > afterLimit) {
    end = Math.min(content.length, spanEnd + afterLimit)
    let snapped = false
    for (let i = end - 1; i > spanEnd; i--) {
      if (/\s/u.test(content[i]!)) {
        end = i
        snapped = true
        break
      }
    }
    if (!snapped && end < content.length && content.charCodeAt(end - 1) >= 0xd800 && content.charCodeAt(end - 1) <= 0xdbff) end++
  }
  return { start, end, heading, content: content.slice(start, end) }
}

export function passage(source: Source, at: number, through = at) {
  const { text, offset, section } = sourceBlock(source, at)
  const excerpt = context(text, at - offset, through - offset)
  if (!section) return excerpt
  return { ...excerpt, start: offset + excerpt.start, end: offset + excerpt.end, url: section.url, heading: section.label }
}

export function cited(index: Index, fact: Fact) {
  const i = index.factDoc(index.claimId(fact.id)!)
  const { source, sourceHash } = index.record(i)
  const evidence = fact.evidence.map(e => {
    if (!matchesEvidence(source, e)) throw Error("Evidence no longer matches the original")
    return { ...e, context: passage(source, e.start, e.end) }
  })
  return { ...fact, sourceHash, contextHash: index.docs[i]!.contextHash, title: source.title, url: source.url, evidence }
}

function lexical(index: Index, query: string, scope: Set<string>, mode: string, matches: Node[]) {
  const hybrid = mode === "hybrid", withClaims = mode !== "text"
  const data = index.postings()
  const k1 = 1.2,
    b = 0.75
  const lengths = [
    index.docs.map(d => d.length),
    index.docs.map(d => d.titleLength),
    withClaims ? Array.from({ length: index.factCount }, (_, i) => index.factLength(i)) : [],
    index.docs.map(d => d.contextLength ?? 0),
  ]
  const means = lengths.map(a => a.reduce((s, v) => s + v, 0) / a.length || 1)
  const documents = new Map<number, number>(),
    statements = new Map<number, number>()
  const locations = new Map<number, { start: number; idf: number }>()
  const score = (rows: Uint32Array | number[], match: "term" | "exact" | "adjacent" | "phrase" | "alias" = "term", mult = 1) => {
    const df = [0, 0, 0, 0]
    const sources = new Set<number>()
    for (let p = 0; p < rows.length; p += 4) {
      const field = rows[p]!
      df[field] = df[field]! + 1
      if (field < 2) sources.add(rows[p + 1]!)
    }
    let sourceMatched = false
    const rarity = Math.log((index.docs.length + 1) / (sources.size + 0.5))
    for (let p = 0; p < rows.length; p += 4) {
      const field = rows[p]!,
        i = rows[p + 1]!,
        count = rows[p + 2]!
      if (!withClaims && field === 2) continue
      const source = field === 2 ? index.factDoc(i) : i
      if (!scope.has(index.docs[source]!.id) || (match === "alias" && (field === 2 || !documents.has(i)))) continue
      if (field !== 2) sourceMatched = true
      if (field === 3 && sources.has(i)) {
        if (!locations.has(i)) locations.set(i, { start: rows[p + 3]!, idf: 0 })
        continue
      }
      const length = lengths[field]!
      const idf = Math.log((length.length + 1) / (df[field]! + 0.5))
      const confidence = match === "adjacent" || match === "phrase" ? rarity * mult : match === "exact" ? idf * 1.05 : idf
      const weight =
        hybrid && field < 2 && match !== "adjacent" && match !== "phrase"
          ? rarity * idf * mult
          : match === "exact"
            ? idf * mult
            : confidence
      const value = (weight * count * (k1 + 1)) / (count + k1 * (1 - b + (b * length[i]!) / means[field]!))
      if ((field === 0 || field === 3) && confidence > (locations.get(i)?.idf ?? -Infinity)) locations.set(i, { start: rows[p + 3]!, idf: confidence })
      const scores = field === 2 ? statements : documents
      scores.set(i, (scores.get(i) ?? 0) + value)
    }
    return { sourceMatched, absence: 1 - sources.size / index.docs.length }
  }
  const tokens = words(query)
  const unresolved: string[] = []
  const absence = new Map<string, number>()
  for (const word of new Set(tokens)) {
    const key = withClaims ? rootWord(word) : word
    const stemRow = withClaims ? index.term("#" + key) : undefined
    const exactRow = index.term(word)
    if (!absence.has(key)) {
      const row = stemRow ?? index.term(key)
      const result = row && score(data.subarray(...row))
      if (result) absence.set(key, result.absence)
      if (!result?.sourceMatched) unresolved.push(word)
    }
    if (stemRow && exactRow) score(data.subarray(...exactRow), "exact", 0.5)
  }
  const phraseMatched = new Set<number>()
  let uniqueDoc: number | undefined
  if (hybrid || (mode === "text" && tokens.length > 1)) {
    if (hybrid) {
      const initials = tokens.map(t => t[0]).join("").toUpperCase()
      if (tokens.length > 1 && matches.some(e => scopedIdentity(e, scope).aliases.includes(initials))) {
        const acronym = rootWord(initials.toLowerCase())
        const row = index.term("#" + acronym) ?? index.term(acronym)
        if (row && !absence.has(acronym)) score(data.subarray(...row), "alias")
      }
    }
    let ordinal = 0
    const ends = index.docs.flatMap(doc => [(ordinal += doc.titleLength), (ordinal += doc.length)])
    const pairs = new Set<string>()
    let prefixEnds = new Map<number, number>()
    const phraseDocs = new Map<number, { count: number; start: number }>()
    const adjacent = (a: string, b: string, at = 0) => {
      const compound = at === 0
      const left = index.term("@" + rootWord(a))
      const right = index.term("@" + rootWord(b))
      if (!left || !right) {
        if (!compound) prefixEnds.clear()
        return
      }
      const key = left[0] + ":" + right[0]
      if (compound && pairs.has(key)) return
      const extended = new Map<number, number>()
      const rows: number[] = []
      let field = 0, last = -1
      for (let i = left[0], j = right[0]; i < left[1] && j < right[1]; ) {
        const next = data[i]! + 1
        if (data[j]! < next) {
          j += 2
          continue
        }
        if (data[j] === next) {
          while (ends[field]! < next) field++
          if (next < ends[field]!) {
            if (!compound && field % 2) {
              const phraseStart = at === 1 ? data[i + 1]! : prefixEnds.get(next - 1)
              if (phraseStart !== undefined) {
                const doc = Math.floor(field / 2)
                if (at < tokens.length - 1) extended.set(next, phraseStart)
                else if (documents.has(doc)) {
                  const prev = phraseDocs.get(doc)
                  if (prev) prev.count++
                  else phraseDocs.set(doc, { count: 1, start: phraseStart })
                }
              }
            }
            if (last === field) rows[rows.length - 2]!++
            else rows.push(1 - (field % 2), Math.floor(field / 2), 1, data[i + 1]!)
            last = field
          }
        }
        i += 2
      }
      prefixEnds = extended
      if (!hybrid || pairs.has(key)) return
      pairs.add(key)
      const pairWeight = compound || matches.length ? 1 : (absence.get(rootWord(a)) ?? 0) * (absence.get(rootWord(b)) ?? 0)
      score(rows, compound ? "term" : "adjacent", pairWeight)
    }
    for (let i = 1; i < tokens.length; i++) adjacent(tokens[i - 1]!, tokens[i]!, i)
    if (phraseDocs.size > 0) {
      const phraseRows: number[] = []
      for (const [doc, info] of phraseDocs) {
        phraseRows.push(0, doc, info.count, info.start)
        phraseMatched.add(doc)
        locations.set(doc, { start: info.start, idf: Infinity })
      }
      score(phraseRows, "phrase", 2)
      const candidateBytes = [...phraseDocs.keys()].reduce((sum, i) => {
        const [start, end] = index.docs[i]!.record
        return sum + end - start
      }, 0)
      if (phraseDocs.size === 1 || (candidateBytes > 0 && candidateBytes <= 8 * 1024 * 1024)) {
        const exact = new RegExp(`(?<![\\p{L}\\p{N}\\p{M}])${RegExp.escape(query.trim())}(?![\\p{L}\\p{N}\\p{M}])`, "iu")
        let unique: { doc: number; start: number } | undefined
        for (const doc of phraseDocs.keys()) {
          const start = index.record(doc).source.content.search(exact)
          if (start < 0) continue
          locations.set(doc, { start, idf: Infinity })
          if (unique) {
            unique = undefined
            break
          }
          unique = { doc, start }
        }
        if (unique) {
          let best = 0
          for (const score of documents.values()) best = Math.max(best, score)
          documents.set(unique.doc, documents.get(unique.doc)! + best)
          locations.set(unique.doc, { start: unique.start, idf: Infinity })
          uniqueDoc = unique.doc
        }
      }
    }
    if (hybrid) {
      for (const token of unresolved) {
        if (!/^\p{L}+$/u.test(token)) continue
        for (let j = 1; j < token.length; j++) adjacent(token.slice(0, j), token.slice(j))
      }
    }
  }
  return { documents, statements, locations, phraseMatched, uniqueDoc }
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

export type SemanticResults = {
  claims: Array<Fact & { score: number }>
  hits: Array<ReturnType<typeof sourceResult> & { match: string; claim?: Fact; start?: number }>
}

export function find(
  index: Index,
  query: string,
  mode: string,
  filters: Filters,
  top: number,
  scope = select(index, filters),
  semanticData?: SemanticResults
) {
  const matches = mode === "text" ? [] : resolve(index, query, scope, filters.type)
  const { documents, statements, locations, phraseMatched, uniqueDoc } =
    mode === "graph"
      ? {
          documents: new Map<number, number>(),
          statements: new Map<number, number>(),
          locations: new Map<number, { start: number; idf: number }>(),
          phraseMatched: new Set<number>(),
          uniqueDoc: undefined as number | undefined,
        }
      : lexical(index, query, scope, mode, matches)
  const constrained = filters.entity && new Set(resolve(index, filters.entity, scope).map(e => e.entityId))
  const allowed = (c: Fact) =>
    scope.has(c.documentId) &&
    (!filters.relation || c.relation === filters.relation) &&
    (!constrained || constrained.has(c.subject) || (c.object && constrained.has(c.object)))
  const witnesses = new Map<number, Fact>()
  const mentions = new Map<string, number | undefined>()
  const ranked = matches
    .map(e => {
      const edges = e.claims.filter(i => allowed(index.fact(i)))
      if (mode === "graph") {
        for (const i of edges) {
          statements.set(i, 1)
          const doc = index.factDoc(i)
          if (!witnesses.has(doc)) witnesses.set(doc, index.fact(i))
        }
        if (!filters.relation) {
          for (const doc of e.documents) if (!mentions.has(doc)) mentions.set(doc, undefined)
          for (const m of e.mentions ?? []) if (mentions.get(m.documentId) === undefined) mentions.set(m.documentId, m.start)
        }
      }
      return { e, degree: edges.length }
    })
    .sort((a, b) => b.degree - a.degree || a.e.entityId.localeCompare(b.e.entityId))
  if (mode === "graph")
    for (const [i, d] of index.docs.entries()) {
      if (scope.has(d.id) && (witnesses.has(i) || mentions.has(d.id))) documents.set(i, witnesses.has(i) ? 1 : 0)
    }
  const entities = ranked.slice(0, top).map(({ e }) => describe(index, e, scope))
  const lexicalClaims: Array<Fact & { score: number }> = []
  const claimPool = semanticData && mode === "hybrid" ? Math.max(top * 3, 30) : top
  for (const [i, score] of ordered(statements)) {
    const c = index.fact(i)
    if (!allowed(c)) continue
    lexicalClaims.push({ ...c, score })
    if (lexicalClaims.length >= claimPool) break
  }
  let claims = lexicalClaims
  if (semanticData && mode === "hybrid") {
    const fusedClaims = new Map<string, { claim: Fact; score: number }>()
    const maxLexClaim = lexicalClaims[0]?.score || 1
    for (const c of lexicalClaims) fusedClaims.set(c.id, { claim: c, score: c.score / maxLexClaim })
    const claimFloor = 0.5
    const maxSemClaim = semanticData.claims[0]?.score ?? 0
    if (maxSemClaim > claimFloor) {
      const conf = Math.pow(Math.min(1, (maxSemClaim - claimFloor) / (0.78 - claimFloor)), 1.5)
      for (const c of semanticData.claims) {
        if (c.score <= claimFloor) continue
        const contrib = 1.2 * conf * Math.pow(c.score / maxSemClaim, 3)
        const prev = fusedClaims.get(c.id)
        fusedClaims.set(c.id, { claim: prev?.claim ?? c, score: (prev?.score ?? 0) + contrib })
      }
    }
    claims = [...fusedClaims.values()]
      .sort((a, b) => b.score - a.score || a.claim.id.localeCompare(b.claim.id))
      .slice(0, top)
      .map(({ claim, score }) => ({ ...claim, score }))
  }
  let hits
  if (mode === "claims") {
    hits = claims.map(c => ({
      ...sourceResult(index.docs[index.factDoc(index.claimId(c.id)!)]!, c.score),
      match: "claim",
      claim: c,
      start: c.evidence[0]!.start,
    }))
  } else if (semanticData && mode === "hybrid") {
    const lexOrder = ordered(documents)
    const lexPool = Math.max(top * 5, 100)
    const maxLex = lexOrder[0]?.[1] || 1
    const lexNorm = new Map<number, number>()
    const fused = new Map<number, number>()
    for (const [doc, sc] of lexOrder.slice(0, lexPool)) {
      const norm = sc / maxLex
      lexNorm.set(doc, norm)
      fused.set(doc, norm)
    }
    const semByDoc = new Map<number, { hit: SemanticResults["hits"][number]; contrib: number }>()
    const semFloor = 0.53
    const maxSem = semanticData.hits[0]?.score ?? 0
    if (maxSem > semFloor) {
      const idToDoc = new Map(index.docs.map((d, i) => [d.id, i]))
      const conf = Math.pow(Math.min(1, (maxSem - semFloor) / (0.8 - semFloor)), 2)
      const sw = (matches.length > 0 ? 0.48 : 1.2) * conf
      for (const h of semanticData.hits) {
        if (h.score <= semFloor) continue
        const doc = idToDoc.get(h.documentId)
        if (doc === undefined) continue
        const contrib = sw * Math.pow(h.score / maxSem, 4)
        fused.set(doc, (fused.get(doc) ?? 0) + contrib)
        semByDoc.set(doc, { hit: h, contrib })
      }
    }
    if (uniqueDoc !== undefined) fused.set(uniqueDoc, (fused.get(uniqueDoc) ?? 0) + 10)
    hits = ordered(fused)
      .slice(0, top)
      .map(([i, score]) => {
        const loc = locations.get(i)
        const semInfo = semByDoc.get(i)
        if (!phraseMatched.has(i) && semInfo && semInfo.hit.match === "claim" && (!loc || semInfo.contrib >= (lexNorm.get(i) ?? 0) * 0.4)) {
          return { ...sourceResult(index.docs[i]!, score), match: "claim", start: semInfo.hit.start, claim: semInfo.hit.claim }
        }
        const match = loc ? "text" : semInfo ? semInfo.hit.match : "title"
        return { ...sourceResult(index.docs[i]!, score), match, start: loc?.start ?? semInfo?.hit.start, claim: undefined }
      })
  } else {
    hits = ordered(documents)
      .slice(0, top)
      .map(([i, score]) => {
        const loc = locations.get(i)
        const edge = witnesses.get(i)
        const match = mode === "graph" ? (edge ? "claim" : "mention") : loc ? "text" : "title"
        return { ...sourceResult(index.docs[i]!, score), match, start: edge?.evidence[0]?.start ?? loc?.start ?? mentions.get(index.docs[i]!.id), claim: edge }
      })
  }
  return { entities, entityCount: matches.length, claims, hits }
}
