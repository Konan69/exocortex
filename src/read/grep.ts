import { Effect, Match, Option } from "effect"
import { canonical, rootWord } from "../read-index.ts"
import { sectionText } from "../source-text.ts"
import { InvalidPattern } from "./errors.ts"
import { ExoIndex, type ExoIndexService, readSourceContent, scopeOf } from "./index.ts"
import { FieldCode, type GrepInput, type GrepMatch, type GrepOutput } from "./schema.ts"

const WORD = /[\p{L}\p{N}\p{M}]+/gu
const REGEX_SYNTAX = /[\\^$.*+?()[\]{}|/]/

type Anchor = "exact" | "suffix" | "prefix" | "inside"

const fits = {
  exact: (term, token) => term === token,
  suffix: (term, token) => term.endsWith(token),
  prefix: (term, token) => term.startsWith(token),
  inside: (term, token) => term.includes(token),
} satisfies { readonly [A in Anchor]: (term: string, token: string) => boolean }

const anchors = {
  closed: { closed: "exact", open: "prefix" },
  open: { closed: "suffix", open: "inside" },
} satisfies { readonly [Start in "open" | "closed"]: { readonly [End in "open" | "closed"]: Anchor } }

const literalTokens = (literal: string, leftOpen = true, rightOpen = true) =>
  [...literal.matchAll(WORD)].map(match => ({
    token: canonical(match[0]),
    anchor:
      anchors[match.index === 0 && leftOpen ? "open" : "closed"][match.index + match[0].length === literal.length && rightOpen ? "open" : "closed"],
  }))

type RegexQuery =
  | { readonly kind: "all" }
  | { readonly kind: "literal"; readonly text: string }
  | { readonly kind: "and"; readonly parts: ReadonlyArray<RegexQuery> }
  | { readonly kind: "or"; readonly parts: ReadonlyArray<RegexQuery> }

const ALL: RegexQuery = { kind: "all" }

const readQuantifier = (pattern: string, pos: number) => {
  const ch = pattern[pos]
  if (ch === "*" || ch === "?") return { next: pos + (pattern[pos + 1] === "?" ? 2 : 1), optional: true, repeating: true }
  if (ch === "+") return { next: pos + (pattern[pos + 1] === "?" ? 2 : 1), optional: false, repeating: true }
  if (ch !== "{") return undefined
  const match = /^\{(\d+)(?:,(\d*))?\}\??/.exec(pattern.slice(pos))
  if (!match) return undefined
  const min = Number(match[1])
  return { next: pos + match[0].length, optional: min === 0, repeating: match[2] !== undefined || min > 1 }
}

const skipClass = (pattern: string, start: number) => {
  let i = start + 1
  if (pattern[i] === "^") i++
  if (pattern[i] === "]") i++
  while (i < pattern.length) {
    if (pattern[i] === "\\") i += 2
    else if (pattern[i] === "]") return i + 1
    else i++
  }
  return i
}

const skipEscape = (pattern: string, start: number) => {
  const ch = pattern[start + 1]
  if (ch === undefined) return { next: pattern.length, literal: undefined }
  if (ch === "n" || ch === "r" || ch === "t" || ch === "f" || ch === "v") return { next: start + 2, literal: " " }
  if (ch === "p" || ch === "P") {
    const end = pattern.indexOf("}", start + 2)
    return { next: end >= 0 ? end + 1 : start + 2, literal: undefined }
  }
  if (ch === "k" && pattern[start + 2] === "<") {
    const end = pattern.indexOf(">", start + 3)
    return { next: end >= 0 ? end + 1 : start + 2, literal: undefined }
  }
  if (ch === "u") {
    if (pattern[start + 2] === "{") {
      const end = pattern.indexOf("}", start + 3)
      return { next: end >= 0 ? end + 1 : start + 2, literal: undefined }
    }
    return { next: Math.min(pattern.length, start + 6), literal: undefined }
  }
  if (ch === "x") return { next: Math.min(pattern.length, start + 4), literal: undefined }
  if (ch === "c") return { next: Math.min(pattern.length, start + 3), literal: undefined }
  if (/[A-Za-z0-9]/.test(ch)) return { next: start + 2, literal: undefined }
  return { next: start + 2, literal: ch }
}

const skipGroup = (pattern: string, start: number) => {
  let depth = 1
  let i = start
  while (i < pattern.length && depth > 0) {
    const ch = pattern[i]
    if (ch === "\\") i += 2
    else if (ch === "[") i = skipClass(pattern, i)
    else if (ch === "(") {
      depth++
      i++
    } else if (ch === ")") {
      depth--
      i++
    } else i++
  }
  return i
}

const parseGroupHeader = (pattern: string, start: number) => {
  if (pattern[start + 1] !== "?") return { skip: false, body: start + 1 }
  const next = pattern[start + 2]
  if (next === ":") return { skip: false, body: start + 3 }
  if (next === "=" || next === "!") return { skip: true, body: start + 3 }
  if (next === "<") {
    const after = pattern[start + 3]
    if (after === "=" || after === "!") return { skip: true, body: start + 4 }
    const end = pattern.indexOf(">", start + 3)
    return { skip: false, body: end >= 0 ? end + 1 : start + 3 }
  }
  const mod = /^\?[ims-]+:/.exec(pattern.slice(start + 1))
  if (mod) return { skip: false, body: start + 1 + mod[0].length }
  return { skip: true, body: start + 2 }
}

const makeAnd = (parts: ReadonlyArray<RegexQuery>): RegexQuery => {
  const flat: RegexQuery[] = []
  for (const part of parts) {
    if (part.kind === "all") continue
    if (part.kind === "and") flat.push(...part.parts)
    else flat.push(part)
  }
  if (!flat.length) return ALL
  return flat.length === 1 ? flat[0]! : { kind: "and", parts: flat }
}

const makeOr = (parts: ReadonlyArray<RegexQuery>): RegexQuery => {
  const flat: RegexQuery[] = []
  for (const part of parts) {
    if (part.kind === "all") return ALL
    if (part.kind === "or") flat.push(...part.parts)
    else flat.push(part)
  }
  if (!flat.length) return ALL
  return flat.length === 1 ? flat[0]! : { kind: "or", parts: flat }
}

type ParsedPattern = { readonly query: RegexQuery; readonly next: number }

const parseAlternation = (pattern: string, start: number): ParsedPattern => {
  const branches: RegexQuery[] = []
  let i = start
  while (i <= pattern.length) {
    const parts: RegexQuery[] = []
    let run = ""
    const flush = () => {
      if (run && WORD.test(run)) parts.push({ kind: "literal", text: run })
      WORD.lastIndex = 0
      run = ""
    }
    while (i < pattern.length && pattern[i] !== "|" && pattern[i] !== ")") {
      const ch = pattern[i]!
      if (ch === "(") {
        flush()
        const header = parseGroupHeader(pattern, i)
        if (header.skip) {
          i = skipGroup(pattern, header.body)
        } else {
          const inner = parseAlternation(pattern, header.body)
          i = pattern[inner.next] === ")" ? inner.next + 1 : inner.next
          const q = readQuantifier(pattern, i)
          if (q) {
            i = q.next
            if (!q.optional) parts.push(inner.query)
          } else {
            parts.push(inner.query)
          }
        }
        continue
      }
      if (ch === "[") {
        flush()
        i = skipClass(pattern, i)
        const q = readQuantifier(pattern, i)
        if (q) i = q.next
        continue
      }
      if (ch === "." || ch === "^" || ch === "$") {
        flush()
        i++
        const q = readQuantifier(pattern, i)
        if (q) i = q.next
        continue
      }
      if (ch === "\\") {
        const esc = skipEscape(pattern, i)
        i = esc.next
        const q = readQuantifier(pattern, i)
        if (q) i = q.next
        if (esc.literal === undefined || q?.optional) {
          flush()
        } else if (q?.repeating) {
          run += esc.literal
          flush()
        } else {
          run += esc.literal
        }
        continue
      }
      i++
      const q = readQuantifier(pattern, i)
      if (q) {
        i = q.next
        if (q.optional) {
          flush()
        } else if (q.repeating) {
          run += ch
          flush()
        } else {
          run += ch
        }
      } else {
        run += ch
      }
    }
    flush()
    branches.push(makeAnd(parts))
    if (pattern[i] === "|") {
      i++
      continue
    }
    break
  }
  return { query: makeOr(branches), next: i }
}

const compile = (input: GrepInput) =>
  Effect.try({
    try: () => {
      if (!input.pattern) throw new Error("an empty pattern matches everywhere")
      return new RegExp(input.fixed ? RegExp.escape(input.pattern) : input.pattern, input.caseSensitive ? "gu" : "giu")
    },
    catch: cause => new InvalidPattern({ pattern: input.pattern, reason: cause instanceof Error ? cause.message : String(cause) }),
  })

const documentsWithAll = (index: ExoIndexService, termsByToken: ReadonlyArray<ReadonlyArray<string>>, field: number) => {
  const postings = index.raw.postings()
  const sets = termsByToken.map(terms => {
    const documents = new Set<number>()
    for (const term of terms) {
      const span = index.raw.term(term)
      if (span === undefined) continue
      for (let p = span[0]; p < span[1]; p += 4) if (postings[p] === field) documents.add(postings[p + 1]!)
    }
    return documents
  })
  sets.sort((a, b) => a.size - b.size)
  const [smallest, ...rest] = sets
  return [...smallest!].filter(doc => rest.every(set => set.has(doc)))
}

const upperBound = (sorted: ArrayLike<number>, value: number) => {
  let low = 0
  let high = sorted.length
  while (low < high) {
    const mid = (low + high) >>> 1
    if (sorted[mid]! <= value) low = mid + 1
    else high = mid
  }
  return low
}

const contains = (sorted: Uint32Array, value: number) => {
  const at = upperBound(sorted, value) - 1
  return at >= 0 && sorted[at] === value
}

const ordinalsOf = (index: ExoIndexService, terms: ReadonlyArray<string>) => {
  const postings = index.raw.postings()
  const stems = [...new Set(terms.map(rootWord))]
  if (stems.length === 1) {
    const span = index.raw.term("@" + stems[0]!)
    if (span === undefined) return new Uint32Array()
    const count = (span[1] - span[0]) >>> 1
    const out = new Uint32Array(count)
    for (let i = 0, p = span[0]; i < count; i++, p += 2) out[i] = postings[p]!
    return out
  }
  const ordinals: number[] = []
  for (const stem of stems) {
    const span = index.raw.term("@" + stem)
    if (span === undefined) continue
    for (let p = span[0]; p < span[1]; p += 2) ordinals.push(postings[p]!)
  }
  return Uint32Array.from(ordinals).sort()
}

const phraseDocuments = (index: ExoIndexService, termsByToken: ReadonlyArray<ReadonlyArray<string>>) => {
  const [first, ...rest] = termsByToken.map(terms => ordinalsOf(index, terms))
  let ends: ArrayLike<number> = first!
  for (const next of rest) {
    const kept: number[] = []
    for (let i = 0; i < ends.length; i++) if (contains(next, ends[i]! + 1)) kept.push(ends[i]! + 1)
    ends = kept
  }
  let ordinal = 0
  const fieldEnds = Float64Array.from(index.docs.flatMap(doc => [(ordinal += doc.titleLength), (ordinal += doc.length)]))
  const documents = new Set<number>()
  for (let i = 0; i < ends.length; i++) {
    const last = upperBound(fieldEnds, ends[i]!)
    if (last % 2 === 1 && upperBound(fieldEnds, ends[i]! - rest.length) === last) documents.add(last >> 1)
  }
  return documents
}

const candidateDocuments = Effect.fnUntraced(function* (index: ExoIndexService, literal: string, includeContext: boolean, inScope: ReadonlySet<number>) {
  const tokens = literalTokens(literal)
  if (!tokens.length) return inScope
  const vocabulary = tokens.some(t => t.anchor !== "exact") ? yield* index.vocabulary : []
  const termsByToken = tokens.map(({ token, anchor }) => (anchor === "exact" ? [token] : vocabulary.filter(term => fits[anchor](term, token))))
  const body = tokens.length === 1 ? documentsWithAll(index, termsByToken, FieldCode.body) : phraseDocuments(index, termsByToken)
  const context = includeContext ? documentsWithAll(index, termsByToken, FieldCode.context) : []
  return new Set([...body, ...context].filter(doc => inScope.has(doc)))
})

const queryPriority = (query: RegexQuery) =>
  Match.value(query).pipe(
    Match.discriminatorsExhaustive("kind")({
      literal: ({ text }) => -text.length,
      and: () => 0,
      or: () => 1,
      all: () => 2,
    })
  )

const evaluateQuery = (
  index: ExoIndexService,
  query: RegexQuery,
  includeContext: boolean,
  inScope: ReadonlySet<number>
): Effect.Effect<ReadonlySet<number>> =>
  Match.value(query).pipe(
    Match.discriminatorsExhaustive("kind")({
      all: () => Effect.succeed(inScope),
      literal: ({ text }) => candidateDocuments(index, text, includeContext, inScope),
      and: ({ parts }) =>
        Effect.gen(function* () {
          let current = inScope
          for (const part of [...parts].sort((a, b) => queryPriority(a) - queryPriority(b))) {
            if (current.size <= 64) return current
            current = yield* evaluateQuery(index, part, includeContext, current)
            if (current.size === 0) return current
          }
          return current
        }),
      or: ({ parts }) =>
        Effect.gen(function* () {
          const union = new Set<number>()
          for (const part of parts) {
            const set = yield* evaluateQuery(index, part, includeContext, inScope)
            if (set === inScope) return inScope
            for (const doc of set) union.add(doc)
          }
          return union
        }),
    })
  )

const snippet = (text: string, start: number, end: number, chars: number) => {
  let from = Math.max(0, start - chars)
  let to = Math.min(text.length, end + chars)
  if (from > 0) {
    const gap = text.slice(from, start).search(/\s/u)
    if (gap >= 0) from += gap + 1
    else if (from < start && from > 0 && text.charCodeAt(from) >= 0xdc00 && text.charCodeAt(from) <= 0xdfff) from--
  }
  if (to < text.length) {
    const tail = text.slice(end, to)
    const gap = tail.search(/\s\S*$/u)
    if (gap >= 0) to = end + gap
    else if (to > end && text.charCodeAt(to - 1) >= 0xd800 && text.charCodeAt(to - 1) <= 0xdbff) to++
  }
  return text.slice(from, to).replace(/\s+/gu, " ").trim()
}

const selectMatches = (byDoc: ReadonlyArray<ReadonlyArray<GrepMatch>>, top: number, roundRobin: boolean) => {
  if (!roundRobin) return byDoc.flat().slice(0, top)
  const out: GrepMatch[] = []
  for (let layer = 0; out.length < top; layer++) {
    let added = false
    for (const bucket of byDoc) {
      const hit = bucket[layer]
      if (hit === undefined) continue
      out.push(hit)
      added = true
      if (out.length >= top) break
    }
    if (!added) break
  }
  return out
}

export const grep = Effect.fn("ExoIndex.grep")(function* (input: GrepInput) {
  const index = yield* ExoIndex
  const inScope = yield* scopeOf(index, input.scope)
  const regex = yield* compile(input)
  const literal = input.fixed || !REGEX_SYNTAX.test(input.pattern)
  const candidates = literal
    ? yield* candidateDocuments(index, input.pattern, input.includeContext, inScope)
    : yield* evaluateQuery(index, parseAlternation(input.pattern, 0).query, input.includeContext, inScope)
  const maxPerDoc = Option.fromUndefinedOr(input.maxPerDoc)
  const perDocLimit = Option.getOrElse(maxPerDoc, () => input.top)
  const byDoc: GrepMatch[][] = []
  let totalMatches = 0
  let matchedDocs = 0
  for (const doc of [...candidates].sort((a, b) => a - b)) {
    const source = readSourceContent(index, doc)
    let offset = source.content.length
    const blocks = [
      { offset: 0, text: source.content, section: undefined },
      ...(input.includeContext ? source.sections : []).map(part => {
        const text = sectionText(part)
        const block = { offset, text, section: { label: part.label, url: part.url } }
        offset += text.length
        return block
      }),
    ]
    const docMatches: GrepMatch[] = []
    let found = 0
    for (const { offset, text, section } of blocks) {
      for (const match of text.matchAll(regex)) {
        if (!match[0].length) continue
        found++
        if (found > perDocLimit) continue
        const start = offset + match.index
        docMatches.push({
          documentId: source.id,
          title: source.title,
          kind: source.kind,
          source: source.source,
          start,
          end: start + match[0].length,
          match: match[0],
          snippet: snippet(text, match.index, match.index + match[0].length, input.contextChars),
          section,
        })
      }
    }
    totalMatches += found
    if (found) {
      matchedDocs++
      byDoc.push(docMatches)
    }
  }
  const matches = selectMatches(byDoc, input.top, Option.isNone(maxPerDoc))
  return { generation: index.generation, totalMatches, matchedDocs, matches } satisfies GrepOutput
})
