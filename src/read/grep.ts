import { Effect } from "effect"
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

const literalTokens = (literal: string) =>
  [...literal.matchAll(WORD)].map(match => ({
    token: canonical(match[0]),
    anchor: anchors[match.index === 0 ? "open" : "closed"][match.index + match[0].length === literal.length ? "open" : "closed"],
  }))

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
  const ordinals: number[] = []
  for (const stem of new Set(terms.map(rootWord))) {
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

export const grep = Effect.fn("ExoIndex.grep")(function* (input: GrepInput) {
  const index = yield* ExoIndex
  const inScope = yield* scopeOf(index, input.scope)
  const regex = yield* compile(input)
  const literal = input.fixed || !REGEX_SYNTAX.test(input.pattern)
  const candidates = literal ? yield* candidateDocuments(index, input.pattern, input.includeContext, inScope) : inScope
  const matches: GrepMatch[] = []
  let totalMatches = 0
  let matchedDocs = 0
  for (const doc of [...candidates].sort((a, b) => a - b)) {
    const source = readSourceContent(index, doc)
    let offset = source.content.length
    const blocks = [
      { offset: 0, text: source.content, section: undefined },
      ...(input.includeContext ? (source.bookmarkContext ?? []) : []).map(part => {
        const text = sectionText(part)
        const block = { offset, text, section: { label: part.label, url: part.url } }
        offset += text.length
        return block
      }),
    ]
    let found = 0
    for (const { offset, text, section } of blocks) {
      for (const match of text.matchAll(regex)) {
        if (!match[0].length) continue
        found++
        if (found > input.maxPerDoc || matches.length >= input.top) continue
        const start = offset + match.index
        matches.push({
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
    if (found) matchedDocs++
  }
  return { generation: index.generation, totalMatches, matchedDocs, matches } satisfies GrepOutput
})
