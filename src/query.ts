import { parseArgs } from "node:util"
import * as Struct from "effect/Struct"
import { passage, describe, scopedIdentity, find, resolve, select, walk, cited, type Filters } from "./explore.ts"
import { sectionText } from "./source-text.ts"
import { indexRoot, openIndex, published, type Index } from "./read-index.ts"
import type { Ontology } from "./knowledge.ts"
import { retrieve } from "./ai/retrieval.ts"
import { coverage, semantic } from "./semantic.ts"

export const queries = {
  search: "search <words> [--mode hybrid|text|graph|claims|vector] [--top N] [--entity id]",
  claim: "claim <claim-id>   Inspect endpoints, qualifiers and original evidence in context",
  entities: "entities [--match name-or-id] [--doc id] [--type type]",
  walk: "walk <entity-id-or-name> [--to entity-id-or-name] [--hops N] [--relation predicate]",
  show: "show <source-id> [--at offset]",
  docs: "docs [--kind kind] [--source source] [--category category] [--min-salience N]",
  stats: "stats",
  ontology: "ontology [--summary]",
}

const number = (value: string | undefined, fallback: number, minimum: number) => {
  if (value === undefined) return fallback
  const n = Number(value)
  if (!value.trim() || !Number.isSafeInteger(n) || n < minimum) throw Error(`Expected an integer >= ${minimum}`)
  return n
}

export async function query(command: keyof typeof queries, args: string[], session?: { index?: Index }, json = false) {
  const many = { type: "string", multiple: true } as const
  const str = { type: "string" } as const
  const flag = { type: "boolean" } as const
  const { values: v, positionals } = parseArgs({
    args,
    allowPositionals: true,
    options: {
      json: flag,
      help: { ...flag, short: "h" },
      summary: flag,
      generation: str,
      top: str,
      mode: str,
      at: str,
      kind: many,
      source: many,
      doc: many,
      category: many,
      "min-salience": str,
      entity: str,
      match: str,
      type: str,
      to: str,
      hops: str,
      relation: str,
    },
  })
  const usage = `exo ${queries[command]} [--generation id] [--json]`
  if (json) {
    if (v.help) return JSON.stringify(usage)
    v.json = true
  }
  if (v.help) {
    return command === "search"
      ? usage + "\nHybrid search combines local lexical/graph matching with semantic vectors via Workers AI when available. Use --mode text, graph or claims for local-only search."
      : usage
  }
  const scopeFlags = ["kind", "source", "doc", "category", "min-salience", "entity"]
  const allowed = {
    search: [...scopeFlags, "top", "mode", "relation"],
    entities: [...scopeFlags, "match", "type"],
    walk: [...scopeFlags, "type", "to", "hops", "relation"],
    docs: scopeFlags,
    show: ["at"],
    claim: [],
    ontology: ["summary"],
    stats: [],
  }
  for (const flag of Object.keys(v)) {
    if (!["json", "generation", "help", ...allowed[command]].includes(flag)) throw Error(`Unsupported flag --${flag} for ${command}`)
  }
  const text = positionals.join(" ").trim()
  if (["walk", "claim", "show", "search"].includes(command) ? !text : text) throw Error(usage)
  const top = number(v.top, 10, 1)
  const mode = v.mode ?? "hybrid"
  if (!["hybrid", "text", "graph", "claims", "vector"].includes(mode)) throw Error(usage)
  if (v.relation && command === "search" && !["claims", "graph", "vector"].includes(mode))
    throw Error("Use --relation with --mode claims, graph or vector")
  const minSalience = v["min-salience"] === undefined ? undefined : Number(v["min-salience"])
  if (minSalience !== undefined && !Number.isFinite(minSalience)) throw Error("Invalid salience")
  const filters: Filters = { ...v, minSalience }
  const tenant = process.env.EXO_TENANT?.trim()
  if (!tenant) throw Error("EXO_TENANT is required")
  const url = process.env.HELIX_URL
  const disk = url?.startsWith("file:") ? published(indexRoot(url, tenant), v.generation) : undefined
  const dir = disk ?? (await (await import("./cli.ts")).prepareRead(v.generation))
  const index = session?.index?.dir === dir ? session.index : openIndex(dir)
  if (session) session.index = index
  const stats = index.read<{ id: string; corpusHash: string }>("stats")
  if (v.generation !== undefined && v.generation !== stats.id) throw Error("Wrong generation")
  const print = (value: unknown) => JSON.stringify(value, null, v.json ? undefined : 2)
  if (command === "stats") return print({ ...stats, retrieval: coverage(dir) })
  if (command === "ontology") {
    const o = index.read<Ontology>("ontology")
    return print(
      v.summary ? { types: o.types.map(t => t.name), relations: o.relations.map(({ name, from, to }) => ({ name, from, to })) } : o
    )
  }
  if (command === "show") {
    const i = index.docs.findIndex(doc => doc.id === text)
    if (i < 0) throw Error(`No document ${text}`)
    const record = index.record(i)
    const { id, title, content, url } = record.source
    const sections = record.source.bookmarkContext ?? []
    if (v.at === undefined) return v.json ? print(record) : `${title}\n\n${content}${sections.map(sectionText).join("")}`
    const at = number(v.at, 0, 0)
    return print({ id, title, url, sourceHash: record.sourceHash, contextHash: index.docs[i]!.contextHash, ...passage(record.source, at) })
  }
  const scope = select(index, filters)
  if (command === "docs")
    return print(index.docs.filter(d => scope.has(d.id)).map(Struct.omit(["record", "claims", "entities", "length", "titleLength"])))
  if (command === "entities") {
    const selected = v.match
      ? resolve(index, v.match, scope, v.type)
      : [...new Set(index.docs.filter(d => scope.has(d.id)).flatMap(d => d.entities))]
          .map(index.node)
          .filter(e => !v.type || v.type === e.type)
    const source = (v.match || v.doc) && scope.size === 1 ? index.record(index.docs.findIndex(d => scope.has(d.id))) : undefined
    const supported = new Set(source?.extraction ? source.verdicts.filter(v => v.verdict === "supported").map(v => v.id) : [])
    return print(selected.map(e => {
      const mentions = e.mentions?.filter(m => scope.has(m.documentId))
      const rows = source?.extraction && mentions ? new Set(mentions.map(m => m.local)) : undefined
      const sourceStatements = rows && source?.extraction?.claims.flatMap(c =>
        (rows.has(c.subject) || (c.object.kind === "entity" && rows.has(c.object.id))) &&
        supported.has(c.id)
          ? [{ statement: c.statement, qualifiers: c.qualifiers, start: source.evidence[`claim:${c.id}`]![0]!.start }] : [])
      return { ...describe(index, e, scope), mentions: mentions?.map(({ key, documentId, start }) => ({ originalId: key, documentId, start })), sourceStatements }
    }))
  }
  if (command === "claim") {
    const id = index.claimId(text)
    if (id === undefined || !scope.has(index.docs[index.factDoc(id)]!.id)) throw Error(`No claim ${text} in scope`)
    const c = index.fact(id)
    const endpoints = [c.subject, c.object].flatMap(key =>
      key ? resolve(index, key, scope).map(e => ({ entityId: e.entityId, name: scopedIdentity(e, new Set([c.documentId])).name, type: e.type })) : []
    )
    return print({ generation: stats.id, ...cited(index, c), endpoints })
  }
  if (command === "walk") return print({ generation: stats.id, ...walk(index, text, number(v.hops, v.to ? 4 : 1, 1), v.to, filters) })
  if (mode === "vector" && !published(dir, "vectors")) throw Error("Run exo embed for semantic search on this generation")
  const results =
    mode === "vector"
      ? scope.size
        ? await semantic(index, retrieve([text], "queries"), scope, filters, top)
        : { entities: [], entityCount: 0, claims: [], hits: [] }
      : mode === "hybrid" && scope.size && published(dir, "vectors") && process.env.EXO_CF_ACCOUNT_ID
        ? find(
            index,
            text,
            mode,
            filters,
            top,
            scope,
            await semantic(index, retrieve([text], "queries"), scope, filters, Math.max(top * 5, 50)).catch(() => undefined)
          )
        : find(index, text, mode, filters, top, scope)
  if (v.json) return print({ generation: stats.id, ...results })
  const { entities, entityCount, claims, hits } = results
  if (!entities.length && !claims.length && !hits.length) return "Nothing found."
  const lines: string[] = []
  if (entities.length) lines.push(`\nEntities (${entityCount})`)
  for (const e of entities)
    lines.push(`${e.name} [${e.type}] ${e.entityId}\n  ${e.documents.join(", ")}  ${[...e.outgoing, ...e.incoming].join(", ")}`)
  if (claims.length) lines.push("\nClaims")
  for (const c of claims) lines.push(`${c.relation}  ${c.statement}\n  ${c.documentId} --at ${c.evidence[0]!.start}  claim ${c.id}`)
  if (hits.length && mode !== "claims") {
    lines.push("\nSources")
    for (const hit of hits)
      lines.push(
        `${hit.title} [${hit.documentId}]${hit.start === undefined ? "" : " --at " + hit.start} · ${hit.match}${hit.pending ? " · unmapped" : ""}`
      )
  }
  return lines.join("\n")
}
