import { parseArgs } from "node:util"
import { context, describe, find, resolve, select, walk, cited, type Filters } from "./explore.ts"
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

export async function query(command: keyof typeof queries, args: string[], session?: { index?: Index }) {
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
  if (session) {
    if (v.help) return usage
    v.json = true
  }
  if (v.help) {
    console.log(usage)
    if (command === "search")
      console.log(
        "Local search returns entities, supported claims and original sources separately. Vector search sends the query to Workers AI."
      )
    return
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
  const print = (value: unknown) => session ? value : console.log(JSON.stringify(value, null, v.json ? undefined : 2))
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
    if (v.at !== undefined) return print({ id, title, url, sourceHash: record.sourceHash, ...context(content, number(v.at, 0, 0)) })
    return v.json ? print(record) : console.log(`${title}\n\n${content}`)
  }
  const scope = select(index, filters)
  if (command === "docs")
    return print(index.docs.filter(d => scope.has(d.id)).map(({ record, claims, entities, length, titleLength, ...d }) => d))
  if (command === "entities") {
    const selected = v.match
      ? resolve(index, v.match, scope, v.type)
      : [...new Set(index.docs.filter(d => scope.has(d.id)).flatMap(d => d.entities))]
          .map(index.node)
          .filter(e => !v.type || v.type === e.type)
    return print(selected.map(e => describe(index, e, scope)))
  }
  if (command === "claim") {
    const id = index.claimId(text)
    if (id === undefined || !scope.has(index.docs[index.factDoc(id)]!.id)) throw Error(`No claim ${text} in scope`)
    const c = index.fact(id)
    const endpoints = [c.subject, c.object].flatMap(key =>
      key ? resolve(index, key, scope).map(({ entityId, name, type }) => ({ entityId, name, type })) : []
    )
    return print({ generation: stats.id, ...cited(index, c), endpoints })
  }
  if (command === "walk") return print({ generation: stats.id, ...walk(index, text, number(v.hops, v.to ? 4 : 1, 1), v.to, filters) })
  if (mode === "vector" && !published(dir, "vectors")) throw Error("Run exo embed for semantic search on this generation")
  const request = mode === "vector" && scope.size ? retrieve([text], "queries") : undefined
  const results = request ? await semantic(index, request, scope, filters, top) : find(index, text, mode, filters, top, scope)
  if (v.json) return print({ generation: stats.id, ...results })
  const { entities, entityCount, claims, hits } = results
  if (!entities.length && !claims.length && !hits.length) return console.log("Nothing found.")
  if (entities.length) console.log(`\nEntities (${entityCount})`)
  for (const e of entities)
    console.log(`${e.name} [${e.type}] ${e.entityId}\n  ${e.documents.join(", ")}  ${[...e.outgoing, ...e.incoming].join(", ")}`)
  if (claims.length) console.log("\nClaims")
  for (const c of claims) console.log(`${c.relation}  ${c.statement}\n  ${c.documentId} --at ${c.evidence[0]!.start}  claim ${c.id}`)
  if (hits.length && mode !== "claims") {
    console.log("\nSources")
    for (const hit of hits)
      console.log(
        `${hit.title} [${hit.documentId}]${hit.start === undefined ? "" : " --at " + hit.start} · ${hit.match}${hit.pending ? " · unmapped" : ""}`
      )
  }
}
