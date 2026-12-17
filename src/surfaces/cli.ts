import { parseArgs, type ParseArgsOptionsConfig } from "node:util"
import { Cause, Effect, Exit, Option, Record, Schema } from "effect"
import { capabilities } from "../capabilities.ts"
import { defined } from "../knowledge.ts"
import { callCapability } from "../pool.ts"
import { ReadErrorSchema } from "../read/errors.ts"
import { SearchMode, SemanticStatus, ShowOutput } from "../read/schema.ts"
import { sectionText } from "../source-text.ts"
import { CapabilityCallError, catalogSearch, catalogTypes, toolsProxy, type ToolsProxy } from "./invoker.ts"
import { runMcpServer } from "./mcp.ts"

type Exo = ToolsProxy<typeof capabilities>
type Values = { readonly [flag: string]: string | boolean | ReadonlyArray<string | boolean> | undefined }
type Rendered = { readonly value: unknown; readonly text: string }

const SCOPE_USAGE = "[--kind K] [--exclude-kind K] [--source S] [--exclude-source S] [--doc D] [--category C] [--entity E] [--min-salience N]"
const many = { type: "string", multiple: true } as const
const one = { type: "string" } as const
const flag = { type: "boolean" } as const
const scopeOptions = {
  kind: many,
  "exclude-kind": many,
  source: many,
  "exclude-source": many,
  doc: many,
  category: many,
  entity: one,
  "min-salience": one,
} as const satisfies ParseArgsOptionsConfig

const str = (values: Values, name: string) => {
  const value = values[name]
  return typeof value === "string" ? value : undefined
}
const list = (values: Values, name: string) => {
  const value = values[name]
  const strings = Array.isArray(value) ? value.filter(item => typeof item === "string") : []
  return strings.length ? strings : undefined
}

const int = (values: Values, name: string, minimum: number) => {
  const value = str(values, name)
  if (value === undefined) return undefined
  const n = Number(value)
  if (!value.trim() || !Number.isSafeInteger(n) || n < minimum) throw Error(`--${name} expects an integer >= ${minimum}, got ${JSON.stringify(value)}`)
  return n
}

const finite = (values: Values, name: string) => {
  const value = str(values, name)
  if (value === undefined) return undefined
  const n = Number(value)
  if (!value.trim() || !Number.isFinite(n)) throw Error(`--${name} expects a number, got ${JSON.stringify(value)}`)
  return n
}

const scopeOf = (values: Values) => {
  const scope = defined({
    kind: list(values, "kind"),
    excludeKind: list(values, "exclude-kind"),
    source: list(values, "source"),
    excludeSource: list(values, "exclude-source"),
    doc: list(values, "doc"),
    category: list(values, "category"),
    entity: str(values, "entity"),
    minSalience: finite(values, "min-salience"),
  })
  return Object.keys(scope).length ? { scope } : {}
}

const DISTINCT_PASSAGE_GAP = 1200

const secondaryOffset = (primary: number | undefined, offset: number | undefined) => {
  if (offset === undefined) return ""
  if (primary !== undefined && Math.abs(offset - primary) <= DISTINCT_PASSAGE_GAP) return ""
  return ` --at ${offset}`
}

const signals = (parts: ReadonlyArray<string | undefined>) => parts.filter(part => part !== undefined).join(" · ")
const fixed = (n: number, digits: number) => n.toFixed(digits)

type Spec = {
  readonly usage: string
  readonly description: string
  readonly options: ParseArgsOptionsConfig
  readonly text: "required" | "none"
  readonly run: (exo: Exo, values: Values, text: string) => Promise<Rendered>
}

const pretty = (value: unknown): Rendered => ({ value, text: JSON.stringify(value, null, 2) })

const CAPABILITY_COMMANDS = {
  grep: {
    usage: `grep <pattern> [--fixed] [--case-sensitive] [--no-context] [--context-chars N] [--max-per-doc N] [--top N] ${SCOPE_USAGE}`,
    description: "Find exact text or a regular expression in original sources, with offsets for show --at",
    options: { ...scopeOptions, fixed: flag, "case-sensitive": flag, "no-context": flag, "context-chars": one, "max-per-doc": one, top: one },
    text: "required",
    run: async (exo, values, pattern) => {
      const out = await exo.grep(
        defined({
          pattern,
          fixed: values.fixed === true || undefined,
          caseSensitive: values["case-sensitive"] === true || undefined,
          includeContext: values["no-context"] === true ? false : undefined,
          contextChars: int(values, "context-chars", 0),
          maxPerDoc: int(values, "max-per-doc", 1),
          top: int(values, "top", 1),
          ...scopeOf(values),
        })
      )
      const lines = [`${out.totalMatches} matches in ${out.matchedDocs} documents (showing ${out.matches.length}) · generation ${out.generation}`]
      for (const m of out.matches)
        lines.push(`\n${m.title} [${m.documentId}] --at ${m.start}${m.section === undefined ? "" : ` · ${m.section.label}`}\n  ${m.snippet}`)
      return { value: out, text: lines.join("\n") }
    },
  },
  search: {
    usage: `search <words> [--mode hybrid|text|vector|graph|claims] [--top N] [--relation R] [--type T] ${SCOPE_USAGE}`,
    description: "Rank sources and claims with BM25, entity graph and Workers AI vectors, showing raw per-signal scores",
    options: { ...scopeOptions, mode: one, top: one, relation: one, type: one },
    text: "required",
    run: async (exo, values, query) => {
      const mode = str(values, "mode")
      if (mode !== undefined && !Schema.is(SearchMode)(mode))
        throw Error(`--mode expects hybrid, text, vector, graph or claims, got ${JSON.stringify(mode)}`)
      const out = await exo.search(defined({ query, mode, top: int(values, "top", 1), relation: str(values, "relation"), type: str(values, "type"), ...scopeOf(values) }))
      const semantic = SemanticStatus.match(out.semantic, {
        Ok: ({ model }) => `semantic: ${model}`,
        Skipped: ({ reason }) => `semantic: skipped (${reason})`,
        Unavailable: ({ reason }) => `semantic: unavailable (${reason})`,
      })
      const lines = [`${out.mode} · ${semantic} · generation ${out.generation}`]
      if (!out.entities.length && !out.claims.length && !out.hits.length) lines.push("Nothing found.")
      if (out.entities.length) lines.push("\nEntities")
      for (const e of out.entities) lines.push(`${e.name} [${e.type}] ${e.entityId}\n  ${e.documents.join(", ")}  ${[...e.outgoing, ...e.incoming].join(", ")}`)
      if (out.claims.length) lines.push("\nClaims")
      for (const c of out.claims)
        lines.push(
          `${c.relation}  ${c.statement}\n  ${c.documentId} --at ${c.evidence[0].start}  claim ${c.id}  ${signals([
            c.signals.bm25 && `bm25 ${fixed(c.signals.bm25.score, 2)} #${c.signals.bm25.rank}`,
            c.signals.vector && `cos ${fixed(c.signals.vector.cosine, 3)} #${c.signals.vector.rank}`,
            c.signals.entity && `entity ${c.signals.entity.entityId}`,
            c.rrf === undefined ? undefined : `rrf ${fixed(c.rrf, 4)}`,
          ])}`
        )
      if (out.hits.length && out.mode !== "claims") lines.push("\nSources")
      for (const hit of out.mode === "claims" ? [] : out.hits) {
        const atText = Option.match(Option.fromUndefinedOr(hit.start), { onNone: () => "", onSome: offset => ` --at ${offset}` })
        lines.push(
          `${hit.title} [${hit.documentId}]${atText} · ${hit.words}w${hit.pending ? " · unmapped" : ""}\n  ${signals([
            hit.signals.bm25 && `bm25 ${fixed(hit.signals.bm25.score, 2)} #${hit.signals.bm25.rank}${secondaryOffset(hit.start, hit.signals.bm25.start)}`,
            hit.signals.vector &&
              `cos ${fixed(hit.signals.vector.cosine, 3)} #${hit.signals.vector.rank} (${hit.signals.vector.match}${secondaryOffset(hit.start, hit.signals.vector.start)})`,
            hit.signals.entity && `entity degree ${hit.signals.entity.degree} #${hit.signals.entity.rank}${secondaryOffset(hit.start, hit.signals.entity.start)}`,
            hit.rrf === undefined ? undefined : `rrf ${fixed(hit.rrf, 4)}`,
          ])}`
        )
      }
      return { value: out, text: lines.join("\n") }
    },
  },
  show: {
    usage: "show <id> [--at N] [--before N] [--after N]",
    description: "Print a source, or the bounded passage around a character offset",
    options: { at: one, before: one, after: one },
    text: "required",
    run: async (exo, values, id) => {
      const out = await exo.show(defined({ id, at: int(values, "at", 0), before: int(values, "before", 0), after: int(values, "after", 0) }))
      const text = ShowOutput.match(out.result, {
        Source: shown => `${shown.title}\n\n${shown.content}${shown.sections.map(sectionText).join("")}`,
        Passage: shown =>
          `${shown.title} [${shown.documentId}] ${shown.start}-${shown.end} of ${shown.totalLength}${shown.heading === undefined ? "" : ` · ${shown.heading}`}\n\n${shown.content}`,
      })
      return { value: out, text }
    },
  },
  sources: {
    usage: `sources [--top N] ${SCOPE_USAGE}`,
    description: "List ingested sources in scope with kind and source counts",
    options: { ...scopeOptions, top: one },
    text: "none",
    run: async (exo, values) => {
      const out = await exo.sources(defined({ top: int(values, "top", 1), ...scopeOf(values) }))
      const formatFacets = (counts: Readonly<Record<string, number>>) =>
        Object.entries(counts)
          .map(([name, count]) => `${name || "(none)"} (${count})`)
          .join(", ")
      const showing = out.sources.length < out.total ? ` (showing ${out.sources.length})` : ""
      const lines = [`${out.total} sources${showing} · generation ${out.generation}`]
      const kinds = formatFacets(out.byKind)
      const origins = formatFacets(out.bySource)
      if (kinds) lines.push(`kinds: ${kinds}`)
      if (origins) lines.push(`sources: ${origins}`)
      if (out.sources.length) lines.push("")
      for (const doc of out.sources) {
        const meta = [doc.kind || "(none)", doc.source || "(none)", `${doc.words}w`]
        if (doc.pending) meta.push("unmapped")
        lines.push(`${doc.documentId}  ${doc.title}  [${meta.join(" · ")}]`)
      }
      return { value: out, text: lines.join("\n") }
    },
  },
  entities: {
    usage: `entities [--match M] [--type T] ${SCOPE_USAGE}`,
    description: "List entities in scope, or resolve one name or alias",
    options: { ...scopeOptions, match: one, type: one },
    text: "none",
    run: async (exo, values) => pretty(await exo.entities(defined({ match: str(values, "match"), type: str(values, "type"), ...scopeOf(values) }))),
  },
  walk: {
    usage: `walk <entity> [--to T] [--hops N] [--type T] [--relation R] ${SCOPE_USAGE}`,
    description: "Walk the evidence graph from an entity, or find a route to another",
    options: { ...scopeOptions, to: one, hops: one, type: one, relation: one },
    text: "required",
    run: async (exo, values, from) =>
      pretty(
        await exo.walk(defined({ from, to: str(values, "to"), hops: int(values, "hops", 1), type: str(values, "type"), relation: str(values, "relation"), ...scopeOf(values) }))
      ),
  },
  claim: {
    usage: `claim <id> ${SCOPE_USAGE}`,
    description: "Inspect a claim's endpoints, qualifiers and original evidence in context",
    options: scopeOptions,
    text: "required",
    run: async (exo, values, id) => pretty(await exo.claim({ id, ...scopeOf(values) })),
  },
  stats: {
    usage: "stats",
    description: "Describe the active read index and its vector coverage",
    options: {},
    text: "none",
    run: async exo => pretty(await exo.stats({})),
  },
  ontology: {
    usage: "ontology [--summary]",
    description: "Print the ontology this generation was mapped with",
    options: { summary: flag },
    text: "none",
    run: async (exo, values) => pretty(await exo.ontology(defined({ summary: values.summary === true || undefined }))),
  },
} as const satisfies { readonly [N in keyof Exo as N extends "$codemode" ? never : N]: Spec }

const SURFACE_USAGE = {
  catalog: { usage: "catalog [--types | --query <q> [--limit N] [--offset N]] [--json]", description: "Print the TypeScript declarations of the capabilities, or rank them by intent" },
  mcp: { usage: "mcp [--generation G]", description: "Serve the read-only capabilities and catalog over stdio MCP" },
} as const

export const READ_COMMANDS = ["grep", "search", "show", "sources", "entities", "walk", "claim", "stats", "ontology", "catalog", "mcp"] as const
export type ReadCommand = (typeof READ_COMMANDS)[number]

const withCommonFlags = <K extends string>(specs: { readonly [C in K]: { readonly usage: string; readonly description: string } }) =>
  Record.map(specs, ({ usage, description }) => ({ usage: `${usage} [--generation G] [--json]`, description }))

const HELP = { ...withCommonFlags(CAPABILITY_COMMANDS), ...SURFACE_USAGE } satisfies { readonly [C in ReadCommand]: { readonly usage: string; readonly description: string } }

export const READ_USAGE = Record.map(HELP, ({ usage, description }) => `${usage}   ${description}`)

export const isReadCommand = (command: string | undefined): command is ReadCommand => READ_COMMANDS.some(name => name === command)

const exoAt = (generation: string | undefined): Exo => toolsProxy(capabilities, (name, input) => callCapability(name, input, generation))

const help = { help: { type: "boolean", short: "h" } } as const satisfies ParseArgsOptionsConfig
const common = { ...help, json: flag, generation: one } as const satisfies ParseArgsOptionsConfig

const describeFailure = (error: unknown) => {
  if (!(error instanceof CapabilityCallError)) return { message: error instanceof Error ? error.message : String(error) }
  const known = Schema.decodeUnknownOption(ReadErrorSchema)(error.detail)
  return { tag: error.tag, message: Option.match(known, { onNone: () => error.message, onSome: e => e.message }), detail: error.detail }
}

const fail = (error: unknown, json: boolean) => {
  const failure = describeFailure(error)
  console.error(json ? JSON.stringify(failure) : failure.message)
  process.exitCode = 1
}

const runCatalog = (args: ReadonlyArray<string>) => {
  const { values, positionals } = parseArgs({ args: [...args], allowPositionals: false, options: { ...help, json: flag, types: flag, query: one, limit: one, offset: one } })
  if (values.help) return console.log(`exo ${READ_USAGE.catalog}`)
  if (positionals.length || (values.types && values.query !== undefined)) throw Error(`exo ${READ_USAGE.catalog}`)
  if (values.query === undefined) {
    const declarations = catalogTypes(capabilities)
    return console.log(values.json ? JSON.stringify({ declarations }) : declarations.trimEnd())
  }
  const found = catalogSearch(capabilities, values.query, int(values, "limit", 1), int(values, "offset", 0))
  console.log(JSON.stringify(found, null, values.json ? undefined : 2))
}

const runMcp = async (args: ReadonlyArray<string>) => {
  const { values } = parseArgs({ args: [...args], allowPositionals: false, options: { ...help, generation: one } })
  if (values.help) return console.log(`exo ${READ_USAGE.mcp}`)
  const exit = await Effect.runPromiseExit(runMcpServer(capabilities, (name, input) => callCapability(name, input, values.generation), { name: "exo", version: "3.0.0" }))
  if (Exit.isFailure(exit) && !Cause.hasInterruptsOnly(exit.cause)) throw Cause.squash(exit.cause)
}

const runCapability = async (command: keyof typeof CAPABILITY_COMMANDS, args: ReadonlyArray<string>) => {
  const spec: Spec = CAPABILITY_COMMANDS[command]
  const { values, positionals } = parseArgs({ args: [...args], allowPositionals: true, options: { ...common, ...spec.options } })
  const usage = `exo ${READ_USAGE[command]}`
  if (values.help) return console.log(usage)
  const text = positionals.join(" ").trim()
  if (spec.text === "required" ? !text : text) throw Error(usage)
  const json = values.json === true
  try {
    const rendered = await spec.run(exoAt(str(values, "generation")), values, text)
    console.log(json ? JSON.stringify(rendered.value) : rendered.text)
  } catch (error) {
    fail(error, json)
  }
}

export const runReadCommand = async (command: ReadCommand, args: ReadonlyArray<string>) => {
  try {
    if (command === "catalog") return runCatalog(args)
    if (command === "mcp") return await runMcp(args)
    return await runCapability(command, args)
  } catch (error) {
    fail(error, args.includes("--json"))
  }
}
