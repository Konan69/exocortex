import { BunRuntime } from "@effect/platform-bun"
import { ExoLive } from "./live.ts"
import { stream } from "./stream.ts"
import { READ_COMMANDS, READ_USAGE } from "./surfaces/cli.ts"
import { join } from "node:path"
import { Console, Effect, Option } from "effect"
import { Argument, Command, Flag } from "effect/cli"
import { supplement } from "./source-text.ts"
import { ARTICLE_TEXT_SECTION, readBookmarks } from "./bookmarks.ts"
import { Settings } from "./config.ts"
import { Models } from "./ai.ts"
import { checked, draftOntology, extractCorpus, readCorpus, readJSON, readRecords, saveJSON, sourcesIn } from "./extraction.ts"
import * as Graph from "./graph.ts"
import { canonicalJSON, digest, hasExtraction, Ontology, pendingRecord, validateOntology } from "./knowledge.ts"

const selected = Flag.String("generation").pipe(Flag.optional)
const directory = Argument.Directory("directory", { mustExist: true })
const print = (value: unknown) => Console.log(JSON.stringify(value, null, 2))
const generationOf = (id: Option.Option<string>) => Option.match(id, { onSome: Effect.succeed, onNone: () => Graph.activeGeneration })
const recordsDir = Effect.gen(function*() {
  const settings = yield* Settings
  return join(settings.root, ".exo", digest(yield* Graph.tenant), "extractions")
})

const extractCommand = Command.make("extract", { directory }, ({ directory }) => Effect.gen(function*() {
  const { records, directory: runDirectory } = yield* extractCorpus(yield* sourcesIn(directory), yield* recordsDir)
  yield* print({ documents: records.length, entities: records.reduce((sum, record) => sum + record.extraction.entities.length, 0), records: runDirectory })
})).pipe(Command.withDescription("Extract observations without ontology mapping; retain text and evidence"))

const rebalanceCommand = Command.make("rebalance", { directory, ontology: Flag.File("ontology", { mustExist: true }) }, ({ directory, ontology }) => Effect.gen(function*() {
  const definition = yield* readJSON(ontology, Ontology)
  yield* checked(() => validateOntology(definition))
  const { records } = yield* extractCorpus(yield* sourcesIn(directory), yield* recordsDir)
  yield* Graph.build(records, definition)
})).pipe(Command.withDescription("Rebuild the supplied complete corpus into an isolated generation; does not activate"))

const ingestCommand = Command.make("ingest", { directory, ontology: Flag.File("ontology", { mustExist: true }).pipe(Flag.optional), replace: Flag.Boolean("replace").pipe(Flag.withDefault(false)) }, input => Effect.gen(function*() {
  const current = yield* Graph.currentGeneration()
  const previous = Option.isSome(current) ? { generation: yield* Graph.loadGeneration(current.value), records: yield* Graph.generationRecords(current.value) } : undefined
  const old = previous?.records ?? []
  const sources = yield* sourcesIn(input.directory)
  for (const source of sources) {
    const previous = old.find(record => record.source.id === source.id)
    if (previous && previous.sourceHash !== digest(source.content) && !input.replace) return yield* Effect.fail(new Error(`${source.id} already exists with different text; use --replace`))
  }
  const definition = Option.isSome(input.ontology) ? yield* readJSON(input.ontology.value, Ontology)
    : previous?.generation.ontology
  if (!definition) return yield* Effect.fail(new Error("The first ingest requires --ontology <file>"))
  const { records: fresh } = yield* extractCorpus(sources, yield* recordsDir)
  const combined = new Map(old.map(record => [record.source.id, record]))
  fresh.forEach(record => combined.set(record.source.id, record))
  const next = yield* Graph.build([...combined.values()], definition, { previous })
  yield* Graph.activate(next.id, Option.getOrNull(current))
})).pipe(Command.withDescription("Extract, map and verify documents, then activate the merged corpus"))

const mapCommand = Command.make("map", { directory, ontology: Flag.File("ontology", { mustExist: true }) }, ({ directory, ontology }) => Effect.gen(function*() {
  const { records, retired } = yield* readCorpus(directory)
  yield* Graph.build(records, yield* readJSON(ontology, Ontology), { retired })
})).pipe(Command.withDescription("Map saved extractions into an isolated graph generation"))

const draftCommand = Command.make("draft", { directory, output: Flag.String("output") }, input => Effect.gen(function*() {
  const definition = yield* draftOntology(yield* readRecords(input.directory))
  yield* saveJSON(input.output, definition)
  yield* print({ path: input.output, types: definition.types.length, relations: definition.relations.length, status: "draft" })
}))
const reviseCommand = Command.make("revise", { ontology: Flag.File("ontology", { mustExist: true }), generation: selected }, input => Effect.gen(function*() {
  yield* print(yield* Graph.revise(yield* generationOf(input.generation), yield* readJSON(input.ontology, Ontology)))
})).pipe(Command.withDescription("Replay revised rules on frozen observations without extraction calls or writes"))
const ontologyCommand = Command.make("ontology").pipe(Command.withSubcommands([draftCommand, reviseCommand]))

const activateCommand = Command.make("activate", { generation: Argument.String("generation") }, input => Effect.gen(function*() {
  yield* Graph.activate(input.generation, Option.getOrNull(yield* Graph.currentGeneration()))
}))
const embedCommand = Command.make("embed", { generation: selected }, input => Effect.gen(function*() {
  const directory=yield* Graph.readGeneration(Option.getOrUndefined(input.generation))
  yield* print(yield* Graph.embedGeneration(directory))
})).pipe(Command.withDescription("Embed original titles and supported statements with personal Workers AI"))

const bookmarksCommand = Command.make("bookmarks", {
  jsonl: Argument.String("jsonl").pipe(Argument.optional),
  labels: Flag.String("labels").pipe(Flag.optional),
  skip: Flag.String("skip").pipe(Flag.optional),
  ftdb: Flag.String("ftdb").pipe(Flag.optional),
  replace: Flag.Boolean("replace").pipe(Flag.withDefault(false)),
  graph: Flag.Boolean("graph").pipe(Flag.withDefault(false)),
  dryRun: Flag.Boolean("dry-run").pipe(Flag.withDefault(false)),
  limit: Flag.Int("limit").pipe(Flag.optional),
}, input => Effect.gen(function*() {
  if (Option.isSome(input.limit) && (input.limit.value < 1 || !input.graph)) {
    return yield* Effect.fail(new Error("--limit requires --graph and a positive count"))
  }
  if (input.graph && input.replace) return yield* Effect.fail(new Error("Run bookmarks --replace before bookmarks --graph"))
  const { rows, retired, skipped } = yield* readBookmarks(input)
  const current = yield* Graph.currentGeneration()
  const canExtract = Option.isSome((yield* Settings).openRouterKey)
  const onlyBookmarks = input.dryRun || (input.graph && !canExtract)
  const records = Option.isSome(current) ? yield* Graph.generationRecords(current.value, onlyBookmarks ? { kinds: ["x_bookmark"], sources: [], documents: [] } : undefined) : []
  const combined = new Map(records.map(record => [record.source.id, record]))
  if (input.graph) {
    const pending = records.filter(record => !hasExtraction(record) && rows.get(record.source.id)?.extractable)
    const selected = Option.isSome(input.limit) ? pending.slice(0, input.limit.value) : pending
    if (Option.isNone(current) || input.dryRun || !selected.length || !canExtract) {
      yield* print({ pending: pending.length, selected: selected.length, extracted: 0 })
      return
    }
    const generation = yield* Graph.loadGeneration(current.value)
    const { records: extracted } = yield* extractCorpus(selected.map(record => record.source), yield* recordsDir)
    for (const record of extracted) combined.set(record.source.id, record)
    const next = yield* Graph.build([...combined.values()], generation.ontology, { previous: { generation, records } })
    yield* Graph.activate(next.id, generation.id)
    return
  }

  let added = 0, replaced = 0, updatedMetadata = 0
  for (const { source, enriched, hasArticleText, reviewed, removedQuote } of rows.values()) {
    const old = combined.get(source.id)
    const canReplace = input.replace && enriched && (hasArticleText || !old?.source.content.includes(ARTICLE_TEXT_SECTION))
    if (!old || ((canReplace || removedQuote) && old.source.content !== source.content)) {
      if (old && hasExtraction(old)) return yield* new Graph.PendingReplacement({ documentId: source.id })
      combined.set(source.id, pendingRecord(source))
      if (old) replaced++
      else added++
      continue
    }
    const updated = { ...old.source }
    if (input.replace || reviewed || source.bookmarkContext || old.source.bookmarkContext) {
      updated.title = source.title
      updated.url = source.url
    }
    if (source.bookmarkContext) updated.bookmarkContext = source.bookmarkContext
    if (source.category !== undefined && (reviewed || input.replace || old.source.category === undefined)) updated.category = source.category
    if (source.salience !== undefined && (input.replace || old.source.salience === undefined)) updated.salience = source.salience
    if (reviewed && source.category === undefined) delete updated.category
    if (!source.bookmarkContext) delete updated.bookmarkContext
    if (canonicalJSON(updated) === canonicalJSON(old.source)) continue
    if (hasExtraction(old) && old.contextHash && old.contextHash !== digest(supplement(updated))) {
      return yield* new Graph.PendingReplacement({ documentId: source.id })
    }
    combined.set(source.id, { ...old, source: updated })
    updatedMetadata++
  }
  const retirements = records.filter(record => record.source.kind === "x_bookmark" && retired.has(record.source.id))
    .map(record => ({ documentId: record.source.id, reason: "tombstoned bookmark" }))
  for (const { documentId } of retirements) combined.delete(documentId)
  yield* print({ bookmarks: rows.size, skipped, added, replaced, updatedMetadata, retired: retirements.length, dryRun: input.dryRun })
  if (input.dryRun || !(added || replaced || updatedMetadata || retirements.length)) return
  if (Option.isNone(current)) return yield* Effect.fail(new Error("Activate a corpus generation before importing bookmarks"))
  const generation = yield* Graph.loadGeneration(current.value)
  const next = yield* Graph.build([...combined.values()], generation.ontology, {
    previous: { generation, records }, retired: retirements,
  })
  yield* Graph.activate(next.id, current.value)
})).pipe(Command.withDescription("Import X bookmarks and extract pending bookmarks with text"))

const streamCommand = Command.make("stream", {}, () => stream).pipe(Command.withDescription("Send one JSON capability request { name, input, generation? } per line. Returns one JSON outcome { _tag: Ok, value } or { _tag: Err, tag, error } per line."))

export const exo = Command.make("exo").pipe(Command.withDescription("Source observations, versioned ontology mapping and evidence-backed knowledge graphs"),
  Command.withSubcommands([streamCommand, extractCommand, mapCommand, rebalanceCommand, ingestCommand, ontologyCommand, activateCommand, embedCommand, bookmarksCommand,
    ...READ_COMMANDS.filter(name => name !== "ontology").map(name => Command.make(name).pipe(Command.withDescription(READ_USAGE[name])))]))
export const run = (argv: ReadonlyArray<string>) => Effect.gen(function*() {
  yield* Command.runWith(exo, { version: "3.0.0" })(argv)
  const usage = yield* (yield* Models).usage
  if (usage.generations || usage.decisions || usage.embedded) yield* Console.error(JSON.stringify({ usage }))
})

export function prepareRead(generation?: string) {
  return Effect.runPromise(Graph.readGeneration(generation).pipe(Effect.provide(ExoLive)))
}
export function main(argv: string[]) {
  run(argv).pipe(Effect.provide(ExoLive), BunRuntime.runMain)
}
