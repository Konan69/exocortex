// Ranking quality of `exo search` against the document and passage sets in fixtures/eval, run through the real CLI.
// Grades are per document (2 about it / answers it, 1 partly useful, unlisted 0), so search runs in its default
// one-hit-per-document view. Prints nDCG@10 (primary), recall@10 of grade-2 documents, MRR, passage accuracy and latency.
//   bun run build && bun scripts/rank-eval.ts <label> [--baseline <label>] [--gold <file>] [-- extra exo search flags]
// Each run is saved to .audit/rank-eval/<label>.json; --baseline prints the per-query change against an earlier run.
import { existsSync } from "node:fs"
import { homedir } from "node:os"
import { isAbsolute, join } from "node:path"
import { BunRuntime, BunServices } from "@effect/platform-bun"
import { Array as Arr, Clock, Config, Console, Effect, FileSystem, Number as Num, Option, Order, Schema } from "effect"
import { ChildProcess, ChildProcessSpawner } from "effect/process"

const ROOT = join(import.meta.dir, "..")
const envFile = join(ROOT, ".env")
if (existsSync(envFile)) process.loadEnvFile(envFile)
const K = 10

const expandPath = (value: string) => {
  const expanded = value === "~" ? homedir() : value.startsWith("~/") ? join(homedir(), value.slice(2)) : value
  return isAbsolute(expanded) ? expanded : join(ROOT, expanded)
}

const Gold = Schema.Struct({
  id: Schema.String,
  query: Schema.String,
  flags: Schema.Array(Schema.String),
  type: Schema.String,
  start: Schema.optional(Schema.Int),
  relevant: Schema.Record(Schema.String, Schema.Number),
})
type Gold = typeof Gold.Type
const Output = Schema.fromJsonString(Schema.Struct({
  generation: Schema.String,
  hits: Schema.Array(Schema.Struct({
    documentId: Schema.String,
    start: Schema.optional(Schema.Int),
    signals: Schema.Struct({
      bm25: Schema.optional(Schema.Struct({ start: Schema.optional(Schema.Int) })),
      vector: Schema.optional(Schema.Struct({ start: Schema.optional(Schema.Int) })),
    }),
  })),
}))
const Excerpt = Schema.fromJsonString(Schema.Struct({ result: Schema.Struct({ start: Schema.Int, content: Schema.String }) }))
const Run = Schema.Struct({
  label: Schema.String,
  generation: Schema.optional(Schema.String),
  at: Schema.String,
  queries: Schema.Array(Schema.Struct({ id: Schema.String, type: Schema.String, ndcg: Schema.Number, recall: Schema.Number, rr: Schema.Number, ms: Schema.Number, ranked: Schema.Array(Schema.String), located: Schema.optional(Schema.Boolean) })),
})
type Run = typeof Run.Type

const dcg = (gains: ReadonlyArray<number>) => gains.reduce((sum, gain, index) => sum + (2 ** gain - 1) / Math.log2(index + 2), 0)
const score = (gold: Gold, ranked: ReadonlyArray<string>) => {
  const grade = (documentId: string) => gold.relevant[documentId] ?? 0
  const ideal = dcg(Arr.sort(Object.values(gold.relevant), Order.flip(Order.Number)).slice(0, K))
  const essential = Object.entries(gold.relevant).filter(([, value]) => value >= 2).map(([id]) => id)
  const first = ranked.findIndex((id) => grade(id) > 0)
  return {
    ndcg: ideal ? dcg(ranked.slice(0, K).map(grade)) / ideal : 0,
    recall: essential.length ? essential.filter((id) => ranked.slice(0, K).includes(id)).length / essential.length : 0,
    rr: first >= 0 && first < K ? 1 / (first + 1) : 0,
  }
}
const mean = (values: ReadonlyArray<number>) => values.length ? Num.sumAll(values) / values.length : 0
const median = (values: ReadonlyArray<number>) => {
  const sorted = Arr.sort(values, Order.Number)
  return sorted.length ? sorted[Math.floor(sorted.length / 2)]! : 0
}

const program = Effect.gen(function*() {
  const fs = yield* FileSystem.FileSystem
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner
  const argv = process.argv.slice(2)
  const split = argv.indexOf("--")
  const own = split >= 0 ? argv.slice(0, split) : argv
  const extra = split >= 0 ? argv.slice(split + 1) : []
  const label = own[0]
  if (!label) return yield* Console.error("usage: bun scripts/rank-eval.ts <label> [--baseline <label>] [-- exo search flags]")
  const baselineAt = own.indexOf("--baseline")
  const baselineLabel = baselineAt >= 0 ? own[baselineAt + 1] : undefined

  const envGold = yield* Config.option(Config.String("EXO_EVAL_GOLD")).pipe(
    Config.map(Option.flatMap(value => Option.some(value.trim()).pipe(Option.filter(trimmed => trimmed.length > 0)))),
  )
  const goldAt = own.indexOf("--gold")
  if (goldAt >= 0 && !own[goldAt + 1]) return yield* Effect.fail(new Error("--gold requires a file path"))
  const files = goldAt >= 0
    ? [own[goldAt + 1]!]
    : [Option.match(envGold, { onNone: () => join(ROOT, "fixtures/eval/gold.jsonl"), onSome: expandPath })]
  const inputs = yield* Effect.forEach(files, file => fs.readFileString(file))
  const lines = inputs.join("\n").split("\n").filter(line => line.trim())
  const golds = yield* Effect.forEach(lines, (line) => Schema.decodeUnknownEffect(Schema.fromJsonString(Gold))(line))
  const scored = golds.filter((gold) => Object.keys(gold.relevant).length > 0)

  const cli = (...args: string[]) => spawner.string(ChildProcess.make(join(ROOT, "dist/exo"), [...args, "--json"], { cwd: ROOT }))
  const runOne = Effect.fnUntraced(function*(gold: Gold) {
    const started = performance.now()
    const stdout = yield* cli("search", gold.query, ...gold.flags, ...extra, "--top", String(K))
    const ms = Math.round(performance.now() - started)
    const { generation, hits } = yield* Schema.decodeUnknownEffect(Output)(stdout)
    const ranked = hits.map(entry => entry.documentId)
    let located = false
    if (gold.start !== undefined) {
      const hit = hits.find(h => gold.relevant[h.documentId] === 2)
      const at = hit?.start ?? hit?.signals.bm25?.start ?? hit?.signals.vector?.start
      if (hit !== undefined && at !== undefined) {
        const excerpt = yield* cli("show", hit.documentId, "--at", String(at), "--generation", generation)
        const { content, start } = (yield* Schema.decodeUnknownEffect(Excerpt)(excerpt)).result
        const offset = gold.start - start
        located = offset >= 0 && content.slice(offset, offset + gold.query.length) === gold.query
      }
    }
    return { id: gold.id, type: gold.type, ...score(gold, ranked), ms, ranked, generation, located }
  })
  const queries = yield* Effect.forEach(scored, runOne, { concurrency: 4 })
  const generation = queries[0]?.generation
  if (!generation || queries.some(q => q.generation !== generation)) return yield* Effect.fail(new Error("Ranking requires one corpus generation"))
  const run: Run = { label, generation, at: new Date(yield* Clock.currentTimeMillis).toISOString(), queries }
  const baseline = baselineLabel
    ? yield* fs.readFileString(join(ROOT, `.audit/rank-eval/${baselineLabel}.json`)).pipe(Effect.flatMap(Schema.decodeUnknownEffect(Schema.fromJsonString(Run))))
    : undefined
  yield* fs.makeDirectory(join(ROOT, ".audit/rank-eval"), { recursive: true })
  yield* fs.writeFileString(join(ROOT, `.audit/rank-eval/${label}.json`), JSON.stringify(run, null, 1))
  const before = new Map((baseline?.queries ?? []).map((row) => [row.id, row]))
  for (const row of queries) {
    const gold = scored.find((entry) => entry.id === row.id)!
    const was = before.get(row.id)
    const delta = was ? ` (${row.ndcg - was.ndcg >= 0 ? "+" : ""}${(row.ndcg - was.ndcg).toFixed(2)})` : ""
    yield* Console.log(`${row.id} ${row.type.padEnd(10)} ndcg ${row.ndcg.toFixed(2)}${delta.padEnd(8)} recall ${row.recall.toFixed(2)}  rr ${row.rr.toFixed(2)}  ${gold.start !== undefined && !row.located ? "MISS" : ""} ${gold.query}`)
  }
  const types = Arr.dedupe(queries.map((row) => row.type))
  yield* Console.log("")
  for (const type of types) {
    const rows = queries.filter((row) => row.type === type)
    const passage = type.startsWith("passage-") ? `  right passage @1 ${rows.filter(r => r.rr === 1 && r.located).length}/${rows.length}  @10 ${rows.filter(r => r.located).length}/${rows.length}` : ""
    yield* Console.log(`${type.padEnd(10)} n=${rows.length}  ndcg ${mean(rows.map((row) => row.ndcg)).toFixed(3)}  recall ${mean(rows.map((row) => row.recall)).toFixed(3)}${passage}`)
  }
  const hits = Num.sumAll(queries.map((row) => row.ranked.length))
  yield* Console.log(`\n${label}: nDCG@${K} ${mean(queries.map((row) => row.ndcg)).toFixed(3)} · recall@${K} ${mean(queries.map((row) => row.recall)).toFixed(3)} · MRR ${mean(queries.map((row) => row.rr)).toFixed(3)}`
    + `${baseline && before.size === queries.length && queries.every(row => before.has(row.id)) ? ` (baseline ${baseline.label}: nDCG ${mean(baseline.queries.map((row) => row.ndcg)).toFixed(3)})` : ""}`)
  yield* Console.log(`retrieval: exo search ${extra.join(" ") || "(hybrid)"}`)
  yield* Console.log(`work: ${queries.length} queries scored (${golds.length - scored.length} with no relevant document skipped), ${hits} documents returned · median ${median(queries.map((row) => row.ms))} ms/query (CLI start included)`)
})

program.pipe(Effect.provide(BunServices.layer), BunRuntime.runMain)
