// The same SDK batches and response schemas serve both the embedded engine and HTTP.
import { basename, dirname } from "node:path"
import { fileURLToPath } from "node:url"
import { Client, g, IndexSpec, parseJson, readBatch, type ReadBatch, type WriteBatch, writeBatch } from "@helix-db/helix-db"
import { Context, Effect, Exit, Layer, Match, Schedule, Schema, Semaphore } from "effect"
import { HttpClient, HttpClientRequest } from "effect/http"
import { ChildProcess, ChildProcessSpawner } from "effect/process"
import { Settings } from "./config.ts"

const describe = (cause: unknown) => cause instanceof Error ? cause.message : String(cause)

export class HelixUnavailable extends Schema.TaggedError<HelixUnavailable, { readonly brand: unique symbol }>()("HelixUnavailable", {
  query: Schema.String, cause: Schema.Defect(),
}) {
  override get message() {
    return `Helix did not answer ${this.query}: ${describe(this.cause)}`
  }
}

export class HelixHttp extends Schema.TaggedError<HelixHttp, { readonly brand: unique symbol }>()("HelixHttp", {
  query: Schema.String, status: Schema.Int, body: Schema.String,
}) {
  override get message() {
    return `Helix answered ${this.query} with HTTP ${this.status}: ${this.body}`
  }
}

export class HelixDecode extends Schema.TaggedError<HelixDecode, { readonly brand: unique symbol }>()("HelixDecode", {
  query: Schema.String, cause: Schema.Defect(),
}) {
  override get message() {
    return `Helix answered ${this.query} with an unreadable response: ${describe(this.cause)}`
  }
}

export class IndexBlocked extends Schema.TaggedError<IndexBlocked, { readonly brand: unique symbol }>()("IndexBlocked", {
  index: Schema.String, status: Schema.String, detail: Schema.String,
}) {
  override get message() {
    return `Helix index ${this.index} is ${this.status}: ${this.detail}`
  }
}

export class HelixStartFailed extends Schema.TaggedError<HelixStartFailed, { readonly brand: unique symbol }>()("HelixStartFailed", {
  url: Schema.String, detail: Schema.String,
}) {
  override get message() {
    return `Helix did not start on ${this.url}: ${this.detail}. Fix: see \`helix logs dev\``
  }
}

export type HelixError = HelixUnavailable | HelixHttp | HelixDecode | IndexBlocked | HelixStartFailed


const INDEXES: ReadonlyArray<readonly [string, IndexSpec]> = [
  ...["KnowledgeHead", "KnowledgeGeneration", "KnowledgeSource", "KnowledgeEntity", "KnowledgeAlias", "KnowledgeClaim"].flatMap(label => [
    [`${label}_key`, IndexSpec.nodeUniqueEquality(label, "key")] as const,
    [`${label}_scope`, IndexSpec.nodeEquality(label, "scope")] as const,
  ]),
  ["knowledge_source_title", IndexSpec.nodeText("KnowledgeSource", "title", "scope")],
  ["knowledge_source_document", IndexSpec.nodeEquality("KnowledgeSource", "documentId")],
  ["knowledge_source_kind", IndexSpec.nodeEquality("KnowledgeSource", "kind")],
  ["knowledge_source_origin", IndexSpec.nodeEquality("KnowledgeSource", "source")],
  ["knowledge_generation_fingerprint", IndexSpec.nodeEquality("KnowledgeGeneration", "fingerprint")],
  ["knowledge_alias_name", IndexSpec.nodeEquality("KnowledgeAlias", "name")],
  ["legacy_source_tenant", IndexSpec.nodeEquality("SourceDocument", "tenant_id")],
]

const IndexReceipts = Schema.Record(Schema.String, Schema.Struct({ kind: Schema.String, operation_id: Schema.optional(Schema.String) }))

/** Helix is one writer: a busy writer answers 409; the server and transport fail transiently. */
const isTransient = Match.type<HelixError>().pipe(Match.tagsExhaustive({
  HelixUnavailable: () => true,
  HelixHttp: ({ status }) => status === 409 || status === 429 || status >= 500,
  HelixDecode: () => false,
  IndexBlocked: () => false,
  HelixStartFailed: () => false,
}))
const successOnly = <A, E>(exit: Exit.Exit<A, E>) => Exit.isSuccess(exit) ? "Infinity" : 0

export class Helix extends Context.Service<Helix, {
  readonly read: <S extends Schema.Top>(
    query: string,
    batch: ReadBatch,
    schema: S,
  ) => Effect.Effect<S["Type"], HelixError, S["DecodingServices"]>
  /** Serialized: one write in flight. `durable: false` acknowledges before the commit reaches object storage. */
  readonly write: (query: string, batch: WriteBatch, options?: { readonly durable?: boolean }) => Effect.Effect<void, HelixError>
  readonly writeReturning: <S extends Schema.Top>(
    query: string,
    batch: WriteBatch,
    schema: S,
  ) => Effect.Effect<S["Type"], HelixError, S["DecodingServices"]>
  /** Posts a body as given to a Helix endpoint and returns the response text: `exo query`, for agents. */
  readonly raw: (path: "/v2/query" | "/v2/cypher" | "/v2/cypher/explain", body: string, options?: { readonly write?: boolean }) => Effect.Effect<string, HelixError>
  /** Creates every index exo relies on and waits until all are active. Run before the first write of a command. */
  readonly ensureIndexes: Effect.Effect<void, HelixError>
}>()("exo/Helix") {
  static readonly layer = Layer.effect(Helix, Effect.gen(function*() {
    const settings = yield* Settings
    const http = yield* HttpClient.HttpClient
    const spawner = yield* ChildProcessSpawner.ChildProcessSpawner
    const writer = yield* Semaphore.make(1)

    const disk = settings.helixUrl.startsWith("file:") ? fileURLToPath(settings.helixUrl) : undefined
    // A writer fences other writers. Search and graph walks open only a reader.
    let reader: Promise<Client> | undefined
    let writable: Promise<Client> | undefined
    yield* Effect.addFinalizer(() => Effect.promise(async () => {
      await reader?.then(client => client.close(), () => undefined)
      await writable?.then(client => client.close(), () => undefined)
    }))
    // A failed open is forgotten, so the next query opens again.
    const open = (connect: Promise<Client>, forget: () => void) => {
      connect.catch(forget)
      return connect
    }
    const local = (path: string, query: string, batch: ReadBatch | WriteBatch, write: boolean) =>
      Effect.tryPromise({
        try: async () => {
          const source = { kind: "disk", root: dirname(path), database: basename(path) } as const
          if (write) writable ??= open(Client.embedded(source), () => { writable = undefined })
          const client = await (writable ?? (reader ??= open(Client.embeddedReader(source), () => { reader = undefined })))
          return new TextDecoder().decode(await client.query(batch.toQueryRequest({ queryName: query })).sendBytes())
        },
        catch: cause => new HelixUnavailable({ query, cause }),
      })

    const reachable = http.get(settings.helixUrl).pipe(
      Effect.timeout("1 second"),
      Effect.as(true),
      Effect.catch(() => Effect.succeed(false)),
    )
    // The local instance is the `dev` instance of the Helix CLI project in helix.toml (disk storage on SeaweedFS). Its
    // containers have restart policy `no`, so they are off after a WSL boot; `helix start` brings them back on the
    // same volume. The CLI can report "not ready" while the server is fine, so readiness is judged by asking Helix.
    const start = Effect.gen(function*() {
      if (settings.helixExternal || (yield* reachable)) return
      yield* Effect.logInfo("Helix is down; running `helix start dev`")
      yield* spawner.exitCode(
        ChildProcess.make("helix", ["start", "dev", "--quiet"], { cwd: settings.root, extendEnv: true, env: { DO_NOT_TRACK: "1" } }),
      ).pipe(Effect.mapError((cause) => new HelixStartFailed({ url: settings.helixUrl, detail: `\`helix start dev\` failed: ${describe(cause)}` })))
      const up = yield* reachable.pipe(
        Effect.repeat({ schedule: Schedule.spaced("500 millis"), until: (ok) => ok }),
        Effect.timeoutOrElse({ duration: "60 seconds", orElse: () => Effect.succeed(false) }),
      )
      if (!up) return yield* new HelixStartFailed({ url: settings.helixUrl, detail: "no answer within 60 s" })
    })
    const ensureUp = yield* Effect.cachedWithTTL(start, successOnly)

    const post = (query: string, body: string, headers: Record<string, string>, path = "/v2/query") =>
      Effect.gen(function*() {
        yield* ensureUp
        const response = yield* http.execute(
          HttpClientRequest.post(`${settings.helixUrl}${path}`).pipe(
            HttpClientRequest.setHeaders({ "content-type": "application/json", ...headers }),
            HttpClientRequest.bodyText(body, "application/json"),
          ),
        ).pipe(Effect.mapError((cause) => new HelixUnavailable({ query, cause })))
        const text = yield* response.text.pipe(Effect.mapError((cause) => new HelixUnavailable({ query, cause })))
        if (response.status >= 300) return yield* new HelixHttp({ query, status: response.status, body: text.slice(0, 300) })
        return text
      }).pipe(Effect.retry({ schedule: Schedule.exponential("600 millis"), times: 8, while: isTransient }))

    const decode = <S extends Schema.Top>(query: string, schema: S) => (text: string) =>
      Effect.try({
        // Parse large text fields natively. Only oversized integers need Helix's lossless decoder.
        try: () => JSON.parse(text, (_, value, context?: { source: string }) =>
          typeof value === "number" && Math.abs(value) > Number.MAX_SAFE_INTEGER && context ? parseJson(context.source) : value),
        catch: (cause) => new HelixDecode({ query, cause }),
      }).pipe(
        Effect.flatMap(value => Schema.decodeUnknownEffect(schema)(value).pipe(Effect.mapError((cause) => new HelixDecode({ query, cause })))),
      )

    const send = (query: string, batch: WriteBatch, durable: boolean) =>
      disk ? local(disk, query, batch, true) : post(query, batch.toQueryJson({ queryName: query }), { "x-helix-await-durable": String(durable) })

    const read = <S extends Schema.Top>(query: string, batch: ReadBatch, schema: S) =>
      (disk ? local(disk, query, batch, false) : post(query, batch.toQueryJson({ queryName: query }), {})).pipe(Effect.flatMap(decode(query, schema)))
    const write = (query: string, batch: WriteBatch, options?: { readonly durable?: boolean }) =>
      writer.withPermits(1)(Effect.asVoid(send(query, batch, options?.durable ?? true)))
    const writeReturning = <S extends Schema.Top>(query: string, batch: WriteBatch, schema: S) =>
      writer.withPermits(1)(send(query, batch, true)).pipe(Effect.flatMap(decode(query, schema)))

    const createIndexes = INDEXES.reduce(
      (batch, [name, spec]) => batch.varAs(name, g().createIndexIfNotExists(spec)),
      writeBatch(),
    ).returning(INDEXES.map(([name]) => name))
    const ensureIndexes = Effect.gen(function*() {
      for (let attempt = 0; ; attempt++) {
        const receipts = yield* writeReturning("ensure_indexes", createIndexes, IndexReceipts)
        const building = Object.entries(receipts).filter(([, receipt]) => receipt.kind !== "already_active").map(([name]) => name)
        if (!building.length) return
        let pending = readBatch()
        const jobs: string[] = []
        for (const name of building) {
          const operation = receipts[name]?.operation_id
          if (operation) { pending = pending.varAs(name, g().getIndexOperation(operation)); jobs.push(name) }
        }
        if (jobs.length) {
          const states = yield* read("index_progress", pending.returning(jobs), Schema.Record(Schema.String, Schema.Struct({ status: Schema.String, message: Schema.optional(Schema.NullOr(Schema.String)), blocker_code: Schema.optional(Schema.String) })))
          for (const [name, state] of Object.entries(states)) if (state.status === "blocked" || state.status === "aborted") return yield* new IndexBlocked({ index: name, status: state.status, detail: state.blocker_code ?? state.message ?? "inspect the index operation" })
        }
        if (attempt % 5 === 0) yield* Effect.logInfo(`waiting for indexes: ${building.join(", ")}`)
        yield* Effect.sleep("3 seconds")
      }
    })

    const raw = (path: "/v2/query" | "/v2/cypher" | "/v2/cypher/explain", body: string, options?: { readonly write?: boolean }) =>
      options?.write ? writer.withPermits(1)(post(`raw ${path}`, body, { "x-helix-await-durable": "true" }, path)) : post(`raw ${path}`, body, {}, path)

    return Helix.of({
      read,
      write,
      writeReturning,
      raw,
      ensureIndexes: yield* Effect.cachedWithTTL(ensureIndexes, successOnly),
    })
  }))
}
