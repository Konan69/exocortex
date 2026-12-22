import { closeSync, openSync, lstatSync, mkdirSync, statSync, unlinkSync } from "node:fs"
import { homedir } from "node:os"
import { dirname, join } from "node:path"
import { Effect, Logger, Option, Schema } from "effect"
import { wireFailureSchema } from "rat-stack/packages/capability/src/wire-failure.ts"
import { capabilities, readLayer } from "./capabilities.ts"
import { ReadErrorSchema } from "./read/errors.ts"
import { hash } from "./read-index.ts"
import { projectRoot } from "./root.ts"
import { type CallTool, CapabilityCallError, InvokeOutcome, invokerOf, outcomeOf, settle } from "./surfaces/invoker.ts"
import { logToolCall } from "./tool-log.ts"

export const CapabilityRequest = Schema.Struct({ name: Schema.String, input: Schema.Unknown, generation: Schema.optional(Schema.String) })
export type CapabilityRequest = typeof CapabilityRequest.Type

const RequestText = Schema.fromJsonString(CapabilityRequest)
const OutcomeText = Schema.fromJsonString(InvokeOutcome)
const encodeReadError = Schema.encodeUnknownEffect(wireFailureSchema(ReadErrorSchema))

const decodeReadError = Schema.decodeUnknownOption(ReadErrorSchema)
const describeReadError = (detail: Schema.Json) => Option.match(decodeReadError(detail), { onNone: () => undefined, onSome: error => error.message })

const openInvoker = (generation: string | undefined) =>
  invokerOf(capabilities, describeReadError).pipe(
    Effect.provide(readLayer(generation)),
    Effect.provideService(Logger.LogToStderr, true),
    Effect.catch(error =>
      encodeReadError(error).pipe(
        Effect.flatMap(Schema.decodeUnknownEffect(Schema.Json)),
        Effect.orDie,
        Effect.flatMap(detail => Effect.fail(new CapabilityCallError(error._tag, detail, error.message)))
      )
    )
  )

const warm = new Map<string, Promise<CallTool>>()

const invokerAt = (generation: string | undefined) => {
  const key = generation ?? "active"
  const cached = warm.get(key)
  if (cached !== undefined) return cached
  const opened = Effect.runPromise(openInvoker(generation))
  warm.set(key, opened)
  opened.catch(() => warm.delete(key))
  return opened
}

const callLocal = (name: string, input: unknown, generation?: string) => invokerAt(generation).then(call => call(name, input))

function endpoint() {
  const dir = join(homedir(), ".cache", "exo")
  mkdirSync(dir, { recursive: true, mode: 0o700 })
  const owner = lstatSync(dir)
  if (!owner.isDirectory() || owner.uid !== process.getuid!() || (owner.mode & 0o077) !== 0) throw Error("Exo needs a private socket directory")
  const { EXO_TENANT, HELIX_URL, EXO_CF_ACCOUNT_ID } = process.env
  const build = statSync(process.execPath).mtimeMs
  return join(dir, hash(JSON.stringify([process.execPath, build, EXO_TENANT, HELIX_URL, EXO_CF_ACCOUNT_ID])).slice(0, 32) + ".sock")
}

export function reader() {
  const server = Bun.serve({
    unix: endpoint(),
    async fetch(req, server) {
      server.timeout(req, 0)
      idle.refresh()
      try {
        const { name, input, generation } = await Effect.runPromise(Schema.decodeUnknownEffect(RequestText)(await req.text()))
        const outcome = await outcomeOf(callLocal(name, input, generation))
        return new Response(await Effect.runPromise(Schema.encodeEffect(OutcomeText)(outcome)))
      } catch (cause) {
        return new Response(cause instanceof Error ? cause.message : String(cause), { status: 500 })
      }
    },
  })
  const idle = setTimeout(() => server.stop(), 5 * 60_000)
  process.send!(true)
}

const codeOf = (value: unknown) => (typeof value === "object" && value !== null && "code" in value ? value.code : undefined)

let starting: Promise<void> | undefined

async function ensureReader(unix: string) {
  if (starting !== undefined) return starting
  const start = (async () => {
    const fd = openSync(dirname(unix), "r")
    try {
      const lock = Bun.spawn(["/usr/bin/flock", "-x", "0"], { stdin: fd, stdout: "ignore", stderr: "ignore" })
      if ((await lock.exited) !== 0) throw Error("Cannot coordinate Exo startup")
      const alive = await fetch("http://localhost/", { unix, method: "POST", body: "{}" }).then(() => true, (cause: unknown) => {
        const code = codeOf(cause)
        if (code === "ECONNREFUSED" && lstatSync(unix, { throwIfNoEntry: false })?.isSocket()) unlinkSync(unix)
        else if (code !== "ENOENT") throw cause
        return false
      })
      if (alive) return
      const ready = Promise.withResolvers<void>()
      const { HOME, PATH, EXO_TENANT, HELIX_URL, EXO_CF_ACCOUNT_ID, HELIXDB_EMBEDDED_NODE_PACKAGE } = process.env
      const child = Bun.spawn([process.execPath, "reader"], {
        cwd: projectRoot,
        detached: true,
        stdin: "ignore",
        stdout: "ignore",
        stderr: "ignore",
        env: { HOME, PATH, EXO_TENANT, HELIX_URL, EXO_CF_ACCOUNT_ID, HELIXDB_EMBEDDED_NODE_PACKAGE },
        ipc: () => ready.resolve(),
        onExit: () => ready.reject(Error("Exo reader failed to start")),
      })
      await ready.promise
      child.disconnect()
      child.unref()
    } finally {
      closeSync(fd)
    }
  })()
  starting = start
  try {
    await start
  } finally {
    if (starting === start) starting = undefined
  }
}

async function callReader(request: CapabilityRequest) {
  const unix = endpoint()
  const body = await Effect.runPromise(Schema.encodeEffect(RequestText)(request))
  const send = () => fetch("http://localhost/", { unix, method: "POST", body })
  const res = await send().catch(async cause => {
    const code = codeOf(cause)
    if (code !== "ENOENT" && code !== "ECONNREFUSED") throw cause
    await ensureReader(unix)
    return send()
  })
  const text = await res.text()
  if (!res.ok) throw Error(text)
  return settle(await Effect.runPromise(Schema.decodeUnknownEffect(OutcomeText)(text)))
}

export const callCapability = (name: string, input: unknown, generation?: string): Promise<unknown> => {
  const startedAt = Date.now()
  const call = Bun.isStandaloneExecutable && process.env.HELIX_URL?.startsWith("file:")
    ? callReader(generation === undefined ? { name, input } : { name, input, generation })
    : callLocal(name, input, generation)
  return call.then(
    value => {
      logToolCall({ tool: name, input, ok: true, durationMs: Date.now() - startedAt })
      return value
    },
    (error: unknown) => {
      const failure = error instanceof CapabilityCallError
        ? { errorTag: error.tag, errorMessage: error.message, errorDetail: error.detail }
        : { errorMessage: error instanceof Error ? error.message : String(error) }
      logToolCall({ tool: name, input, ok: false, durationMs: Date.now() - startedAt, ...failure })
      throw error
    },
  )
}
