import { Effect, Schema } from "effect"
import { type AnyCapability, type CallTool, type ExecuteResult, toolsProxy, toJson } from "./invoker.ts"

export class CodeModeError extends Schema.TaggedError<CodeModeError, { readonly brand: unique symbol }>()("CodeModeError", {
  phase: Schema.Literals(["syntax", "runtime"]),
  message: Schema.String,
  tag: Schema.optional(Schema.String),
  logs: Schema.Array(Schema.String),
  toolCalls: Schema.Array(Schema.String),
}) {}

type Program = (exo: unknown, tools: unknown, console: unknown) => Promise<unknown>

const AsyncFunction: new (...parameters: string[]) => Program = Object.getPrototypeOf(async function() {}).constructor

const Thrown = Schema.Struct({ message: Schema.String, tag: Schema.optional(Schema.String) })

const describe = (thrown: unknown) =>
  Schema.is(Thrown)(thrown) ? { message: thrown.message, tag: thrown.tag } : { message: String(thrown), tag: undefined }

const line = (parts: readonly unknown[]) =>
  parts.map(part => typeof part === "string" ? part : JSON.stringify(part)).join(" ")

export const runCodeMode = Effect.fn("Surfaces.runCodeMode")(function*(code: string, capabilities: readonly AnyCapability[], callTool: CallTool) {
  const logs: string[] = []
  const toolCalls: string[] = []
  const failed = (phase: "syntax" | "runtime", thrown: unknown) =>
    new CodeModeError({ phase, ...describe(thrown), logs: [...logs], toolCalls: [...toolCalls] })
  const tools = toolsProxy(capabilities, (name, input) => {
    toolCalls.push(name)
    return callTool(name, input)
  })
  const capture = (...parts: readonly unknown[]) => { logs.push(line(parts)) }
  const console = Object.freeze({ log: capture, info: capture, debug: capture, warn: capture, error: capture })
  const program = yield* Effect.try({
    try: () => new AsyncFunction("exo", "tools", "console", code),
    catch: thrown => failed("syntax", thrown),
  })
  const value = yield* Effect.tryPromise({
    try: () => program(tools, tools, console),
    catch: thrown => failed("runtime", thrown),
  })
  const result = yield* toJson(value).pipe(
    Effect.mapError(() => failed("runtime", "Return a JSON-safe value from the program")),
  )
  return { result, logs, toolCalls } satisfies typeof ExecuteResult.Type
})
