import * as BunStdio from "@effect/platform-bun/BunStdio"
import { Effect, Layer, Schema } from "effect"
import { McpProtocol, McpServer, Tool, Toolkit } from "effect/ai"
import { wireFailureSchema } from "rat-stack/packages/capability/src/wire-failure.ts"
import { CodeModeError, runCodeMode } from "./code.ts"
import {
  type AnyCapability, type CallTool, catalogSearch, catalogTypes, ExecuteResult, failureSchemaOf, InvokeOutcome, outcomeOf, SearchResult,
} from "./invoker.ts"

const HostFailure = Schema.TaggedStruct("HostFailure", { message: Schema.String })

const capabilityTool = ({ contract }: AnyCapability) =>
  Tool.make(contract.name, {
    description: contract.description,
    parameters: Object.keys(contract.input.fields).length === 0 ? Tool.EmptyParams : Schema.toEncoded(contract.input),
    success: Schema.toEncoded(contract.output),
    failure: Schema.Union([Schema.toEncoded(wireFailureSchema(failureSchemaOf(contract))), HostFailure]),
  })
    .annotate(Tool.Readonly, contract.annotations.readOnly)
    .annotate(Tool.Destructive, contract.annotations.destructive)
    .annotate(Tool.Idempotent, contract.annotations.idempotent)
    .annotate(Tool.OpenWorld, contract.annotations.openWorld)

const executeDescription = (capabilities: readonly AnyCapability[]) => [
  "Run a JavaScript program against Exo's capabilities. The program is the body of an async function with `tools` (alias `exo`) and `console` in scope.",
  "`return` a JSON value to get it back as `result`; `console.log` lines come back in `logs`; every capability call is listed in `toolCalls`.",
  "Each `tools.<name>(input)` validates input against the capability's schema and resolves with its output or rejects with an Error carrying the failure's `_tag`, `tag` and `detail`.",
  "Call `tools.$codemode.search({ query })` or `tools.$codemode.types()` inside the program, or the `catalog` tool, for signatures.",
  "",
  "```ts",
  catalogTypes(capabilities).trimEnd(),
  "```",
].join("\n")

const execute = (capabilities: readonly AnyCapability[]) =>
  Tool.make("execute", {
    description: executeDescription(capabilities),
    parameters: Schema.Struct({ code: Schema.String }),
    success: ExecuteResult,
    failure: Schema.toEncoded(CodeModeError),
  }).annotate(Tool.Readonly, capabilities.every(({ contract }) => contract.annotations.readOnly))
    .annotate(Tool.Destructive, capabilities.some(({ contract }) => contract.annotations.destructive))
    .annotate(Tool.OpenWorld, capabilities.some(({ contract }) => contract.annotations.openWorld))

const catalog = Tool.make("catalog", {
  description: "Without `query`, return the TypeScript declarations of the `tools` object `execute` programs call. With `query`, rank capabilities by intent and return each match's signature; page with `offset: next.offset`.",
  parameters: Schema.Struct({
    query: Schema.optional(Schema.String),
    limit: Schema.optional(Schema.Int.check(Schema.isGreaterThan(0))),
    offset: Schema.optional(Schema.Int.check(Schema.isGreaterThanOrEqualTo(0))),
  }),
  success: Schema.Struct({ declarations: Schema.optional(Schema.String), search: Schema.optional(SearchResult) }),
})
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, true)
  .annotate(Tool.OpenWorld, false)

const encodeCodeModeError = Schema.encodeEffect(CodeModeError)

export const mcpLayer = (capabilities: readonly AnyCapability[], callTool: CallTool, options?: { readonly name?: string; readonly version?: string }) => {
  const direct = Toolkit.make(...capabilities.map(capabilityTool))
  const directHandlers = direct.toLayer(Object.fromEntries(capabilities.map(({ contract: { name } }) => [
    name,
    (parameters: unknown) =>
      Effect.tryPromise({
        try: () => outcomeOf(callTool(name, parameters)),
        catch: thrown => HostFailure.make({ message: thrown instanceof Error ? thrown.message : String(thrown) }),
      }).pipe(
        Effect.flatMap(InvokeOutcome.match({
          Ok: ({ value }) => Effect.succeed(value),
          Err: ({ error }) => Effect.fail(error),
        })),
      ),
  ])))
  const codeMode = Toolkit.make(execute(capabilities), catalog)
  const codeModeHandlers = codeMode.toLayer({
    execute: ({ code }) =>
      runCodeMode(code, capabilities, callTool).pipe(Effect.catchTag("CodeModeError", error => encodeCodeModeError(error).pipe(Effect.orDie, Effect.flatMap(Effect.fail)))),
    catalog: ({ query, limit, offset }) =>
      Effect.succeed(query === undefined
        ? { declarations: catalogTypes(capabilities) }
        : { search: catalogSearch(capabilities, query, limit, offset) }),
  })
  return McpServer.layerStdio({
    name: options?.name ?? "exo",
    version: options?.version ?? "0.0.0",
    protocols: [McpProtocol.v2025_11_25, McpProtocol.v2025_06_18, McpProtocol.v2025_03_26, McpProtocol.v2024_11_05],
    registrations: Layer.mergeAll(
      McpServer.toolkit(direct).pipe(Layer.provide(directHandlers)),
      McpServer.toolkit(codeMode).pipe(Layer.provide(codeModeHandlers)),
    ),
  }).pipe(Layer.provide(BunStdio.layer))
}

export const runMcpServer = (capabilities: readonly AnyCapability[], callTool: CallTool, options?: { readonly name?: string; readonly version?: string }) =>
  Layer.launch(mcpLayer(capabilities, callTool, options))
