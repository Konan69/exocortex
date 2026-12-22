import * as BunStdio from "@effect/platform-bun/BunStdio"
import { Effect, Layer, Schema } from "effect"
import { McpProtocol, McpServer, Tool, Toolkit } from "effect/ai"
import { wireFailureSchema } from "rat-stack/packages/capability/src/wire-failure.ts"
import {
  type AnyCapability, type CallTool, catalogSearch, catalogTypes, failureSchemaOf, InvokeOutcome, outcomeOf, SearchResult,
} from "./invoker.ts"
import { logToolCall } from "../tool-log.ts"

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

const catalog = Tool.make("catalog", {
  description: "Without `query`, return the TypeScript declarations of Exo's capabilities. With `query`, rank capabilities by intent and return each match's signature; page with `offset: next.offset`.",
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

export const mcpLayer = (
  capabilities: readonly AnyCapability[],
  callTool: CallTool,
  { name = "exo", version = "0.0.0" }: { readonly name?: string; readonly version?: string } = {}
) => {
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
  const discovery = Toolkit.make(catalog)
  const discoveryHandlers = discovery.toLayer({
    catalog: (parameters) => {
      const startedAt = Date.now()
      const { query, limit, offset } = parameters
      return Effect.succeed(query === undefined
        ? { declarations: catalogTypes(capabilities) }
        : { search: catalogSearch(capabilities, query, limit, offset) }).pipe(
          Effect.tap(() => Effect.sync(() => logToolCall({
            tool: "catalog",
            input: parameters,
            ok: true,
            durationMs: Date.now() - startedAt,
          }))),
        )
    },
  })
  return McpServer.layerStdio({
    name,
    version,
    protocols: [McpProtocol.v2025_11_25, McpProtocol.v2025_06_18, McpProtocol.v2025_03_26, McpProtocol.v2024_11_05],
    registrations: Layer.mergeAll(
      McpServer.toolkit(direct).pipe(Layer.provide(directHandlers)),
      McpServer.toolkit(discovery).pipe(Layer.provide(discoveryHandlers)),
    ),
  }).pipe(Layer.provide(BunStdio.layer))
}

export const runMcpServer = (capabilities: readonly AnyCapability[], callTool: CallTool, options?: { readonly name?: string; readonly version?: string }) =>
  Layer.launch(mcpLayer(capabilities, callTool, options))
