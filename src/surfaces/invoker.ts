import { Effect, Option, Schema } from "effect"
import { toCatalog, toTypeScript } from "rat-stack/packages/capability/src/catalog-model.ts"
import { searchCatalog } from "rat-stack/packages/capability/src/catalog-search.ts"
import type { AnyCapability, InputOf, NameOf, OutputOf } from "rat-stack/packages/capability/src/contract.ts"
import { invokeFailure } from "rat-stack/packages/capability/src/sandbox-invoke.ts"
import type { InvokeOutcome as RatOutcome } from "rat-stack/packages/capability/src/sandbox-port.ts"
import { invokerFor, SearchResult } from "rat-stack/packages/capability/src/to-code-mode.ts"

export { defineContract, failureSchemaOf } from "rat-stack/packages/capability/src/contract.ts"
export type { AnyCapability, Capability, InputOf, NameOf, OutputOf, RequirementsOf } from "rat-stack/packages/capability/src/contract.ts"
export { implement } from "rat-stack/packages/capability/src/implement.ts"
export { SearchResult } from "rat-stack/packages/capability/src/to-code-mode.ts"

export const InvokeOutcome = Schema.TaggedUnion({
  Ok: { value: Schema.Unknown },
  Err: { tag: Schema.String, error: Schema.Json, message: Schema.optional(Schema.String) },
})
export type InvokeOutcome = typeof InvokeOutcome.Type

export type CallTool = (name: string, input: unknown) => Promise<unknown>

const detailMessage = (tag: string, detail: Schema.Json, message: string | undefined) => {
  if (message !== undefined) return message
  if (Schema.is(Schema.Struct({ message: Schema.String }))(detail)) return detail.message
  return `Capability failed (${tag})`
}

export class CapabilityCallError extends Error {
  override readonly name = "CapabilityCallError"
  constructor(readonly tag: string, readonly detail: Schema.Json, message?: string) {
    super(detailMessage(tag, detail, message))
    if (Schema.is(Schema.Record(Schema.String, Schema.Unknown))(detail)) Object.assign(this, detail)
  }
}

export const settle = InvokeOutcome.match({
  Ok: ({ value }) => value,
  Err: ({ tag, error, message }) => {
    throw new CapabilityCallError(tag, error, message)
  },
})

export const outcomeOf = (call: Promise<unknown>): Promise<InvokeOutcome> =>
  call.then(
    value => InvokeOutcome.cases.Ok.make({ value }),
    thrown => thrown instanceof CapabilityCallError
      ? InvokeOutcome.cases.Err.make({ tag: thrown.tag, error: thrown.detail, message: thrown.message })
      : Promise.reject(thrown),
  )

const AnyJsonText = Schema.fromJsonString(Schema.Unknown)
const JsonText = Schema.fromJsonString(Schema.Json)

export const toJson = (value: unknown) =>
  Schema.encodeUnknownEffect(AnyJsonText)(value === undefined ? null : value).pipe(
    Effect.flatMap(Schema.decodeUnknownEffect(JsonText)),
  )

const fromRat = (result: RatOutcome, describeError?: (detail: Schema.Json) => string | undefined): Effect.Effect<InvokeOutcome> => result.ok
  ? Effect.succeed(InvokeOutcome.cases.Ok.make({ value: result.value }))
  : Schema.decodeUnknownEffect(Schema.Json)(result.error).pipe(
    Effect.orDie,
    Effect.map(error => {
      const tag = Option.fromUndefinedOr(result.diagnostic?.tag).pipe(Option.getOrElse(() => "CapabilityFailure"))
      const described = describeError === undefined ? Option.none<string>() : Option.fromUndefinedOr(describeError(error))
      const message = Option.orElse(described, () => Option.fromUndefinedOr(result.diagnostic?.message))
      return InvokeOutcome.cases.Err.make(
        Option.match(message, { onNone: () => ({ tag, error }), onSome: text => ({ tag, error, message: text }) }),
      )
    }),
  )

export const invokerOf = Effect.fn("Surfaces.invokerOf")(function*<const Caps extends readonly AnyCapability[]>(
  capabilities: Caps,
  describeError?: (detail: Schema.Json) => string | undefined,
) {
  const invoke = yield* invokerFor(capabilities)
  const run = Effect.runPromiseWith(yield* Effect.context<never>())
  const outcome = (name: string, input: unknown) =>
    toJson(input === undefined ? {} : input).pipe(
      Effect.matchEffect({
        onFailure: () => Effect.succeed(invokeFailure("InvalidInput", "Capability input is not JSON")),
        onSuccess: json => invoke(name, json),
      }),
      Effect.flatMap(result => fromRat(result, describeError)),
    )
  const callTool: CallTool = (name, input) => run(outcome(name, input)).then(settle)
  return callTool
})

export type ToolsProxy<Caps extends readonly AnyCapability[]> = {
  readonly [C in Caps[number] as NameOf<C>]: (input: InputOf<C>["Encoded"]) => Promise<OutputOf<C>["Encoded"]>
} & {
  readonly $codemode: {
    readonly search: (input: { readonly query: string; readonly limit?: number; readonly offset?: number }) => Promise<typeof SearchResult.Type>
    readonly types: () => Promise<string>
  }
}

export const catalogTypes = (capabilities: readonly AnyCapability[]): string =>
  toTypeScript(toCatalog(capabilities)) + "declare const exo: typeof tools;\n"

export const catalogSearch = (capabilities: readonly AnyCapability[], query: string, limit = 5, offset = 0): typeof SearchResult.Type => {
  const all = searchCatalog(toCatalog(capabilities), query, Number.MAX_SAFE_INTEGER)
  const matches = all.slice(offset, offset + limit)
  const remaining = Math.max(0, all.length - offset - matches.length)
  return { matches, next: remaining > 0 ? { offset: offset + matches.length } : null, offset, remaining, total: capabilities.length }
}

export const toolsProxy = <const Caps extends readonly AnyCapability[]>(capabilities: Caps, callTool: CallTool): ToolsProxy<Caps> =>
  // SAFETY: the entries are one call per capability contract name plus `$codemode`, exactly the keys ToolsProxy<Caps> maps.
  Object.freeze(Object.fromEntries([
    ...capabilities.map(({ contract: { name } }) => [name, (input: unknown) => callTool(name, input)] as const),
    ["$codemode", Object.freeze({
      search: ({ query, limit, offset }: { readonly query: string; readonly limit?: number; readonly offset?: number }) =>
        Promise.resolve(catalogSearch(capabilities, query, limit, offset)),
      types: () => Promise.resolve(catalogTypes(capabilities)),
    })],
  ])) as ToolsProxy<Caps>
