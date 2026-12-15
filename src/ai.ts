import { OpenRouterClient, OpenRouterDecisionModel, OpenRouterLanguageModel } from "@effect/ai-openrouter"
import { Config, Context, Effect, Exit, Layer, Option, Predicate, Ref, Schedule, Schema, Semaphore } from "effect"
import { AiError, type Decision, DecisionModel, LanguageModel } from "effect/ai"
import { FetchHttpClient } from "effect/http"
import { retrieve as retrieveVectors } from "./ai/retrieval.ts"
import { Settings } from "./config.ts"

export const Usage = Schema.Struct({
  decisions: Schema.Number, decisionTokens: Schema.Number, decisionCost: Schema.Number, embedded: Schema.Number,
  generations: Schema.Number,
  promptTokens: Schema.Number,
  completionTokens: Schema.Number,
})
export type Usage = typeof Usage.Type
const noUsage: Usage = { generations: 0, promptTokens: 0, completionTokens: 0, decisions: 0, decisionTokens: 0, decisionCost: 0, embedded: 0 }

export class IncompleteGeneration extends Schema.TaggedError<IncompleteGeneration, { readonly brand: unique symbol }>()("IncompleteGeneration", { reason: Schema.String }) {
  override get message() {
    return `The model stopped before finishing: ${this.reason}`
  }
}

const describe = (cause: unknown) => cause instanceof Error ? cause.message : String(cause)

export class ModelCatalogError extends Schema.TaggedError<ModelCatalogError, { readonly brand: unique symbol }>()("ModelCatalogError", {
  model: Schema.String, cause: Schema.Defect(),
}) {
  override get message() {
    return `Cannot load model limits for ${this.model}: ${describe(this.cause)}`
  }
}

export class RetrievalError extends Schema.TaggedError<RetrievalError, { readonly brand: unique symbol }>()("RetrievalError", {
  cause: Schema.Defect(),
}) {
  override get message() {
    return `Workers AI retrieval failed: ${describe(this.cause)}`
  }
}

/** OpenRouter takes ~10 decision requests a second from here before latency climbs; starts are spaced this far apart. */
const DECISION_GAP = "100 millis"
const retryTransient = { schedule: Schedule.exponential("600 millis"), times: 8, while: (error: AiError.AiError) => error.isRetryable }

export class Models extends Context.Service<Models, {
  readonly retrieve: (texts: string[], kind: "queries" | "documents") => Effect.Effect<number[][], RetrievalError>
  /** Answers every decision it can; a refused or invalid decision is an `Unanswered` outcome, not a failure. */
  readonly decide: <Input extends Schema.Top, Decisions extends Record<string, Decision.Any>>(
    definition: Decision.Definition<Input, Decisions>,
    input: Input["Type"],
  ) => Effect.Effect<Decision.Outcomes<Decisions>, AiError.AiError, Input["EncodingServices"]>
  readonly generate: <S extends Schema.Encoder<Record<string, any>, unknown>>(options: {
    readonly name: string
    readonly system: string
    readonly prompt: string
    readonly schema: S
  }) => Effect.Effect<S["Type"], AiError.AiError | IncompleteGeneration | ModelCatalogError, S["DecodingServices"]>
  readonly capacity: Effect.Effect<{ readonly inputBytes: number; readonly outputTokens: number }, ModelCatalogError>
  readonly usage: Effect.Effect<Usage>
}>()("exo/Models") {
  static readonly layer = Layer.effect(Models, Effect.gen(function*() {
    const settings = yield* Settings
    const decisions = yield* DecisionModel.DecisionModel
    const decideSlots = yield* Semaphore.make(settings.jevConcurrency)
    const startGate = yield* Semaphore.make(1)
    const writer = yield* LanguageModel.LanguageModel
    const writeSlots = yield* Semaphore.make(settings.writerConcurrency)
    const usage = yield* Ref.make(noUsage)
    const requireKey = (method: string) =>
      Effect.gen(function*() {
        if (Option.isSome(settings.openRouterKey)) return
        return yield* AiError.make({ module: "exo/Models", method, reason: new AiError.AuthenticationError({ kind: "MissingKey", description: "set OPENROUTER_API_KEY" }) })
      })
    const add = (delta: Partial<Usage>) =>
      Ref.update(usage, (total) => ({ ...total, ...Object.fromEntries(Object.entries(delta).map(([key, value]) => [key, total[key as keyof Usage] + (value ?? 0)])) }))

    const decide = <Input extends Schema.Top, Decisions extends Record<string, Decision.Any>>(
      definition: Decision.Definition<Input, Decisions>,
      input: Input["Type"],
    ) =>
      Effect.gen(function*() {
        yield* requireKey("decide")
        yield* startGate.withPermits(1)(Effect.sleep(DECISION_GAP))
        const response = yield* decisions.decideSettled(definition, { input })
        yield* add({ decisions: 1, decisionTokens: response.usage.inputTokens ?? 0, decisionCost: response.metadata?.openrouter?.cost ?? 0 })
        return response.outcomes
      }).pipe(Effect.retry(retryTransient), decideSlots.withPermits(1))

    const generate = <S extends Schema.Encoder<Record<string, any>, unknown>>(options: {
      readonly name: string
      readonly system: string
      readonly prompt: string
      readonly schema: S
    }) =>
      Effect.gen(function*() {
        yield* requireKey("generate")
        const limits = yield* capacity
        const response = yield* writer.generateObject({
          objectName: options.name,
          schema: options.schema,
          prompt: [{ role: "system", content: options.system }, { role: "user", content: options.prompt }],
        }).pipe(OpenRouterLanguageModel.withConfigOverride({ max_tokens: limits.outputTokens }))
        yield* add({ generations: 1, promptTokens: response.usage.inputTokens.total ?? 0, completionTokens: response.usage.outputTokens.total ?? 0 })
        if (response.finishReason !== "stop") return yield* new IncompleteGeneration({ reason: response.finishReason })
        return response.value
      }).pipe(Effect.retry({ times: 2, while: error => Predicate.isTagged(error, "AiError") && error.isRetryable }), writeSlots.withPermits(1))

    const catalogError = (cause: unknown) => new ModelCatalogError({ model: settings.writerModel, cause })
    const capacity = yield* Effect.cachedWithTTL(Effect.gen(function*() {
      const data = yield* Effect.tryPromise({
        try: async signal => {
          const response = await fetch("https://openrouter.ai/api/v1/models", { signal })
          if (!response.ok) throw new Error(`HTTP ${response.status}`)
          return response.json()
        },
        catch: catalogError,
      })
      const catalog = yield* Schema.decodeUnknownEffect(Schema.Struct({ data: Schema.Array(Schema.Struct({
        id: Schema.String, context_length: Schema.Finite,
        top_provider: Schema.Struct({ max_completion_tokens: Schema.NullOr(Schema.Finite) }),
      })) }))(data).pipe(Effect.mapError(catalogError))
      const model = catalog.data.find(model => model.id === settings.writerModel)
      const output = model?.top_provider.max_completion_tokens
      if (!model || !output || model.context_length <= output) return yield* catalogError("no usable context/output limits in the catalog")
      // A UTF-8 byte is a conservative upper bound for one byte-tokenizer token.
      return { inputBytes: model.context_length - output, outputTokens: output }
    }), exit => Exit.isSuccess(exit) ? "Infinity" : 0)

    const retrieve = Effect.fn("workersAI")(function*(texts: string[], kind: "queries" | "documents") {
      const data = yield* Effect.tryPromise({
        try: () => retrieveVectors(texts, kind),
        catch: cause => new RetrievalError({ cause }),
      })
      yield* add({ embedded: data.length })
      return data
    })

    return Models.of({ decide, generate, retrieve, capacity, usage: Ref.get(usage) })
  }))

  static readonly live = Layer.unwrap(Effect.gen(function*() {
    const settings = yield* Settings
    return Models.layer.pipe(
      Layer.provide([
        OpenRouterDecisionModel.layer({ model: settings.jevModel }),
        // GLM's reasoning cannot be switched off; minimal effort is 0 reasoning tokens and ~2 s for the same answer
        OpenRouterLanguageModel.layer({ model: settings.writerModel, config: { temperature: 0, reasoning: { effort: "minimal" } } }),
      ]),
      Layer.provide([
        OpenRouterClient.layerConfig({ apiKey: Config.succeed(Option.getOrUndefined(settings.openRouterKey)) }),
      ]),
      Layer.provide(FetchHttpClient.layer),
    )
  }))
}
