import { projectRoot } from "./root.ts"
import { Config, Context, Effect, Layer, Option, Redacted } from "effect"

const nonEmpty = (name: string) =>
  Config.option(Config.String(name)).pipe(Config.map(Option.flatMap(value => Option.some(value.trim()).pipe(Option.filter(trimmed => trimmed.length > 0)))))

export class Settings extends Context.Service<Settings, {
  readonly helixUrl: string
  /** set when HELIX_URL is given: then exo never starts the local Helix itself */
  readonly helixExternal: boolean
  readonly jevModel: string
  readonly jevConcurrency: number
  readonly writerModel: string
  /** model requests in flight */
  readonly writerConcurrency: number
  /** the repo root: holds helix.toml (the local Helix project) and backup/ */
  readonly root: string
  readonly tenant: Option.Option<string>
  /** readers run without a model key */
  readonly openRouterKey: Option.Option<Redacted.Redacted<string>>
  readonly cfAccount: Option.Option<string>
  readonly bookmarks: {
    readonly jsonl: Option.Option<string>
    readonly labels: Option.Option<string>
    readonly skip: Option.Option<string>
    readonly db: Option.Option<string>
  }
}>()("exo/Settings") {
  static readonly layer = Layer.effect(Settings, Effect.gen(function*() {
    const helixUrl = yield* Config.option(Config.String("HELIX_URL"))
    return Settings.of({
      helixUrl: Option.getOrElse(helixUrl, () => "http://localhost:6972"),
      helixExternal: Option.isSome(helixUrl),
      jevModel: yield* Config.String("EXO_JEV_MODEL").pipe(Config.withDefault("typesafe/jev-1.13")),
      jevConcurrency: yield* Config.Int("EXO_JEV_CONCURRENCY").pipe(Config.withDefault(64)),
      writerModel: yield* Config.String("EXO_MODEL").pipe(Config.withDefault("z-ai/glm-5.3-flash")),
      writerConcurrency: yield* Config.Int("EXO_LLM_CONCURRENCY").pipe(Config.withDefault(32)),
      root: projectRoot,
      tenant: yield* nonEmpty("EXO_TENANT"),
      openRouterKey: Option.map(yield* nonEmpty("OPENROUTER_API_KEY"), Redacted.make),
      cfAccount: yield* nonEmpty("EXO_CF_ACCOUNT_ID"),
      bookmarks: {
        jsonl: yield* nonEmpty("EXO_BOOKMARKS_JSONL"),
        labels: yield* nonEmpty("EXO_BOOKMARKS_LABELS"),
        skip: yield* nonEmpty("EXO_BOOKMARKS_SKIP"),
        db: yield* nonEmpty("EXO_BOOKMARKS_DB"),
      },
    })
  }))
}
