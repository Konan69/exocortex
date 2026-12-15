import * as BunStdio from "@effect/platform-bun/BunStdio"
import { Effect, Schema, Stdio, Stream } from "effect"
import { CapabilityRequest, callCapability } from "./pool.ts"
import { InvokeOutcome, outcomeOf } from "./surfaces/invoker.ts"

const decodeRequest = Schema.decodeUnknownEffect(Schema.fromJsonString(CapabilityRequest))
const encodeOutcome = Schema.encodeEffect(Schema.fromJsonString(InvokeOutcome))

const failed = (tag: "InvalidRequest" | "HostFailure", message: string) => InvokeOutcome.cases.Err.make({ tag, error: { message } })

const answer = Effect.fnUntraced(function* (line: string) {
  const outcome = yield* decodeRequest(line).pipe(
    Effect.matchEffect({
      onFailure: issue => Effect.succeed(failed("InvalidRequest", issue.message)),
      onSuccess: ({ name, input, generation }) =>
        Effect.tryPromise({
          try: () => outcomeOf(callCapability(name, input, generation)),
          catch: cause => failed("HostFailure", cause instanceof Error ? cause.message : String(cause)),
        }).pipe(Effect.catch(Effect.succeed)),
    })
  )
  const text = yield* encodeOutcome(outcome).pipe(Effect.orDie)
  return text + "\n"
})

export const stream = Effect.gen(function* () {
  const io = yield* Stdio.Stdio
  yield* io.stdin.pipe(Stream.decodeText, Stream.splitLines, Stream.filter(line => line.trim().length > 0), Stream.mapEffect(answer), Stream.run(io.stdout()))
})

export const runStream = () => Effect.runPromise(stream.pipe(Effect.provide(BunStdio.layer)))
