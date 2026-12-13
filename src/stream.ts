import * as BunStdio from "@effect/platform-bun/BunStdio"
import * as Effect from "effect/Effect"
import * as Schema from "effect/Schema"
import * as Stdio from "effect/Stdio"
import * as Stream from "effect/Stream"
import * as Struct from "effect/Struct"
import { queries } from "./query.ts"
import { read } from "./pool.ts"

export const stream = Effect.gen(function*() {
  const io = yield* Stdio.Stdio
  const session = {}
  const decode = Schema.decodeUnknownEffect(Schema.fromJsonString(
    Schema.TupleWithRest(Schema.Tuple([Schema.Literals(Struct.keys(queries))]), [Schema.String])
  ))
  yield* io.stdin.pipe(
    Stream.decodeText,
    Stream.splitLines,
    Stream.mapEffect(line => decode(line).pipe(
      Effect.flatMap(([command, ...args]) => Effect.tryPromise({
        try: () => read(command, args, session),
        catch: cause => cause instanceof Error ? cause : new Error(String(cause)),
      })),
      Effect.match({
        onSuccess: output => output + "\n",
        onFailure: error => JSON.stringify({ error: error.message }) + "\n",
      }),
    )),
    Stream.run(io.stdout())
  )
})

export const runStream = () => Effect.runPromise(stream.pipe(Effect.provide(BunStdio.layer)))
