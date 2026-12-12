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
  const decode = Schema.decodeUnknownSync(Schema.fromJsonString(
    Schema.TupleWithRest(Schema.Tuple([Schema.Literals(Struct.keys(queries))]), [Schema.String])
  ))
  yield* io.stdin.pipe(
    Stream.decodeText,
    Stream.splitLines,
    Stream.mapEffect(line => Effect.promise(async () => {
      try {
        const [command, ...args] = decode(line)
        return (await read(command, args, session)) + "\n"
      } catch (cause) {
        return JSON.stringify({ error: cause instanceof Error ? cause.message : String(cause) }) + "\n"
      }
    })),
    Stream.run(io.stdout())
  )
})

export const runStream = () => Effect.runPromise(stream.pipe(Effect.provide(BunStdio.layer)))
