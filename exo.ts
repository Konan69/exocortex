#!/usr/bin/env bun
import { queries, query } from "./src/query.ts"

const args = process.argv.slice(2)
const command = args[0] as keyof typeof queries
if (args[0] === "stream" && args.length === 1) {
  const { runStream } = await import("./src/stream.ts")
  await runStream()
} else if (Object.hasOwn(queries, command) && !(command === "ontology" && ["draft", "revise"].includes(args[1] ?? ""))) {
  try {
    await query(command, args.slice(1))
  } catch (cause) {
    console.error(cause instanceof Error ? cause.message : String(cause))
    process.exitCode = 1
  }
} else {
  const { main } = await import("./src/cli.ts")
  main(args)
}
