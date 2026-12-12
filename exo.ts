#!/usr/bin/env bun
import { queries } from "./src/query.ts"
import { read, reader } from "./src/pool.ts"
import { projectRoot } from "./src/root.ts"
import { existsSync } from "node:fs"

const env = projectRoot + "/.env"
if (Bun.isStandaloneExecutable && existsSync(env)) process.loadEnvFile(env)

const args = process.argv.slice(2)
const command = args[0] as keyof typeof queries
if (process.send && args[0] === "reader") {
  reader()
} else if (args[0] === "stream" && args.length === 1) {
  const { runStream } = await import("./src/stream.ts")
  await runStream()
} else if (Object.hasOwn(queries, command) && !(command === "ontology" && ["draft", "revise"].includes(args[1] ?? ""))) {
  try {
    console.log(await read(command, args.slice(1)))
  } catch (cause) {
    console.error(cause instanceof Error ? cause.message : String(cause))
    process.exitCode = 1
  }
} else {
  const { main } = await import("./src/cli.ts")
  main(args)
}
