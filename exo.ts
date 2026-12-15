#!/usr/bin/env bun
import { existsSync } from "node:fs"
import { reader } from "./src/pool.ts"
import { projectRoot } from "./src/root.ts"
import { isReadCommand, runReadCommand } from "./src/surfaces/cli.ts"

const env = projectRoot + "/.env"
if (Bun.isStandaloneExecutable && existsSync(env)) process.loadEnvFile(env)

const [command, ...rest] = process.argv.slice(2)
if (process.send && command === "reader") {
  reader()
} else if (command === "stream" && rest.length === 0) {
  const { runStream } = await import("./src/stream.ts")
  await runStream()
} else if (isReadCommand(command) && !(command === "ontology" && ["draft", "revise"].includes(rest[0] ?? ""))) {
  await runReadCommand(command, rest)
} else {
  const { main } = await import("./src/cli.ts")
  main(process.argv.slice(2))
}
