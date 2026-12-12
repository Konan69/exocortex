import { closeSync, openSync, lstatSync, mkdirSync, statSync, unlinkSync } from "node:fs"
import { homedir } from "node:os"
import { dirname, join } from "node:path"
import { hash, type Index } from "./read-index.ts"
import { queries, query } from "./query.ts"
import { projectRoot } from "./root.ts"

function endpoint() {
  const dir = join(homedir(), ".cache", "exo")
  mkdirSync(dir, { recursive: true, mode: 0o700 })
  const owner = lstatSync(dir)
  if (!owner.isDirectory() || owner.uid !== process.getuid!() || (owner.mode & 0o077) !== 0) throw Error("Exo needs a private socket directory")
  const { EXO_TENANT, HELIX_URL, EXO_CF_ACCOUNT_ID } = process.env
  const build = statSync(process.execPath).mtimeMs
  return join(dir, hash(JSON.stringify([process.execPath, build, EXO_TENANT, HELIX_URL, EXO_CF_ACCOUNT_ID])).slice(0, 32) + ".sock")
}

export function reader() {
  const session = {}
  const server = Bun.serve({
    unix: endpoint(),
    async fetch(req, server) {
      server.timeout(req, 0)
      idle.refresh()
      try {
        const { command, args, json } = await req.json() as { command: keyof typeof queries; args: string[]; json: boolean }
        if (!Object.hasOwn(queries, command) || typeof command !== "string" || typeof json !== "boolean" ||
            !Array.isArray(args) || !args.every(a => typeof a === "string"))
          throw Error("Invalid read command")
        return new Response(await query(command, args, session, json))
      } catch (cause) {
        return new Response(cause instanceof Error ? cause.message : String(cause), { status: 400 })
      }
    }
  })
  const idle = setTimeout(() => server.stop(), 5 * 60_000)
  process.send!(true)
}

export async function read(command: keyof typeof queries, args: string[], session?: { index?: Index }) {
  if (!Bun.isStandaloneExecutable || !process.env.HELIX_URL?.startsWith("file:"))
    return query(command, args, session, !!session)
  const unix = endpoint()
  const request = () => fetch("http://localhost/", { unix, method: "POST", body: JSON.stringify({ command, args, json: !!session }) })
  const res = await request().catch(async cause => {
    if (cause.code !== "ENOENT" && cause.code !== "ECONNREFUSED") throw cause
    // Serialize only cold starts. flock holds the directory descriptor until close, even across concurrent CLI invocations.
    const fd = openSync(dirname(unix), "r")
    try {
      if (!Bun.spawnSync(["/usr/bin/flock", "-x", "0"], { stdin: fd }).success) throw Error("Cannot coordinate Exo startup")
      try {
        return await request()
      } catch (retry) {
        const code = (retry as NodeJS.ErrnoException).code
        if (code === "ECONNREFUSED" && lstatSync(unix, { throwIfNoEntry: false })?.isSocket()) unlinkSync(unix)
        else if (code !== "ENOENT") throw retry
      }
      const ready = Promise.withResolvers<void>()
      const { HOME, PATH, EXO_TENANT, HELIX_URL, EXO_CF_ACCOUNT_ID, HELIXDB_EMBEDDED_NODE_PACKAGE } = process.env
      const child = Bun.spawn([process.execPath, "reader"], {
        cwd: projectRoot, detached: true, stdin: "ignore", stdout: "ignore", stderr: "ignore",
        env: { HOME, PATH, EXO_TENANT, HELIX_URL, EXO_CF_ACCOUNT_ID, HELIXDB_EMBEDDED_NODE_PACKAGE },
        ipc: () => ready.resolve(),
        onExit: () => ready.reject(Error("Exo reader failed to start"))
      })
      await ready.promise
      child.disconnect()
      child.unref()
      return request()
    } finally {
      closeSync(fd)
    }
  })
  const result = await res.text()
  if (!res.ok) throw Error(result)
  return result
}
