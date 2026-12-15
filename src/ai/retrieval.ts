import { readFileSync, statSync } from "node:fs"
import { homedir } from "node:os"
import { join } from "node:path"
import { Schema } from "effect"
import { projectRoot } from "../root.ts"

const WorkersAiResult = Schema.Struct({ result: Schema.Struct({ data: Schema.Unknown }) })

export const RETRIEVAL = { model: "@cf/qwen/qwen3-embedding-0.6b", dimensions: 1024 }

const bearer = (token: unknown): token is string => typeof token === "string" && /^[A-Za-z0-9._~+/-]+=*$/.test(token)

function currentToken(home: string) {
  try {
    const legacy = join(home, ".wrangler")
    const root = statSync(legacy, { throwIfNoEntry: false })?.isDirectory() ? legacy : join(home, ".config", ".wrangler")
    const config = Bun.TOML.parse(readFileSync(join(root, "config/default.toml"), "utf8"))
    if (!("oauth_token" in config && bearer(config.oauth_token))) return
    if (!("expiration_time" in config && typeof config.expiration_time === "string")) return
    const expiry = new Date(config.expiration_time)
    if (expiry.getTime() > Date.now() && expiry.toISOString() === config.expiration_time) return config.oauth_token
  } catch {
    return undefined
  }
}

async function wranglerToken(home: string) {
  let credential: unknown
  const proc = Bun.spawn([process.execPath, "--no-env-file", join(projectRoot, "src/ai/wrangler.ts")], {
    cwd: home,
    env: { HOME: home, PATH: process.env.PATH, DO_NOT_TRACK: "1", BUN_BE_BUN: "1" },
    stdout: "ignore",
    stderr: "ignore",
    ipc(message) { credential = message },
  })
  if (await proc.exited || !bearer(credential)) throw new Error("Personal Wrangler OAuth login unavailable")
  return credential
}

export async function retrieve(texts: string[], kind: "queries" | "documents"): Promise<number[][]> {
  const account = process.env.EXO_CF_ACCOUNT_ID
  if (!account) throw new Error("Set EXO_CF_ACCOUNT_ID for Workers AI")
  const home = homedir()
  const token = currentToken(home)
  const request = (credential: string) =>
    fetch(`https://api.cloudflare.com/client/v4/accounts/${account}/ai/run/${RETRIEVAL.model}`, {
      method: "POST",
      redirect: "error",
      headers: { Authorization: "Bearer " + credential, "Content-Type": "application/json" },
      body: JSON.stringify({ [kind]: texts }),
    })
  let response = await request(token ?? (await wranglerToken(home)))
  if (token && (response.status === 401 || response.status === 403)) {
    await response.body?.cancel()
    response = await request(await wranglerToken(home))
  }
  if (!response.ok) throw new Error(`Workers AI HTTP ${response.status}`)
  const body = await response.json()
  const data = Schema.is(WorkersAiResult)(body) ? body.result.data : undefined
  if (
    !Array.isArray(data) ||
    data.length !== texts.length ||
    data.some(v => !Array.isArray(v) || v.length !== RETRIEVAL.dimensions || !v.every(Number.isFinite) || !v.some(Boolean))
  )
    throw new Error("Incomplete Workers AI embeddings")
  return data
}
