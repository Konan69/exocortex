import { Database, type Statement } from "bun:sqlite"
import { chmodSync, closeSync, lstatSync, mkdirSync, openSync } from "node:fs"
import { homedir } from "node:os"
import { dirname, isAbsolute, join } from "node:path"

const MAX_FIELD = 8192
const MAX_ROWS = 10000
const BUSY_TIMEOUT_MS = 250
const DEFAULT_PATH = join(homedir(), ".cache", "exo", "mcp-log.sqlite")

export type ToolLog = {
  readonly tool: string
  readonly input: unknown
  readonly ok: boolean
  readonly durationMs: number
  readonly errorTag?: string
  readonly errorMessage?: string
  readonly errorDetail?: unknown
}

type Store = { readonly db: Database; readonly insert: Statement }

const clip = (value: string | undefined): string | null => {
  if (value === undefined) return null
  if (value.length <= MAX_FIELD) return value
  return value.slice(0, MAX_FIELD) + "…"
}

const jsonText = (value: unknown): string | null => {
  if (value === undefined) return null
  const text = JSON.stringify(value)
  return text === undefined ? null : clip(text)
}

const warnOnce = (message: string) => {
  process.stderr.write(`exo mcp log: ${message}\n`)
}

const openStore = (): Store => {
  const setting = process.env.EXO_MCP_LOG?.trim()
  const path = setting !== undefined && setting.length > 0 ? setting : DEFAULT_PATH
  if (!isAbsolute(path)) throw Error("EXO_MCP_LOG must be an absolute path")
  mkdirSync(dirname(path), { recursive: true, mode: 0o700 })
  try {
    const existing = lstatSync(path)
    if (existing.isSymbolicLink() || !existing.isFile() || existing.uid !== process.getuid!()) {
      throw Error("log path must be a regular file owned by the current user")
    }
  } catch (error) {
    if (!(error instanceof Error && "code" in error && error.code === "ENOENT")) throw error
    closeSync(openSync(path, "a", 0o600))
  }
  chmodSync(path, 0o600)
  const db = new Database(path, { create: true })
  db.exec(`PRAGMA busy_timeout = ${BUSY_TIMEOUT_MS}`)
  db.exec("PRAGMA journal_mode = WAL")
  db.exec("PRAGMA synchronous = NORMAL")
  db.exec(`CREATE TABLE IF NOT EXISTS tool_calls (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts_ms INTEGER NOT NULL,
    tool TEXT NOT NULL,
    ok INTEGER NOT NULL,
    duration_ms INTEGER NOT NULL,
    input TEXT,
    error_tag TEXT,
    error_message TEXT,
    error_detail TEXT
  )`)
  db.exec("CREATE VIEW IF NOT EXISTS tool_errors AS SELECT * FROM tool_calls WHERE ok = 0")
  db.exec(`DELETE FROM tool_calls WHERE id <= (SELECT MAX(id) - ${MAX_ROWS} FROM tool_calls)`)
  for (const suffix of ["", "-wal", "-shm"]) {
    try {
      chmodSync(path + suffix, 0o600)
    } catch {
      // WAL/SHM appear only after the first write.
    }
  }
  const insert = db.prepare(`INSERT INTO tool_calls
    (ts_ms, tool, ok, duration_ms, input, error_tag, error_message, error_detail)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?)`)
  return { db, insert }
}

let store: Store | null | undefined

const storeOf = (): Store | null => {
  const setting = process.env.EXO_MCP_LOG?.trim()
  if (setting === undefined || setting.length === 0 || setting.toLowerCase() === "off") return null
  if (store === undefined) {
    try {
      store = openStore()
    } catch (error) {
      warnOnce(`disabled: ${error instanceof Error ? error.message : String(error)}`)
      store = null
    }
  }
  return store
}

const write = (entry: ToolLog) => {
  const current = storeOf()
  if (current === null) return
  try {
    current.insert.run(
      Date.now(),
      entry.tool,
      entry.ok ? 1 : 0,
      entry.durationMs,
      jsonText(entry.input),
      clip(entry.errorTag),
      clip(entry.errorMessage),
      jsonText(entry.errorDetail),
    )
  } catch (error) {
    warnOnce(`write dropped: ${error instanceof Error ? error.message : String(error)}`)
  }
}

export const logToolCall = (entry: ToolLog): void => write(entry)
