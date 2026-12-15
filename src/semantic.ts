import { writeFileSync, readFileSync, mkdtempSync } from "node:fs"
import { join } from "node:path"
import { RETRIEVAL } from "./ai/retrieval.ts"
import { hash, published, publish, type Index } from "./read-index.ts"
import { resolve, sourceResult, type Filters } from "./explore.ts"

type Vectors = { model: string; keys: string[]; documents: number; claims: number }
const width = RETRIEVAL.dimensions

function open(directory: string) {
  const info: Vectors = JSON.parse(readFileSync(join(directory, "inputs"), "utf8"))
  const file = join(directory, "values")
  if (
    info.model !== RETRIEVAL.model ||
    info.keys.length !== info.documents + info.claims ||
    Bun.file(file).size !== info.keys.length * width * 4
  )
    throw Error("Incomplete semantic index")
  const vectors = info.keys.length ? new Float32Array(Bun.mmap(file, { shared: false }).buffer) : new Float32Array()
  return { info, vectors }
}

export function coverage(dir: string) {
  const path = published(dir, "vectors")
  if (!path) return null
  const { model, documents, claims } = open(path).info
  return { model, documents, claims }
}

export async function embed(
  index: Index,
  previous: string | undefined,
  notes: Record<string, string>,
  encode: (texts: string[]) => Promise<number[][]>
) {
  const inputs = index.docs.map(d => d.title)
  for (let i = 0; i < index.factCount; i++) {
    const claim = index.fact(i)
    inputs.push([claim.statement, notes[claim.id]].filter(Boolean).join(" "))
  }
  const keys = inputs.map(hash)
  const existing = previous && published(previous, "vectors")
  const old = existing ? open(existing) : undefined
  if (previous === index.dir && old && keys.length === old.info.keys.length && keys.every((k, i) => old.info.keys[i] === k))
    return { embedded: 0 }
  const byKey = new Map(old?.info.keys.map((k, i) => [k, i]))
  const pending = new Map<string, string>()
  keys.forEach((k, i) => {
    if (!byKey.has(k)) pending.set(k, inputs[i]!)
  })
  const values = new Map<string, number[]>()
  const batch = [...pending.entries()]
  for (let i = 0; i < batch.length; i += 16) {
    const page = batch.slice(i, i + 16)
    const encoded = await encode(page.map(([, text]) => text))
    page.forEach(([key], j) => values.set(key, encoded[j]!))
  }
  const dir = mkdtempSync(join(index.dir, "semantic-"))
  const output = Bun.file(join(dir, "values")).writer()
  for (const key of keys) {
    const i = byKey.get(key)
    const vector = i === undefined ? new Float32Array(values.get(key)!) : old!.vectors.subarray(i * width, (i + 1) * width)
    if (vector.length !== width) throw Error("Missing embedding")
    await output.write(new Uint8Array(vector.buffer, vector.byteOffset, vector.byteLength))
  }
  await output.end()
  const info: Vectors = { model: RETRIEVAL.model, documents: index.docs.length, claims: index.factCount, keys }
  writeFileSync(join(dir, "inputs"), JSON.stringify(info), { mode: 0o600 })
  open(dir)
  publish(index.dir, dir, "vectors")
  return { embedded: pending.size, documents: info.documents, claims: info.claims, model: info.model }
}

function dotProducts(values: Float32Array, query: Float32Array, order: number[]) {
  const scores = new Float32Array(values.length / width)
  for (const i of order) {
    let dot = 0
    for (let j = 0, p = i * width; j < width; j += 4, p += 4) {
      dot += query[j]! * values[p]! + query[j + 1]! * values[p + 1]! + query[j + 2]! * values[p + 2]! + query[j + 3]! * values[p + 3]!
    }
    scores[i] = dot
  }
  return scores
}

const opened = new WeakMap<Index, { directory: string; data: ReturnType<typeof open> }>()

function load(index: Index, directory: string) {
  const cached = opened.get(index)
  if (cached?.directory === directory) return cached.data
  const data = open(directory)
  opened.set(index, { directory, data })
  return data
}

export async function semantic(index: Index, request: Promise<number[][]>, scope: Set<string>, filters: Filters, top: number) {
  const directory = published(index.dir, "vectors")
  if (!directory) throw Error("Run exo embed for semantic search on this generation")
  const { vectors, info } = load(index, directory)
  const order: number[] = []
  for (const [i, doc] of index.docs.entries()) {
    if (!scope.has(doc.id)) continue
    if (!filters.relation) order.push(i)
    for (const fact of doc.claims) order.push(info.documents + fact)
  }
  const [q] = await request
  if (!q || info.documents !== index.docs.length || info.claims !== index.factCount) throw Error("Vector coverage mismatch")
  const scores = dotProducts(vectors, Float32Array.from(q), order)
  const endpoints = filters.entity && new Set(resolve(index, filters.entity, scope).map(e => e.entityId))
  order.sort((a, b) => scores[b]! - scores[a]!)
  const seen = new Set<number>()
  const hits = []
  const claims = []
  for (const i of order) {
    const claim = i - info.documents
    const doc = claim < 0 ? i : index.factDoc(claim)
    const fact = claim < 0 ? undefined : index.fact(claim)
    if (filters.relation && fact?.relation !== filters.relation) continue
    if (endpoints && fact && !endpoints.has(fact.subject) && !(fact.object && endpoints.has(fact.object))) continue
    const score = scores[i]!
    if (fact && claims.length < top) claims.push({ ...fact, score })
    if (!seen.has(doc) && hits.length < top) {
      seen.add(doc)
      hits.push({ ...sourceResult(index.docs[doc]!, score), match: fact ? "claim" : "title", claim: fact, start: fact?.evidence[0]!.start })
    }
    if (hits.length === top && claims.length === top) break
  }
  return { entities: [], entityCount: 0, claims, hits }
}
