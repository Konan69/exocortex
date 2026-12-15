import { matchesEvidence, sectionText } from "./source-text.ts"
import { stemmer } from "stemmer"
import { createHash, randomUUID } from "node:crypto"
import { existsSync, mkdirSync, mkdtempSync, readFileSync, readlinkSync, renameSync, symlinkSync, unlinkSync, writeFileSync } from "node:fs"
import { basename, join } from "node:path"
import { fileURLToPath } from "node:url"
import { projectRoot } from "./root.ts"
import type { Generation } from "./graph.ts"
import { defined, type Evidence, type GenerationRecord, type Source } from "./knowledge.ts"

export type Mention = { key: string; local: string; documentId: string; name: string; aliases: readonly string[]; start: number }
export type Entity = { mentions?: readonly Mention[]; entityId: string; name: string; type: string; aliases: readonly string[]; documents: readonly string[] }
export type Fact = {
  id: string
  documentId: string
  subject: string
  relation: string
  object: string | null
  value: string | null
  statement: string
  evidence: readonly [Evidence, ...Evidence[]]
  qualifiers: readonly string[]
}
type Offset = [number, number]

export type Document = Omit<Source, "content" | "bookmarkContext"> & {
  contextHash?: string
  contextLength?: number
  sourceHash: string
  pending: boolean
  length: number
  titleLength: number
  record: Offset
  entities: number[]
  claims: number[]
}
export type Node = Entity & { claims: number[] }
export const hash = (text: string) => createHash("sha256").update(text).digest("hex")
export const canonical = (name: string) => name.normalize("NFC").trim().toLowerCase()
export const words = (text: string) => canonical(text).match(/[\p{L}\p{N}\p{M}]+/gu) ?? []
export const rootWord = (word: string) => (/^[a-z]+$/.test(word) ? stemmer(word) : word)
export const categoryKey = (category: string) =>
  category
    .normalize("NFKD")
    .replace(/\p{M}/gu, "")
    .toLowerCase()
    .trim()
    .replace(/[’'`]/g, "")
    .replace(/\b(ltd|limited|inc|llc|plc|gmbh|corp|corporation|co)\b\.?/g, "")
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-+|-+$/g, "")

const page = (key: string) => createHash("sha256").update(key).digest()[0]!

export const indexRoot = (url: string, tenant: string) =>
  join(url.startsWith("file:") ? fileURLToPath(url) : join(projectRoot, ".exo", hash(url)), ".exo", hash(tenant))
const generationLink = (root: string, generation?: string) => join(root, generation ? hash(generation) : "active")

export function published(root: string, generation?: string) {
  const link = generationLink(root, generation)
  return existsSync(link) ? join(root, readlinkSync(link)) : undefined
}

export function publish(root: string, directory: string, generation?: string) {
  const tmp = join(root, randomUUID())
  symlinkSync(basename(directory), tmp)
  renameSync(tmp, generationLink(root, generation))
}

export function invalidate(root: string) {
  const path = generationLink(root)
  if (existsSync(path)) unlinkSync(path)
}

export async function buildIndex(
  root: string,
  generation: Generation,
  records: readonly GenerationRecord[],
  entities: readonly Entity[],
  claims: readonly Fact[]
) {
  if (records.length !== generation.documents || entities.length !== generation.entities || claims.length !== generation.claims)
    throw Error("Incomplete graph projection")
  mkdirSync(root, { recursive: true, mode: 0o700 })
  const directory = mkdtempSync(join(root, "generation-"))
  const file = (name: string) => join(directory, name)
  const save = (name: string, data: unknown) => writeFileSync(file(name), JSON.stringify(data), { mode: 0o600 })
  const pack = Bun.file(file("records")).writer()
  let position = 0
  const store = async (value: unknown): Promise<Offset> => {
    const bytes = Buffer.from(JSON.stringify(value))
    const start = position
    await pack.write(bytes)
    position += bytes.length
    return [start, position]
  }
  const terms = new Map<string, number[]>()
  const positions = new Map<string, number[]>()
  const byForm = new Map<string, number[]>()
  let ordinal = 0
  const addTerms = (text: string, row: number, field: number, offset = 0) => {
    let length = 0
    const counts = new Map<string, { count: number; at: number }>()
    for (const match of text.matchAll(/[\p{L}\p{N}\p{M}]+/gu)) {
      const token = canonical(match[0])
      if (field < 2) {
        let list = byForm.get(token)
        if (!list) {
          const stem = rootWord(token)
          list = positions.get(stem) ?? []
          positions.set(stem, list)
          byForm.set(token, list)
        }
        list.push(ordinal++, match.index)
      }
      const prior = counts.get(token)
      if (prior) prior.count++
      else counts.set(token, { count: 1, at: offset + match.index })
      length++
    }
    for (const [term, { count, at }] of counts) {
      const list = terms.get(term) ?? []
      list.push(field, row, count, at)
      terms.set(term, list)
    }
    return length
  }
  const docs: Document[] = []
  for (const [i, record] of records.entries()) {
    const { content, bookmarkContext, ...source } = record.source
    const supplement = bookmarkContext?.map(sectionText).join("") ?? ""
    if (record.extraction && record.contextHash !== undefined && record.contextHash !== hash(supplement))
      throw Error("Bookmark evidence revision mismatch")
    if (hash(content) !== record.sourceHash) throw Error(`Source checksum failed: ${source.id}`)
    const titleLength = addTerms(source.title, i, 1)
    docs.push(defined({
      ...source,
      titleLength,
      sourceHash: record.sourceHash,
      pending: !record.extraction,
      length: addTerms(content, i, 0),
      contextHash: supplement ? hash(supplement) : undefined,
      contextLength: supplement ? addTerms(supplement, i, 3, content.length) : undefined,
      record: await store(record),
      entities: [],
      claims: [],
    }))
  }
  const byId = new Map(docs.map((doc, i) => [doc.id, i]))
  if (byId.size !== docs.length) throw Error("Duplicate document ID")
  const nodes: Node[] = entities.map(e => ({ ...e, claims: [] }))
  const entityIds = new Map(nodes.map((e, i) => [e.entityId, i]))
  if (entityIds.size !== nodes.length) throw Error("Duplicate entity ID")
  const aliases = new Map<string, number[]>()
  for (const [i, e] of nodes.entries()) {
    for (const mention of e.mentions ?? []) entityIds.set(mention.key, i)
    for (const doc of e.documents) docs[byId.get(doc)!]!.entities.push(i)
    for (const label of new Set([e.name, ...e.aliases].map(canonical))) {
      const list = aliases.get(label) ?? []
      list.push(i)
      aliases.set(label, list)
    }
  }
  const supported = new Set(generation.mappingVerdicts.filter(v => v.verdict === "supported").map(v => v.claimId))
  const factIds = new Map<string, number>()
  const factRows = new Uint32Array(claims.length * 4)
  for (const [i, claim] of claims.entries()) {
    const doc = byId.get(claim.documentId)!
    const record = records[doc]!
    if (
      !supported.has(claim.id) ||
      factIds.has(claim.id) ||
      !claim.evidence.length ||
      !record.extraction ||
      claim.evidence.some(e => (!record.contextHash && e.end > record.source.content.length) || !matchesEvidence(record.source, e))
    )
      throw Error(`Invalid claim or evidence: ${claim.id}`)
    docs[doc]!.claims.push(i)
    factIds.set(claim.id, i)
    for (const id of new Set([claim.subject, claim.object])) {
      if (id === null) continue
      const e = nodes[entityIds.get(id)!]
      if (!e?.documents.includes(claim.documentId)) throw Error(`Unknown endpoint: ${id}`)
      e.claims.push(i)
    }
    const length = addTerms(claim.statement, i, 2)
    factRows.set([...await store(claim), doc, length], i * 4)
  }
  const nodeRows = new Uint32Array(nodes.length * 2)
  for (const [i, e] of nodes.entries()) nodeRows.set(await store(e), i * 2)
  const directoryPages = async <T>(name: string, items: Iterable<[string, T]>) => {
    const pages: Record<string, T>[] = Array.from({ length: 256 }, () => Object.create(null))
    for (const [key, value] of items) pages[page(key)]![key] = value
    const offsets: Offset[] = []
    for (const page of pages) offsets.push(await store(page))
    save(name, offsets)
  }
  save("sources", docs)
  writeFileSync(file("entities"), nodeRows, { mode: 0o600 })
  writeFileSync(file("claims"), factRows, { mode: 0o600 })
  await directoryPages("aliases", aliases)
  await directoryPages("ids", entityIds)
  await directoryPages("claimIds", factIds)
  const postings = Bun.file(file("postings")).writer()
  const dictionary: Record<string, Offset> = Object.create(null)
  let postingOffset = 0
  const append = async (key: string, values: number[]) => {
    const row = new Uint32Array(values)
    await postings.write(new Uint8Array(row.buffer))
    dictionary[key] = [postingOffset, postingOffset + row.length]
    postingOffset += row.length
  }
  for (const [term, list] of terms) await append(term, list)
  for (const [stem, forms] of Map.groupBy(terms.keys(), rootWord)) {
    if (forms.length === 1 && forms[0] === stem) continue
    const merged: number[] = []
    const offsets = new Map<string, number>()
    for (const form of forms) {
      const list = terms.get(form)!
      for (let i = 0; i < list.length; i += 4) {
        const field = list[i]!,
          id = list[i + 1]!,
          frequency = list[i + 2]!,
          start = list[i + 3]!
        const key = field + ":" + id
        const prev = offsets.get(key)
        if (prev === undefined) {
          offsets.set(key, merged.length)
          merged.push(field, id, frequency, start)
        } else {
          merged[prev + 2] = merged[prev + 2]! + frequency
          merged[prev + 3] = Math.min(merged[prev + 3]!, start)
        }
      }
    }
    await append("#" + stem, merged)
  }
  for (const [stem, list] of positions) await append("@" + stem, list)
  await postings.end()
  await directoryPages("terms", Object.entries(dictionary))
  await pack.end()
  const { mappingVerdicts, ontology, resolution, ...counts } = generation
  const resolved = resolution && { proposed: resolution.proposed, accepted: resolution.accepted, held: resolution.held,
    reviewed: resolution.verdicts.length, unreviewed: resolution.proposed - resolution.verdicts.length }
  save("ontology", ontology)
  save("stats", { ...counts, resolution: resolved, ontology: ontology.name, mappingHeld: mappingVerdicts.filter(v => v.verdict !== "supported").length })
  return directory
}

export function openIndex(dir: string) {
  const read = <T>(name: string): T => JSON.parse(readFileSync(join(dir, name), "utf8"))
  const bytes = Bun.mmap(join(dir, "records"), { shared: false })
  const decoder = new TextDecoder()
  const get = <T>([start, end]: Offset): T => JSON.parse(decoder.decode(bytes.subarray(start, end)))
  const docs = read<Document[]>("sources")
  const lookup = <T>(name: string) => {
    const table = read<Offset[]>(name)
    const pages = new Map<number, Record<string, T>>()
    return (key: string) => {
      const i = page(key)
      if (!pages.has(i)) pages.set(i, get(table[i]!))
      const entries = pages.get(i)!
      return Object.hasOwn(entries, key) ? entries[key] : undefined
    }
  }
  const aliases = lookup<number[]>("aliases")
  const ids = lookup<number>("ids")
  const claimId = lookup<number>("claimIds")
  const term = lookup<Offset>("terms")
  const array = (name: string) => {
    const file = join(dir, name)
    return Bun.file(file).size ? new Uint32Array(Bun.mmap(file, { shared: false }).buffer) : new Uint32Array()
  }
  const nodes = array("entities"),
    facts = array("claims")
  const node = (i: number) => get<Node>([nodes[2 * i]!, nodes[2 * i + 1]!])
  const fact = (i: number) => get<Fact>([facts[4 * i]!, facts[4 * i + 1]!])
  const factDoc = (i: number) => facts[4 * i + 2]!
  const factLength = (i: number) => facts[4 * i + 3]!
  const record = (i: number) => {
    const doc = docs[i]!
    const record = get<GenerationRecord>(doc.record)
    if (record.source.id !== doc.id || record.sourceHash !== doc.sourceHash || hash(record.source.content) !== doc.sourceHash)
      throw Error("Original source revision mismatch")
    if (doc.contextHash && hash(record.source.bookmarkContext?.map(sectionText).join("") ?? "") !== doc.contextHash)
      throw Error("Bookmark context revision mismatch")
    return record
  }
  const resolve = (name: string) => {
    const i = /^[a-f0-9]{64}$/.test(name) ? ids(name) : undefined
    return i === undefined ? (aliases(canonical(name)) ?? []) : [i]
  }
  let postings: Uint32Array | undefined
  return { dir, read, get, docs, node, fact, factDoc, factLength, factCount: facts.length / 4, claimId, term, record, resolve, postings: () => postings ??= array("postings") }
}
export type Index = ReturnType<typeof openIndex>
