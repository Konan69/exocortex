import { Schema } from "effect"
import { Bookmark, canonicalJSON, digest } from "../src/knowledge.ts"
import { existsSync, readFileSync, renameSync, writeFileSync } from "node:fs"
import { homedir } from "node:os"
import { join } from "node:path"
import { spawnSync } from "node:child_process"
import { TwitterClient } from "@steipete/bird"

const home = homedir()
const read = path => readFileSync(path, "utf8")
const lines = path => read(path).split("\n").filter(Boolean).map(line => JSON.parse(line))
const decode = Schema.decodeUnknownSync(Bookmark)
export const inputHash = post => digest(canonicalJSON(decode(post)))

export function authorThread(id, posts) {
  const byId = new Map(posts.map(p => [p.id, p]))
  let first = byId.get(id)
  if (!first?.authorId) return []
  const chain = new Set([id])
  while (first.inReplyToStatusId && !chain.has(first.inReplyToStatusId)) {
    const parent = byId.get(first.inReplyToStatusId)
    if (parent?.authorId !== first.authorId) break
    chain.add(parent.id)
    first = parent
  }
  const ordered = posts.filter(p => p.authorId === first.authorId && p.conversationId === first.conversationId)
    .sort((a, b) => a.id.length - b.id.length || a.id.localeCompare(b.id))
  for (const post of ordered) if (chain.has(post.inReplyToStatusId)) chain.add(post.id)
  const parent = byId.get(first.inReplyToStatusId)
  return [...(parent && !chain.has(parent.id) ? [parent] : []), ...ordered.filter(p => chain.has(p.id))]
}

export async function assemble(post, thread, { imageText, expand, skipped }) {
  const sections = []
  const saved = thread.find(t => t.id === post.id)
  const add = async (item, role, quoteOf) => {
    const postId = item.id ?? item.url.match(/\/status\/(\d+)/)?.[1]
    if (!postId || skipped.has(postId)) return
    const origin = { postId, quoteOf }
    const label = role + " by @" + item.authorHandle + (item.postedAt ? " · " + item.postedAt : "")
    const url = item.url
    const text = item.text ?? ""
    if (item.id !== post.id || item.article || text.length > post.text.length)
      sections.push({ ...origin, label, url, text })
    const media = item.mediaObjects?.length ? item.mediaObjects : (item.media ?? []).map(url => ({ type: "Media", url }))
    const links = new Set(item.links ?? [])
    for (const match of text.matchAll(/https?:\/\/t\.co\/[a-zA-Z0-9]+/g)) {
      const target = await expand(match[0])
      if (target) links.add(target)
    }
    for (const link of links) {
      const status = link.split("/status/")[1]
      if (status && media.some(m => m.expandedUrl?.endsWith("/status/" + status))) continue
      if (!post.links?.includes(link) && !sections.some(s => s.url === link))
        sections.push({ ...origin, label: "Link from " + label, url: link, text: "" })
    }
    for (const asset of media) {
      const video = asset.videoVariants?.[0]?.url
      const note = await imageText(asset)
      const kind = note.includes(" OCR:") ? asset.type + " (unverified OCR)" : asset.type
      sections.push({ ...origin, label: kind + " from " + label, url: video ?? asset.url,
        text: [video && "Preview: " + asset.url, asset.altText && "Alt text: " + asset.altText, note].filter(Boolean).join("\n") })
    }
    const quote = item.quotedTweet
    if (quote && role !== "Quoted post") await add(quote, "Quoted post", postId)
    else if (!quote && item.quotedStatusId && !skipped.has(item.quotedStatusId))
      sections.push({ postId: item.quotedStatusId, quoteOf: postId, label: "Unavailable quoted post", url: "https://x.com/i/status/" + item.quotedStatusId, text: "" })
  }
  for (const item of thread.length ? thread : [post]) {
    if (item.id === post.id) {
      const merge = (local, live) => {
        const assets = new Map(local?.mediaObjects?.map(m => [m.url, m]))
        for (const m of live?.mediaObjects ?? []) {
          const savedAsset = assets.get(m.url)
          assets.set(m.url, { ...savedAsset, ...m, altText: m.altText ?? savedAsset?.altText })
        }
        return { ...local, ...live, mediaObjects: [...assets.values()] }
      }
      const main = merge(post, saved)
      if (main.quotedTweet) main.quotedTweet = merge(post.quotedTweet, saved?.quotedTweet)
      await add(main, "Saved post")
    } else await add(item, item.authorId === saved?.authorId ? "Thread post" : "Parent post")
  }
  return { id: post.id, input: inputHash(post), sections }
}

async function imageText(asset) {
  const u = new URL(asset.url)
  if (u.origin !== "https://pbs.twimg.com" || asset.altText) return ""
  const response = await fetch(u, { redirect: "error" })
  if (!response.ok || !response.headers.get("content-type")?.startsWith("image/")) return ""
  const result = spawnSync("tesseract", ["stdin", "stdout", "-l", "eng"], {
    input: Buffer.from(await response.arrayBuffer()), env: { PATH: process.env.PATH, OMP_THREAD_LIMIT: "1" }, encoding: "utf8",
  })
  if (result.status !== 0) throw Error("Could not read bookmark image with tesseract")
  return result.stdout.trim() ? "Unverified " + (asset.type === "photo" ? "image" : "preview") + " OCR:\n" + result.stdout.trim() : ""
}

async function expand(url) {
  const response = await fetch(url.replace(/^http:/, "https:"), { redirect: "manual" })
  await response.body?.cancel()
  const link = response.headers.get("location")
  return link && /^https?:\/\//.test(link) ? link : undefined
}

function normalize(t) {
  const authorHandle = t.author.username
  const assets = t._raw?.legacy?.extended_entities?.media ?? []
  return { ...t, authorHandle, url: "https://x.com/" + authorHandle + "/status/" + t.id,
    quotedTweet: t.quotedTweet && normalize(t.quotedTweet),
    postedAt: t.createdAt, quotedStatusId: t._raw?.legacy?.quoted_status_id_str,
    mediaObjects: t.media?.map(m => ({ ...m, altText: assets.find(a => a.media_url_https === m.url)?.ext_alt_text,
      videoVariants: m.videoUrl ? [{ url: m.videoUrl }] : undefined })) }
}

if (import.meta.main) {
  const path = join(home, "<bookmarks.jsonl>")
  const file = path + ".context.jsonl"
  const deletions = join(home, "<tombstones.json>")
  const skipped = new Set(existsSync(deletions) ? JSON.parse(read(deletions)) : [])
  const prior = new Map((existsSync(file) ? lines(file) : []).filter(r => !skipped.has(r.id)).map(r => [r.id, r]))
  let pruned = false
  for (const row of prior.values()) {
    const keep = row.sections.filter(s => !skipped.has(s.postId) && !skipped.has(s.quoteOf))
    if (keep.length !== row.sections.length) {
      row.sections = keep
      delete row.title
      pruned = true
    }
  }
  const save = () => {
    const tmp = file + "." + process.pid
    writeFileSync(tmp, [...prior.values()].map(r => JSON.stringify(r)).join("\n") + "\n", { mode: 0o600 })
    renameSync(tmp, file)
  }
  if (pruned) save()
  const fresh = lines(path).filter(post => !skipped.has(post.id) && prior.get(post.id)?.input !== inputHash(post))
  if (!fresh.length) process.exit(0)
  const credentials = read(join(home, "<x-cookies>")).split("\n")
  const cookie = key => credentials.find(line => line.startsWith(key + "="))?.slice(key.length + 1).trim()
  const client = new TwitterClient({ cookies: { authToken: cookie("auth_token"), ct0: cookie("ct0") } })
  for (const post of fresh) {
    const posts = new Map()
    const pages = new Set([post.id])
    let thread = []
    for (const id of pages) {
      const result = await client.getThread(id, { includeRaw: true })
      if (!result.success) throw Error("X thread lookup failed for " + id)
      for (const item of result.tweets) if (!skipped.has(item.id)) posts.set(item.id, item)
      thread = authorThread(post.id, [...posts.values()])
      const start = thread[0], end = thread.at(-1)
      if (start?.inReplyToStatusId && start.authorId === posts.get(post.id).authorId && !skipped.has(start.inReplyToStatusId))
        pages.add(start.inReplyToStatusId)
      if (end && end.replyCount) pages.add(end.id)
    }
    const items = thread.map(normalize)
    const saved = items.find(t => t.id === post.id)
    if (saved?.quotedTweet && /^https?:\/\/t\.co\/\w+$/.test(saved.quotedTweet.text) && !skipped.has(saved.quotedTweet.id)) {
      const quoted = await client.getTweet(saved.quotedTweet.id, { includeRaw: true })
      if (quoted.success) saved.quotedTweet = normalize(quoted.tweet)
    }
    prior.set(post.id, await assemble(post, items, { imageText, expand, skipped }))
    save()
  }
}
