import { Database } from "bun:sqlite"
import { homedir } from "node:os"
import { join } from "node:path"
import { Effect, Option, Schema } from "effect"
import { Settings } from "./config.ts"
import { io } from "./extraction.ts"
import { Bookmark, BookmarkPost, BookmarkSection, canonicalJSON, defined, digest, type Source } from "./knowledge.ts"

export const ARTICLE_TEXT_SECTION = "Article text:\n"

const Links = Schema.Array(Schema.String)
const Enrichment = Schema.Struct({
  id: Schema.String, input: Schema.String, sections: Schema.Array(BookmarkSection),
  category: Schema.optional(Schema.NullOr(Schema.String)), title: Schema.optional(Schema.String),
})
const Label = Schema.Struct({ id: Schema.String, category: Schema.NullOr(Schema.String), signal: Schema.NullOr(Schema.Finite) })
const FtRow = Schema.Struct({
  id: Schema.String,
  links_json: Schema.NullOr(Schema.fromJsonString(Links)),
  quoted_tweet_json: Schema.NullOr(Schema.fromJsonString(BookmarkPost)),
  article_title: Schema.NullOr(Schema.String),
  article_text: Schema.NullOr(Schema.String),
})

const expandHome = (path: string) => {
  if (path === "~") return homedir()
  return path.startsWith("~/") ? join(homedir(), path.slice(2)) : path
}
const resolvePath = (value: Option.Option<string>, fallback: Option.Option<string>) =>
  Option.map(
    Option.orElse(
      Option.flatMap(value, raw => Option.some(raw.trim()).pipe(Option.filter(trimmed => trimmed.length > 0))),
      () => fallback,
    ),
    expandHome,
  )
const byline = ({ authorHandle, authorName }: typeof BookmarkPost.Type) =>
  authorHandle ? `${authorName || authorHandle} (@${authorHandle})` : authorName || "unknown"
const emptyIfMissing = async (path: string) => await Bun.file(path).exists() ? Bun.file(path).text() : ""

export const readBookmarks = Effect.fn("readBookmarks")(function*(options: {
  jsonl: Option.Option<string>; labels: Option.Option<string>; skip: Option.Option<string>; ftdb: Option.Option<string>
}) {
  const settings = yield* Settings
  const sourcePath = yield* Option.match(resolvePath(options.jsonl, settings.bookmarks.jsonl), {
    onNone: () => Effect.fail(new Error("Missing bookmarks JSONL path. Pass [jsonl] or set EXO_BOOKMARKS_JSONL.")),
    onSome: Effect.succeed,
  })
  const labelsPath = resolvePath(options.labels, settings.bookmarks.labels)
  const skipPath = resolvePath(options.skip, settings.bookmarks.skip)
  const dbPath = resolvePath(options.ftdb, settings.bookmarks.db)
  const SOURCE = Schema.fromJsonString(Bookmark)
  const LABEL = Schema.fromJsonString(Label)
  const sourceLines = (yield* io(() => Bun.file(sourcePath).text())).split("\n")
  const labelText = yield* Option.match(labelsPath, {
    onNone: () => Effect.succeed(""),
    onSome: path => io(() => emptyIfMissing(path)),
  })
  const labelLines = labelText.split("\n").filter(line => line.trim())
  const labels = new Map((yield* Schema.decodeUnknownEffect(Schema.Array(LABEL))(labelLines)).map(row => [row.id, row]))
  const tombstones = yield* Option.match(skipPath, {
    onNone: () => Effect.succeed(""),
    onSome: path => io(() => emptyIfMissing(path)),
  })
  const retired = new Set((yield* Schema.decodeUnknownEffect(Schema.fromJsonString(Schema.Array(Schema.String)))(tombstones || "[]")).map(id => `x:${id}`))
  const extras = yield* Option.match(dbPath, {
    onNone: () => Effect.succeed<ReadonlyArray<typeof FtRow.Type>>([]),
    onSome: path => io(async () => {
      if (!(await Bun.file(path).exists())) return []
      using db = new Database(path, { readonly: true })
      return Schema.decodeUnknownSync(Schema.Array(FtRow))(db.query(
        "SELECT id, links_json, quoted_tweet_json, article_title, article_text FROM bookmarks",
      ).all())
    }),
  })
  const byId = new Map(extras.map(row => [row.id, row]))
  const contextPath = sourcePath + ".context.jsonl"
  const contextLines = (yield* io(() => emptyIfMissing(contextPath))).split("\n").filter(Boolean)
  const context = new Map((yield* Schema.decodeUnknownEffect(Schema.Array(Schema.fromJsonString(Enrichment)))(contextLines)).map(r => [r.id, r]))
  const rows = new Map<string, { source: Source; extractable: boolean; enriched: boolean; hasArticleText: boolean; reviewed: boolean; removedQuote: boolean }>()
  let skipped = 0
  for (const [index, line] of sourceLines.entries()) {
    if (!line.trim()) continue
    const post = yield* Schema.decodeUnknownEffect(SOURCE)(line)
    const id = `x:${post.id}`
    if (retired.has(id)) { skipped++; continue }
    const extra = byId.get(post.id)
    const label = labels.get(post.id)
    const originalQuote = post.quotedTweet ?? extra?.quoted_tweet_json
    const quoteId = post.quotedStatusId ?? originalQuote?.id
    const removedQuote = !!quoteId && retired.has("x:" + quoteId)
    const quote = removedQuote ? undefined : originalQuote
    const links = [...new Set([...(post.links ?? []), ...(quote?.links ?? []), ...(extra?.links_json ?? []), ...(quote ? [quote.url] : [])])]
      .filter(url => URL.parse(url)?.hostname !== "t.co")
    const saved = context.get(post.id)
    const input = digest(canonicalJSON(post))
    const supplement = saved?.input === input ? saved : undefined
    const sections = supplement?.sections.filter(s => !retired.has("x:" + s.postId) && !retired.has("x:" + s.quoteOf)) ?? []
    if (!supplement) {
      for (const item of [post, quote]) {
        if (!item) continue
        for (const url of new Set([...(item.media ?? []), ...(item.mediaObjects ?? []).map(m => m.url)])) {
          const media = item.mediaObjects?.find(m => m.url === url)
          sections.push({ postId: item.id ?? quoteId ?? post.id, label: (media?.type ?? "Media") + " from " + byline(item),
            url: media?.videoVariants?.[0]?.url ?? url, text: media?.altText ?? "" })
        }
      }
    }
    const onlyLink = ![post.text, quote?.text].join(" ").replace(/https?:\/\/\S+/g, "").trim() && !extra?.article_text
    const category = supplement?.category !== undefined ? supplement.category : onlyLink ? null : label?.category
    const title = !removedQuote && supplement?.sections.length === sections.length ? supplement.title : undefined
    const articleText = extra?.article_text ?? ""
    const parts = [{ path: sourcePath, locator: `line ${index + 1}`, hash: digest(line) }]
    if (extra && Option.isSome(dbPath)) parts.push({ path: dbPath.value, locator: `bookmarks:${post.id}`, hash: digest(canonicalJSON(extra)) })
    const content = [
      `Author: ${byline(post)}`,
      post.text,
      quote?.text ? `Quoted post by ${byline(quote)}:\n${quote.text}` : "",
      links.length ? `Links:\n${links.join("\n")}` : "",
      extra?.article_title ? `Article: ${extra.article_title}` : "",
      articleText ? ARTICLE_TEXT_SECTION + articleText : "",
    ].filter(Boolean).join("\n\n").toWellFormed()
    rows.set(id, {
      removedQuote, reviewed: onlyLink || supplement?.category !== undefined,
      extractable: !onlyLink,
      enriched: extra !== undefined,
      hasArticleText: Boolean(articleText.trim()),
      source: defined({
        id, kind: "x_bookmark", source: "x", url: post.url.toWellFormed(), content,
        bookmarkContext: sections.length ? sections : undefined,
        title: title ?? `@${post.authorHandle || "unknown"}: ${post.text.trim().replace(/\s+/g, " ").slice(0, 80)}`.toWellFormed(),
        category: category == null ? undefined : category.toWellFormed(),
        salience: label?.signal == null ? undefined : Math.max(0, Math.min(1, label.signal / 3)),
        provenance: { kind: "assembled" as const, parts },
      }),
    })
  }
  return { rows, retired, skipped }
})
