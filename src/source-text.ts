import type { Evidence, Source } from "./knowledge.ts"

type Section = NonNullable<Source["bookmarkContext"]>[number]
export const sectionText = (part: Section) => `\n\n## ${part.label}\n${part.url}\n${part.text}`
export const supplement = (source: Source) => source.bookmarkContext?.map(sectionText).join("") ?? ""

const authored = (part: Section) => /^(Saved|Thread|Parent|Quoted) post by @/.test(part.label)

export function evidenceText(source: Source) {
  return source.content + (source.bookmarkContext ?? []).map(part => {
    const block = sectionText(part)
    return authored(part) ? block : " ".repeat(block.length)
  }).join("")
}

export function sourceBlock(source: Source, at: number) {
  if (at < source.content.length) return { offset: 0, text: source.content }
  let offset = source.content.length
  for (const section of source.bookmarkContext ?? []) {
    const text = sectionText(section)
    if (at < offset + text.length) return { offset, text, section }
    offset += text.length
  }
  throw Error("Offset outside source")
}

export function matchesEvidence(source: Source, e: Evidence) {
  const { offset, text, section } = sourceBlock(source, e.start)
  return (!section || (authored(section) && text.slice(Math.max(e.start - offset, text.length - section.text.length), e.end - offset).trim().length > 0))
    && e.start >= offset && e.end > e.start && e.end <= offset + text.length
    && text.slice(e.start - offset, e.end - offset) === e.quote
}
