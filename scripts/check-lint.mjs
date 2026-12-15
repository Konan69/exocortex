import assert from "node:assert/strict"
import { mkdtempSync, rmSync, writeFileSync } from "node:fs"
import { join } from "node:path"
import { cleanPlant, errorPlants } from "rat-stack/packages/core/test/fixtures/effect-fence-plants.ts"

const cases = {
  "effecttsgo(floating-effect)": errorPlants.floatingEffect,
  "effecttsgo(try-catch-in-effect-gen)": errorPlants.tryCatchInEffectGen,
  "effecttsgo(run-effect-inside-effect)": errorPlants.runEffectInsideEffect,
  "effecttsgo(schema-sync-in-effect)": errorPlants.schemaSyncInEffect,
  "rat-stack-patterns(effect-try-needs-catch)": 'import { Effect } from "effect"; export const read = Effect.tryPromise(() => Promise.resolve(1))',
  "anti-slop-effect(no-manual-tag-comparison)": 'import { Option } from "effect"; export const found = Option.some(1)._tag === "Some"',
  "anti-slop-effect(require-operation-span)": `import { Context, Effect } from "effect"
    export class Report extends Context.Service<Report, { get: () => Effect.Effect<number> }>()("Report", {
      make: Effect.gen(function* () {
        yield* Effect.void
        return { get: () => Effect.succeed(1) }
      })
    }) {}`,
  "anti-slop(no-conditional-empty-object-spread)": "export const row = (tag?: string) => ({ id: 1, ...(tag === undefined ? {} : { tag }) })",
  "anti-slop(require-safety-comment-for-type-assertion)": "export const port = (value: unknown) => value as number",
  clean: cleanPlant,
}

const dir = mkdtempSync("scripts/.check-lint-")
try {
  const files = Object.values(cases).map((source, i) => {
    const path = join(dir, `${i}.ts`)
    writeFileSync(path, source)
    return path
  })
  const result = Bun.spawnSync([process.execPath, "--bun", "effect-tsgo", "oxlint", "--type-aware", "--no-ignore", "-f", "json", ...files])
  assert.equal(result.exitCode, 1, result.stderr.toString())
  const { diagnostics, number_of_files } = JSON.parse(result.stdout.toString())
  assert.equal(number_of_files, files.length)
  for (const [i, code] of Object.keys(cases).entries()) {
    const found = diagnostics.filter(d => d.filename === files[i])
    if (code === "clean") assert.deepEqual(found, [])
    else assert(found.some(d => d.code === code && d.severity === "error"), `Lint missed ${code}`)
  }
} finally {
  rmSync(dir, { recursive: true, force: true })
}
