import { join } from "node:path"

export const projectRoot = Bun.isStandaloneExecutable ? join(process.execPath, "../..") : join(import.meta.dir, "..")
