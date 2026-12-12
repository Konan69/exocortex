import { createWranglerAuth } from "@cloudflare/workers-auth/wrangler"

const silent = () => {}
const unavailable = async (): Promise<never> => { throw Error("Interactive login unavailable") }

if (!process.send) throw Error("Requires the Exo retrieval process")
const auth = createWranglerAuth({
  logger: { debug: silent, log: silent, info: silent, warn: silent, error: silent },
  userAgent: "exo",
  prompt: unavailable,
  select: unavailable,
  isNoDefaultValueProvidedError: () => false,
})
auth.setProfile("default")
const token = await auth.getOAuthTokenFromLocalState()
if (token) process.send(token)
process.disconnect?.()
