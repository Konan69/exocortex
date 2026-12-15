import { capabilities } from "./capabilities.ts"
import { callCapability } from "./pool.ts"
import { catalogTypes, toolsProxy, type ToolsProxy } from "./surfaces/invoker.ts"

export type Exo = ToolsProxy<typeof capabilities>

export const openExo = (options?: { readonly generation?: string }): Promise<Exo> =>
  Promise.resolve(toolsProxy(capabilities, (name, input) => callCapability(name, input, options?.generation)))

export { capabilities, catalogTypes }
export type { ExoCapabilityName } from "./capabilities.ts"
export { CapabilityCallError } from "./surfaces/invoker.ts"
