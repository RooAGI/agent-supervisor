import { createRequire } from 'node:module'
import { fileURLToPath } from 'node:url'

const require = createRequire(import.meta.url)
let binding

/** The platforms with a prebuilt binding package, keyed by `platformKey()`. */
export const PREBUILT_PLATFORMS = Object.freeze({
  'darwin-arm64': { os: 'darwin', cpu: 'arm64' },
  'darwin-x64': { os: 'darwin', cpu: 'x64' },
  'linux-arm64-gnu': { os: 'linux', cpu: 'arm64', libc: 'glibc' },
  'linux-x64-gnu': { os: 'linux', cpu: 'x64', libc: 'glibc' },
  'win32-x64-msvc': { os: 'win32', cpu: 'x64' }
})

/** The npm package that carries the prebuilt binding for one platform. */
export function platformPackageName(key) {
  return `@rooagi/agent-supervisor-${key}`
}

/** This process's platform, in the form `PREBUILT_PLATFORMS` uses. */
export function platformKey(platform = process.platform, arch = process.arch) {
  if (platform === 'linux') {
    const glibc = process.report?.getReport?.().header?.glibcVersionRuntime
    return `linux-${arch}-${glibc ? 'gnu' : 'musl'}`
  }
  if (platform === 'win32') return `win32-${arch}-msvc`
  return `${platform}-${arch}`
}

/**
 * The embedded binding: a build from this checkout (`npm run build:native`)
 * when there is one, otherwise the prebuilt package npm installed for this
 * platform.
 */
export function nativeBinding() {
  if (binding) return binding
  const failures = []
  try {
    binding = require(fileURLToPath(new URL('./native/agent_supervisor_node_native.node', import.meta.url)))
    return binding
  } catch (cause) {
    failures.push(cause)
  }
  const key = platformKey()
  if (PREBUILT_PLATFORMS[key]) {
    try {
      binding = require(platformPackageName(key))
      return binding
    } catch (cause) {
      failures.push(cause)
    }
  }
  const supported = Object.keys(PREBUILT_PLATFORMS).join(', ')
  const error = new Error(
    PREBUILT_PLATFORMS[key]
      ? `The embedded Agent Supervisor binding for ${key} is not installed. Reinstall @rooagi/agent-supervisor ` +
          `without --no-optional / --omit=optional, or build it from source with \`npm run build:native\`.`
      : `Agent Supervisor has no prebuilt embedded binding for ${key} (prebuilt: ${supported}). ` +
          'Build it from source with `npm run build:native`; the service client works without it.'
  )
  error.cause = new AggregateError(failures, 'binding load attempts')
  throw error
}
