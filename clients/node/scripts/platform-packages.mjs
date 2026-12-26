#!/usr/bin/env node
// Prepares the npm packages of a release: one package per platform carrying
// that platform's prebuilt binding, and the main package depending on them.
//
//   node scripts/platform-packages.mjs stage <artifacts-dir> <out-dir>
//     <artifacts-dir>/<platform>/agent_supervisor_node_native.node for every
//     platform in PREBUILT_PLATFORMS; writes <out-dir>/<platform>/ packages.
//   node scripts/platform-packages.mjs pin
//     Sets the main package's optionalDependencies to this version of every
//     platform package.
import { copyFileSync, existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import { PREBUILT_PLATFORMS, platformPackageName } from '../native.mjs'

const BINARY = 'agent_supervisor_node_native.node'
const packageDir = resolve(dirname(fileURLToPath(import.meta.url)), '..')
const manifestPath = join(packageDir, 'package.json')
const manifest = JSON.parse(readFileSync(manifestPath, 'utf8'))

function stage(artifactsDir, outDir) {
  const missing = Object.keys(PREBUILT_PLATFORMS).filter((key) => !existsSync(join(artifactsDir, key, BINARY)))
  if (missing.length) throw new Error(`no ${BINARY} for: ${missing.join(', ')}`)
  for (const [key, { os, cpu, libc }] of Object.entries(PREBUILT_PLATFORMS)) {
    const dir = join(outDir, key)
    mkdirSync(dir, { recursive: true })
    copyFileSync(join(artifactsDir, key, BINARY), join(dir, BINARY))
    copyFileSync(join(packageDir, 'LICENSE'), join(dir, 'LICENSE'))
    copyFileSync(join(packageDir, 'NOTICE'), join(dir, 'NOTICE'))
    const platformManifest = {
      name: platformPackageName(key),
      version: manifest.version,
      description: `The ${key} native binding of ${manifest.name}. Install ${manifest.name} instead of this package.`,
      license: manifest.license,
      repository: manifest.repository,
      os: [os],
      cpu: [cpu],
      ...(libc ? { libc: [libc] } : {}),
      main: BINARY,
      files: [BINARY, 'LICENSE', 'NOTICE'],
      publishConfig: { access: 'public' }
    }
    writeFileSync(join(dir, 'package.json'), `${JSON.stringify(platformManifest, null, 2)}\n`)
    writeFileSync(
      join(dir, 'README.md'),
      `# ${platformManifest.name}\n\nThe prebuilt ${key} binding of [\`${manifest.name}\`](https://www.npmjs.com/package/${manifest.name}). ` +
        `npm installs it automatically; depend on \`${manifest.name}\` instead.\n`
    )
    console.log(`staged ${platformManifest.name}@${manifest.version}`)
  }
}

function pin() {
  manifest.optionalDependencies = Object.fromEntries(
    Object.keys(PREBUILT_PLATFORMS).map((key) => [platformPackageName(key), manifest.version])
  )
  writeFileSync(manifestPath, `${JSON.stringify(manifest, null, 2)}\n`)
  console.log(`pinned ${Object.keys(PREBUILT_PLATFORMS).length} platform packages at ${manifest.version}`)
}

const [command, ...args] = process.argv.slice(2)
if (command === 'stage' && args.length === 2) stage(resolve(args[0]), resolve(args[1]))
else if (command === 'pin' && args.length === 0) pin()
else {
  console.error('usage: platform-packages.mjs stage <artifacts-dir> <out-dir> | pin')
  process.exit(2)
}
