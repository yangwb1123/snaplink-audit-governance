import { createHash } from 'node:crypto'
import { constants, closeSync, fstatSync, lstatSync, openSync, readSync, realpathSync, statSync } from 'node:fs'
import { basename, dirname, extname, isAbsolute, relative, resolve, sep } from 'node:path'
import type { Page } from '@playwright/test'
import { fixtureCall } from '../identity'

export interface ManifestFile {
  sha256: string
  bytes: number
}

export interface ProductionManifest {
  schema_version: number
  source_sha256: string
  files: Record<string, ManifestFile>
}

export interface EvidenceEnvironment {
  webOrigin: string
  nativeOrigin: string
  idpOrigin: string
  hostedLoginUrl: string
  distRoot: string
  resultFile: string
}

export interface ResolvedAsset {
  candidate: string
  relativeName: string
  expected: ManifestFile
}

export interface ProductionAsset {
  body: Buffer
  contentType: string
  entry: ManifestFile
}

export const COMMON_EVIDENCE_SCOPES = [
  'openid',
  'profile',
  'audit:policy:read',
  'audit:platform:cross_tenant',
] as const

export const INTEGRITY_EVIDENCE_SCOPES = [...COMMON_EVIDENCE_SCOPES, 'audit:integrity:verify'] as const
export const DIGEST_EVIDENCE_SCOPES = [...COMMON_EVIDENCE_SCOPES, 'audit:export:create'] as const
export const OPERATION_EVIDENCE_SCOPES = [...COMMON_EVIDENCE_SCOPES, 'audit:operation:read'] as const

const loopbackHosts = new Set(['localhost', '127.0.0.1', '[::1]'])
const manifestName = 'web-production-manifest.json'
const contentTypeByExtension: Record<string, string> = {
  '.html': 'text/html',
  '.js': 'text/javascript',
  '.css': 'text/css',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.ico': 'image/x-icon',
  '.woff': 'font/woff',
  '.woff2': 'font/woff2',
}

function configurationError(): Error {
  return new Error('Evidence configuration is invalid')
}

function manifestError(): Error {
  return new Error('Production asset manifest is invalid')
}

function required(env: NodeJS.ProcessEnv, key: string): string {
  const value = env[key]
  if (!value) throw configurationError()
  return value
}

function parseUrl(value: string): URL {
  try {
    return new URL(value)
  } catch {
    throw configurationError()
  }
}

export function requireLoopbackUrl(value: string, originOnly = false): URL {
  const url = parseUrl(value)
  if (url.protocol !== 'http:' && url.protocol !== 'https:') throw configurationError()
  if (!loopbackHosts.has(url.hostname)) throw configurationError()
  if (url.username || url.password || url.search || url.hash) throw configurationError()
  if (originOnly && url.pathname !== '/') throw configurationError()
  return url
}

function validateEvidenceFiles(distRoot: string, resultFile: string): void {
  if (!isAbsolute(distRoot) || !isAbsolute(resultFile)) throw configurationError()
  if (basename(resultFile) !== 'browser-result.json') throw configurationError()
  let dist: ReturnType<typeof statSync>
  try {
    dist = statSync(distRoot)
  } catch {
    throw configurationError()
  }
  if (!dist.isDirectory()) throw configurationError()
  try {
    if (!statSync(dirname(resultFile)).isDirectory()) throw configurationError()
  } catch {
    throw configurationError()
  }
}

export function validateEvidenceEnvironment(env: NodeJS.ProcessEnv = process.env): EvidenceEnvironment {
  const web = requireLoopbackUrl(required(env, 'AUDIT_WEB_URL'), true)
  const native = requireLoopbackUrl(required(env, 'AUDIT_NATIVE_API_URL'), true)
  const idp = requireLoopbackUrl(required(env, 'SNAPLINK_IDP_URL'), true)
  const hosted = requireLoopbackUrl(required(env, 'SNAPLINK_HOSTED_LOGIN_URL'))
  if (hosted.origin !== idp.origin) throw configurationError()
  const distRoot = required(env, 'AUDIT_CURRENT_WEB_DIST')
  const resultFile = required(env, 'AUDIT_EVIDENCE_RESULT_FILE')
  validateEvidenceFiles(distRoot, resultFile)
  return {
    webOrigin: web.origin,
    nativeOrigin: native.origin,
    idpOrigin: idp.origin,
    hostedLoginUrl: hosted.toString(),
    distRoot: resolve(distRoot),
    resultFile: resolve(resultFile),
  }
}

function safeManifestKey(key: string): boolean {
  if (!key || key.startsWith('/') || key.includes('\\') || key.includes('\0')) return false
  const segments = key.split('/')
  return segments.every((segment) => segment !== '' && segment !== '.' && segment !== '..')
}

function safeHash(value: unknown): value is string {
  return typeof value === 'string' && /^[0-9a-f]{64}$/.test(value)
}

function safeSize(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0
}

function readBoundedRegularFile(path: string, limit: number): Buffer {
  if (!constants.O_NOFOLLOW || !constants.O_NONBLOCK || typeof process.getuid !== 'function') {
    throw new Error('File safety capabilities are unavailable')
  }
  if (realpathSync(path) !== path) throw new Error('Unsafe production asset link')
  const fd = openSync(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK)
  try {
    const before = fstatSync(fd)
    if (!before.isFile() || before.nlink !== 1 || before.uid !== process.getuid() || before.size > limit) {
      throw new Error('Unsafe production asset file')
    }
    const scratch = Buffer.allocUnsafe(Math.min(65536, limit + 1))
    const chunks: Buffer[] = []
    let total = 0
    while (true) {
      const count = readSync(fd, scratch, 0, Math.min(scratch.length, limit + 1 - total), null)
      if (count === 0) break
      total += count
      if (total > limit) throw new Error('Production asset exceeds its read budget')
      chunks.push(Buffer.from(scratch.subarray(0, count)))
    }
    const after = fstatSync(fd)
    const linked = lstatSync(path)
    if (total !== before.size || after.size !== before.size || after.dev !== before.dev || after.ino !== before.ino ||
        after.mode !== before.mode || after.nlink !== 1 || after.uid !== before.uid ||
        after.mtimeMs !== before.mtimeMs || after.ctimeMs !== before.ctimeMs ||
        !linked.isFile() || linked.isSymbolicLink() || linked.nlink !== 1 || linked.uid !== before.uid ||
        linked.dev !== before.dev || linked.ino !== before.ino || linked.size !== before.size ||
        linked.mtimeMs !== before.mtimeMs || linked.ctimeMs !== before.ctimeMs || realpathSync(path) !== path) {
      throw new Error('Production asset changed during its read')
    }
    return Buffer.concat(chunks, total)
  } finally {
    closeSync(fd)
  }
}

export function loadProductionManifest(distRoot: string): ProductionManifest {
  let raw: string
  try {
    raw = readBoundedRegularFile(resolve(distRoot, '..', manifestName), 16 * 1024 * 1024).toString('utf8')
  } catch {
    throw manifestError()
  }
  let value: unknown
  try {
    value = JSON.parse(raw)
  } catch {
    throw manifestError()
  }
  if (!value || typeof value !== 'object' || Array.isArray(value)) throw manifestError()
  const record = value as Record<string, unknown>
  if (record.schema_version !== 1 || !safeHash(record.source_sha256)) throw manifestError()
  if (!record.files || typeof record.files !== 'object' || Array.isArray(record.files)) throw manifestError()
  const files: Record<string, ManifestFile> = {}
  for (const [name, entry] of Object.entries(record.files as Record<string, unknown>)) {
    if (!safeManifestKey(name) || !entry || typeof entry !== 'object' || Array.isArray(entry)) {
      throw manifestError()
    }
    const file = entry as Record<string, unknown>
    if (!safeHash(file.sha256) || !safeSize(file.bytes)) throw manifestError()
    files[name] = { sha256: file.sha256, bytes: file.bytes }
  }
  return { schema_version: 1, source_sha256: record.source_sha256, files }
}

export function resolveProductionAsset(root: string, requestPath: string, manifest: ProductionManifest): ResolvedAsset {
  if (!requestPath.startsWith('/')) throw new Error('Unsafe production asset path')
  const rawSegments = requestPath === '/' || requestPath === '/auth/callback'
    ? ['index.html']
    : requestPath.slice(1).split('/')
  if (rawSegments.some((segment) => segment === '')) throw new Error('Unsafe production asset path')
  const decoded: string[] = []
  for (const raw of rawSegments) {
    let segment: string
    try {
      segment = decodeURIComponent(raw)
    } catch {
      throw new Error('Unsafe production asset path')
    }
    if (!segment || segment === '.' || segment === '..' || segment.includes('/') ||
        segment.includes('\\') || segment.includes('\0')) {
      throw new Error('Unsafe production asset path')
    }
    decoded.push(segment)
  }
  const safeRoot = realpathSync(root)
  const candidate = resolve(safeRoot, ...decoded)
  if (candidate !== safeRoot && !candidate.startsWith(safeRoot + sep)) {
    throw new Error('Unsafe production asset path')
  }
  if (realpathSync(candidate) !== candidate) throw new Error('Unsafe production asset link')
  const relativeName = relative(safeRoot, candidate).split(sep).join('/')
  const expected = manifest.files[relativeName]
  if (!expected) throw new Error('Unbound production asset')
  return { candidate, relativeName, expected }
}

export function readProductionAsset(root: string, requestPath: string, manifest: ProductionManifest): ProductionAsset {
  const resolved = resolveProductionAsset(root, requestPath, manifest)
  const leaf = lstatSync(resolved.candidate)
  if (!leaf.isFile() || leaf.isSymbolicLink() || leaf.nlink !== 1) {
    throw new Error('Unsafe production asset file')
  }
  if (leaf.size !== resolved.expected.bytes) throw new Error('Production asset size changed')
  const body = readBoundedRegularFile(resolved.candidate, 64 * 1024 * 1024)
  if (body.length !== resolved.expected.bytes) throw new Error('Production asset size changed')
  if (createHash('sha256').update(body).digest('hex') !== resolved.expected.sha256) {
    throw new Error('Production asset changed')
  }
  return {
    body,
    contentType: contentTypeByExtension[extname(resolved.candidate)] ?? 'application/octet-stream',
    entry: resolved.expected,
  }
}

function validateScopes(scopes: readonly string[]): string[] {
  if (!Array.isArray(scopes) || scopes.length === 0) throw configurationError()
  const unique = [...scopes]
  if (new Set(unique).size !== unique.length) throw configurationError()
  for (const scope of unique) {
    if (typeof scope !== 'string' || !/^[A-Za-z0-9:._-]+$/.test(scope)) throw configurationError()
  }
  if (!unique.includes('openid') || !unique.includes('profile')) throw configurationError()
  return unique
}

export function evidenceRuntimeConfig(environment: EvidenceEnvironment, scopes: readonly string[]): Record<string, string> {
  return {
    auditApiBaseUrl: '/audit-api',
    snaplinkIssuer: environment.idpOrigin,
    snaplinkDiscoveryUrl: '/snaplink-api/.well-known/openid-configuration',
    snaplinkApiBaseUrl: '/snaplink-api',
    snaplinkHostedLoginUrl: environment.hostedLoginUrl,
    snaplinkClientId: 'audit-governance-web',
    snaplinkResource: 'audit-governance',
    snaplinkScope: validateScopes(scopes).join(' '),
    appBasePath: '/',
  }
}

function isSnaplinkProxyPath(method: string, pathname: string): boolean {
  if (method === 'GET') {
    return pathname === '/.well-known/openid-configuration' || pathname === '/.well-known/jwks.json'
  }
  return method === 'POST' && pathname === '/token'
}

async function proxySnaplink(
  route: Parameters<Parameters<Page['route']>[1]>[0],
  environment: EvidenceEnvironment,
  requestUrl: URL,
): Promise<void> {
  const path = requestUrl.pathname.replace(/^\/snaplink-api/, '')
  if (!isSnaplinkProxyPath(route.request().method(), path) || requestUrl.search) {
    throw new Error('Unexpected Snaplink proxy request')
  }
  const target = new URL(environment.idpOrigin)
  target.pathname = path
  if (target.origin !== environment.idpOrigin) throw new Error('Unexpected Snaplink proxy target')
  const response = await route.fetch({ url: target.toString(), maxRedirects: 0, maxRetries: 0, timeout: 5_000 })
  await route.fulfill({ response })
}

export async function serveProductionBuild(page: Page, scopes: readonly string[]): Promise<void> {
  const environment = validateEvidenceEnvironment()
  const root = realpathSync(environment.distRoot)
  const manifest = loadProductionManifest(root)
  const runtimeConfig = evidenceRuntimeConfig(environment, scopes)
  await page.addInitScript((config) => {
    ;(window as unknown as { __AUDIT_GOVERNANCE_CONFIG__: Record<string, string> })
      .__AUDIT_GOVERNANCE_CONFIG__ = config
  }, runtimeConfig)
  const origin = new URL(environment.webOrigin).origin
  await page.route(`${origin}/**`, async (route) => {
    try {
      await fixtureCall(page.request, async () => {
        const request = route.request()
        const from = new URL(request.url())
        if (from.origin !== origin) throw new Error('Unexpected production asset origin')
        if (from.pathname.startsWith('/audit-api/')) {
          await route.fallback()
          return
        }
        if (from.pathname.startsWith('/snaplink-api/')) {
          await proxySnaplink(route, environment, from)
          return
        }
        if (request.method() !== 'GET') throw new Error('Unexpected production asset method')
        const asset = readProductionAsset(root, from.pathname, manifest)
        await route.fulfill({
          status: 200,
          contentType: asset.contentType,
          headers: { 'Cache-Control': 'no-store' },
          body: asset.body,
        })
      })
    } catch {
      try { await route.abort('failed') } catch { /* Never expose asset or callback diagnostics. */ }
    }
  })
}

export function nativeApiTarget(nativeOrigin: string, method: string, requestUrl: URL): string {
  const path = requestUrl.pathname.replace(/^\/audit-api/, '')
  if (!path.startsWith('/api/v1/') || path.includes('\0')) throw new Error('Unexpected native API path')
  if (method === 'POST') {
    if (path !== '/api/v1/integrity/verify') throw new Error('Native API write is not allowed')
  } else if (method !== 'GET') {
    throw new Error('Native API method is not allowed')
  }
  const target = new URL(nativeOrigin)
  target.pathname = path
  target.search = requestUrl.search
  if (target.origin !== new URL(nativeOrigin).origin) throw new Error('Unexpected native API target')
  return target.toString()
}

export async function forwardNativeApi(page: Page): Promise<void> {
  const environment = validateEvidenceEnvironment()
  await page.route('**/audit-api/**', async (route) => {
    try {
      await fixtureCall(page.request, async () => {
        const target = nativeApiTarget(environment.nativeOrigin, route.request().method(), new URL(route.request().url()))
        const response = await route.fetch({ url: target, maxRedirects: 0, maxRetries: 0, timeout: 5_000 })
        await route.fulfill({ response })
      })
    } catch {
      try { await route.abort('failed') } catch { /* Never expose native API request diagnostics. */ }
    }
  })
}
