import { createHash, randomUUID } from 'node:crypto'
import {
  linkSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  statSync,
  symlinkSync,
  writeFileSync,
} from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import type { APIRequestContext } from '@playwright/test'
import type { FullConfig, FullResult, Suite, TestCase, TestResult } from '@playwright/test/reporter'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { fixtureCall } from '../identity'
import { passwordProviderRequest } from './identityProduction'
import {
  DIGEST_EVIDENCE_SCOPES,
  INTEGRITY_EVIDENCE_SCOPES,
  OPERATION_EVIDENCE_SCOPES,
  evidenceRuntimeConfig,
  loadProductionManifest,
  nativeApiTarget,
  readProductionAsset,
  validateEvidenceEnvironment,
  type ManifestFile,
  type ProductionManifest,
} from './productionAssets'
import EvidenceReporter, { EXPECTED_EVIDENCE_TOTAL } from './reporter'

const safeFixtureMessage = 'Browser fixture failed; sensitive diagnostics withheld'
const temporaryDirectories: string[] = []

function temporaryDirectory(): string {
  const directory = mkdtempSync(join(tmpdir(), 'audit-evidence-policy-'))
  temporaryDirectories.push(directory)
  return directory
}

function sha256(value: string | Buffer): string {
  return createHash('sha256').update(value).digest('hex')
}

function entry(value: string | Buffer): ManifestFile {
  return { sha256: sha256(value), bytes: Buffer.byteLength(value) }
}

function productionFixture() {
  const base = temporaryDirectory()
  const root = join(base, 'web-production')
  mkdirSync(join(root, 'assets'), { recursive: true })
  const index = '<!doctype html><title>evidence</title>'
  const app = 'console.log("evidence asset")\n'
  writeFileSync(join(root, 'index.html'), index)
  writeFileSync(join(root, 'assets/app.js'), app)
  const files = {
    'index.html': entry(index),
    'assets/app.js': entry(app),
  }
  writeFileSync(join(base, 'web-production-manifest.json'), JSON.stringify({
    schema_version: 1,
    source_sha256: 'a'.repeat(64),
    files,
  }))
  return { base, root, index, app, files }
}

function manifestWith(files: Record<string, ManifestFile>): ProductionManifest {
  return { schema_version: 1, source_sha256: 'a'.repeat(64), files }
}

function evidenceEnvironment(base: string): NodeJS.ProcessEnv {
  const root = join(base, 'web-production')
  const output = join(base, 'evidence-output')
  mkdirSync(root, { recursive: true })
  mkdirSync(output, { recursive: true })
  writeFileSync(join(root, 'index.html'), '<!doctype html>')
  return {
    AUDIT_WEB_URL: 'http://localhost:5178',
    AUDIT_NATIVE_API_URL: 'http://127.0.0.1:28189',
    SNAPLINK_IDP_URL: 'http://localhost:28080',
    SNAPLINK_HOSTED_LOGIN_URL: 'http://localhost:28080/auth/login',
    AUDIT_CURRENT_WEB_DIST: root,
    AUDIT_EVIDENCE_RESULT_FILE: join(output, 'browser-result.json'),
  }
}

function fullResult(status: FullResult['status']): FullResult {
  return { status, startTime: new Date(0), duration: 0 }
}

function fakeTest(id: string, title: string): TestCase {
  return { id, title } as unknown as TestCase
}

function fakeResult(status: TestResult['status'], canary: string): TestResult {
  return {
    status,
    error: { message: canary, stack: canary },
    errors: [{ message: canary, stack: canary }],
    stdout: [canary],
    stderr: [canary],
    attachments: [{ name: canary, contentType: 'text/plain', body: Buffer.from(canary) }],
  } as unknown as TestResult
}

function runReporter(resultFile: string, statuses: TestResult['status'][], canary: string): void {
  const reporter = new EvidenceReporter({ resultFile })
  reporter.onBegin({} as FullConfig, {} as Suite)
  for (let index = 0; index < statuses.length; index += 1) {
    reporter.onTestEnd(fakeTest(`test-${index}`, canary), fakeResult(statuses[index], canary))
  }
  reporter.onEnd(fullResult(statuses.some((status) => status !== 'passed') ? 'failed' : 'passed'))
}

function withResultEnvironment<T>(path: string, operation: () => T): T {
  const previous = process.env.AUDIT_EVIDENCE_RESULT_FILE
  process.env.AUDIT_EVIDENCE_RESULT_FILE = path
  try {
    return operation()
  } finally {
    if (previous === undefined) delete process.env.AUDIT_EVIDENCE_RESULT_FILE
    else process.env.AUDIT_EVIDENCE_RESULT_FILE = previous
  }
}

afterEach(() => {
  for (const directory of temporaryDirectories.splice(0)) {
    rmSync(directory, { recursive: true, force: true })
  }
  vi.restoreAllMocks()
})

describe('production asset policy', () => {
  it('uses bounded descriptor reads for both the manifest and asset body', async () => {
    const fixture = productionFixture()
    const filesystem = await vi.importActual<typeof import('node:fs')>('node:fs')
    const unbounded = vi.fn(() => { throw new Error('Unbounded reads are forbidden') })
    const reads = vi.fn((fd: number, buffer: NodeJS.ArrayBufferView, offset: number, length: number, position: number | null) => {
      expect(length).toBeLessThanOrEqual(65536)
      return filesystem.readSync(fd, buffer, offset, length, position)
    })
    vi.doMock('node:fs', () => ({ ...filesystem, readFileSync: unbounded, readSync: reads }))
    vi.resetModules()
    try {
      const subject = await import('./productionAssets')
      const manifest = subject.loadProductionManifest(fixture.root)
      expect(subject.readProductionAsset(fixture.root, '/assets/app.js', manifest).body.toString()).toBe(fixture.app)
      expect(reads).toHaveBeenCalled()
      expect(unbounded).not.toHaveBeenCalled()
    } finally {
      vi.doUnmock('node:fs')
      vi.resetModules()
    }
  })

  it('rejects foreign-owner descriptor metadata before any payload read', async () => {
    const fixture = productionFixture()
    const filesystem = await vi.importActual<typeof import('node:fs')>('node:fs')
    const reads = vi.fn(filesystem.readFileSync)
    const boundedReads = vi.fn(filesystem.readSync)
    vi.doMock('node:fs', () => ({
      ...filesystem,
      readFileSync: reads,
      readSync: boundedReads,
      fstatSync: (fd: number) => {
        const info = filesystem.fstatSync(fd)
        return Object.assign(Object.create(Object.getPrototypeOf(info)), info, { uid: process.getuid!() + 1 })
      },
    }))
    vi.resetModules()
    try {
      const subject = await import('./productionAssets')
      expect(() => subject.readProductionAsset(fixture.root, '/assets/app.js', manifestWith(fixture.files))).toThrow()
      expect(reads).not.toHaveBeenCalled()
      expect(boundedReads).not.toHaveBeenCalled()
    } finally {
      vi.doUnmock('node:fs')
      vi.resetModules()
    }
  })

  it('serves only manifest-bound regular files with the actual byte size and hash', () => {
    const fixture = productionFixture()
    const manifest = loadProductionManifest(fixture.root)
    expect(readProductionAsset(fixture.root, '/', manifest).body.toString()).toBe(fixture.index)
    expect(readProductionAsset(fixture.root, '/auth/callback', manifest).body.toString()).toBe(fixture.index)
    const asset = readProductionAsset(fixture.root, '/assets/app.js', manifest)
    expect(asset.body.toString()).toBe(fixture.app)
    expect(asset.contentType).toBe('text/javascript')
  })

  it('rejects traversal, encoded separators and unbound paths before reading', () => {
    const fixture = productionFixture()
    const manifest = loadProductionManifest(fixture.root)
    for (const path of ['/../secret', '/%2e%2e/secret', '/assets%2fapp.js', '/assets/./app.js',
      '/assets//app.js', '/assets\\app.js', '/unbound.js']) {
      expect(() => readProductionAsset(fixture.root, path, manifest), path).toThrow()
    }
  })

  it('rejects leaf symlinks, path symlinks, non-regular files and multiply-linked files', () => {
    const fixture = productionFixture()
    const outside = join(fixture.base, 'outside.js')
    writeFileSync(outside, fixture.app)
    symlinkSync(outside, join(fixture.root, 'assets/leaf.js'))
    symlinkSync(join(fixture.root, 'assets'), join(fixture.root, 'linked-assets'))
    mkdirSync(join(fixture.root, 'assets/directory'))
    writeFileSync(join(fixture.root, 'assets/shared.js'), fixture.app)
    linkSync(join(fixture.root, 'assets/shared.js'), join(fixture.root, 'assets/hard.js'))
    const manifest = manifestWith({
      ...fixture.files,
      'assets/leaf.js': entry(fixture.app),
      'linked-assets/app.js': entry(fixture.app),
      'assets/directory': { sha256: sha256(Buffer.alloc(0)), bytes: 0 },
      'assets/hard.js': entry(fixture.app),
    })
    expect(() => readProductionAsset(fixture.root, '/assets/leaf.js', manifest)).toThrow()
    expect(() => readProductionAsset(fixture.root, '/linked-assets/app.js', manifest)).toThrow()
    expect(() => readProductionAsset(fixture.root, '/assets/directory', manifest)).toThrow()
    expect(() => readProductionAsset(fixture.root, '/assets/hard.js', manifest)).toThrow()
  })

  it('rejects hash and manifest-size mismatches', () => {
    const fixture = productionFixture()
    writeFileSync(join(fixture.root, 'assets/bad-hash.js'), 'hash-bound')
    writeFileSync(join(fixture.root, 'assets/bad-size.js'), 'size-bound')
    const manifest = manifestWith({
      ...fixture.files,
      'assets/bad-hash.js': { sha256: sha256('other bytes'), bytes: 10 },
      'assets/bad-size.js': { sha256: sha256('size-bound'), bytes: 11 },
    })
    expect(() => readProductionAsset(fixture.root, '/assets/bad-hash.js', manifest)).toThrow()
    expect(() => readProductionAsset(fixture.root, '/assets/bad-size.js', manifest)).toThrow()
    expect(() => loadProductionManifest(join(fixture.base, 'missing', 'web-production'))).toThrow()
  })
})

describe('native API forwarding policy', () => {
  it('allows read-only GETs and only the exact integrity verification POST', () => {
    const native = 'http://127.0.0.1:28189'
    expect(nativeApiTarget(native, 'GET',
      new URL('http://localhost:5178/audit-api/api/v1/operations/op?tenant_id=platform-local')))
      .toBe('http://127.0.0.1:28189/api/v1/operations/op?tenant_id=platform-local')
    expect(nativeApiTarget(native, 'POST',
      new URL('http://localhost:5178/audit-api/api/v1/integrity/verify?tenant_id=platform-local')))
      .toBe('http://127.0.0.1:28189/api/v1/integrity/verify?tenant_id=platform-local')
  })

  it('rejects every other write, unexpected method and non-v1 path before forwarding', () => {
    const native = 'http://127.0.0.1:28189'
    const cases: Array<[string, string]> = [
      ['POST', 'http://localhost:5178/audit-api/api/v1/events:query'],
      ['PUT', 'http://localhost:5178/audit-api/api/v1/sources/demo'],
      ['PATCH', 'http://localhost:5178/audit-api/api/v1/sources/demo'],
      ['DELETE', 'http://localhost:5178/audit-api/api/v1/sources/demo'],
      ['HEAD', 'http://localhost:5178/audit-api/api/v1/events/event-a'],
      ['GET', 'http://localhost:5178/audit-api/not-v1'],
      ['GET', 'http://localhost:5178/audit-api/api/v1/../secret'],
    ]
    for (const [method, url] of cases) {
      expect(() => nativeApiTarget(native, method, new URL(url)), `${method} ${url}`).toThrow()
    }
  })
})

describe('OAuth fixture policy', () => {
  const oauth = () => new URLSearchParams({
    client_id: 'audit-governance-web',
    redirect_uri: 'http://localhost:5178/auth/callback',
    response_type: 'code',
    scope: INTEGRITY_EVIDENCE_SCOPES.join(' '),
    resource: 'audit-governance',
    state: 'synthetic-state-canary',
    nonce: 'synthetic-nonce-canary',
    code_challenge: 'synthetic-challenge-canary',
    code_challenge_method: 'S256',
  })

  it('forwards the page scope, redirect, resource, state, nonce and challenge unchanged', () => {
    const request = passwordProviderRequest(oauth(), 'admin', 'synthetic-password-canary')
    expect(request.scope).toEqual([...INTEGRITY_EVIDENCE_SCOPES])
    expect(request.scope).not.toContain('audit:export:create')
    expect(request.redirect_uri).toBe('http://localhost:5178/auth/callback')
    expect(request.resource).toEqual(['audit-governance'])
    expect(request.state).toBe('synthetic-state-canary')
    expect(request.nonce).toBe('synthetic-nonce-canary')
    expect(request.code_challenge).toBe('synthetic-challenge-canary')
    expect(request.code_challenge_method).toBe('S256')
    expect(request.response_type).toBe('code')
    expect(request.credential).toEqual({ username: 'admin', password: 'synthetic-password-canary' })
  })

  it('rejects an incomplete authorization request instead of supplying a grant', () => {
    const missing = oauth()
    missing.delete('scope')
    expect(() => passwordProviderRequest(missing, 'admin', 'synthetic-password-canary')).toThrow(safeFixtureMessage)
  })

  it('writes exactly the scenario scope into the production runtime config', () => {
    const environment = validateEvidenceEnvironment(evidenceEnvironment(temporaryDirectory()))
    expect(evidenceRuntimeConfig(environment, INTEGRITY_EVIDENCE_SCOPES).snaplinkScope)
      .toBe(INTEGRITY_EVIDENCE_SCOPES.join(' '))
    expect(evidenceRuntimeConfig(environment, DIGEST_EVIDENCE_SCOPES).snaplinkScope)
      .toBe(DIGEST_EVIDENCE_SCOPES.join(' '))
    expect(evidenceRuntimeConfig(environment, OPERATION_EVIDENCE_SCOPES).snaplinkScope)
      .toBe(OPERATION_EVIDENCE_SCOPES.join(' '))
  })
})

describe('evidence configuration policy', () => {
  it('fails closed for missing values, non-loopback authorities, paths and unsafe result files', () => {
    const base = temporaryDirectory()
    const valid = evidenceEnvironment(base)
    expect(validateEvidenceEnvironment(valid).idpOrigin).toBe('http://localhost:28080')
    for (const key of ['AUDIT_WEB_URL', 'AUDIT_NATIVE_API_URL', 'SNAPLINK_IDP_URL',
      'SNAPLINK_HOSTED_LOGIN_URL', 'AUDIT_CURRENT_WEB_DIST', 'AUDIT_EVIDENCE_RESULT_FILE']) {
      const missing = { ...valid }
      delete missing[key]
      expect(() => validateEvidenceEnvironment(missing), key).toThrow()
    }
    expect(() => validateEvidenceEnvironment({ ...valid, SNAPLINK_IDP_URL: 'http://192.0.2.1:28080' })).toThrow()
    expect(() => validateEvidenceEnvironment({ ...valid, SNAPLINK_IDP_URL: 'http://localhost:28080/path' })).toThrow()
    expect(() => validateEvidenceEnvironment({ ...valid, SNAPLINK_HOSTED_LOGIN_URL: 'http://127.0.0.1:28080/auth/login' })).toThrow()
    expect(() => validateEvidenceEnvironment({ ...valid, AUDIT_WEB_URL: 'http://user:pass@localhost:5178' })).toThrow()
    expect(() => validateEvidenceEnvironment({ ...valid, AUDIT_WEB_URL: 'http://localhost:5178/?x=1' })).toThrow()
    expect(() => validateEvidenceEnvironment({ ...valid, AUDIT_CURRENT_WEB_DIST: 'relative-dist' })).toThrow()
    expect(() => validateEvidenceEnvironment({ ...valid, AUDIT_EVIDENCE_RESULT_FILE: join(base, 'result.json') })).toThrow()
    expect(() => validateEvidenceEnvironment({ ...valid, AUDIT_EVIDENCE_RESULT_FILE: join(base, 'missing', 'browser-result.json') })).toThrow()
  })
})

describe('pinned fixture boundary', () => {
  it('fails before I/O when the pinned scoped hook is unavailable', async () => {
    const operation = vi.fn(async () => 'not executed')
    await expect(fixtureCall({} as APIRequestContext, operation)).rejects.toThrow(safeFixtureMessage)
    expect(operation).not.toHaveBeenCalled()
  })
})

describe('fixed evidence reporter privacy', () => {
  it('writes only fixed counts to an exclusive 0600 report and ignores titles, errors and context', () => {
    const directory = temporaryDirectory()
    const file = join(directory, 'browser-result.json')
    const canary = `synthetic-report-context-${randomUUID()}`
    const logs = vi.spyOn(console, 'log').mockImplementation(() => {})
    const errors = vi.spyOn(console, 'error').mockImplementation(() => {})
    withResultEnvironment(file, () => {
      runReporter(file, Array.from({ length: EXPECTED_EVIDENCE_TOTAL }, (_, index) =>
        index === 0 ? 'failed' : 'passed'), canary)
    })
    expect(logs).not.toHaveBeenCalled()
    expect(errors).not.toHaveBeenCalled()
    const text = readFileSync(file, 'utf8')
    expect(JSON.parse(text)).toEqual({
      status: 'failed', total: EXPECTED_EVIDENCE_TOTAL,
      passed: EXPECTED_EVIDENCE_TOTAL - 1, failed: 1, skipped: 0,
    })
    expect(text).not.toContain(canary)
    expect(statSync(file).mode & 0o777).toBe(0o600)
    // Playwright injects its default line/dot reporter when no reporter claims
    // stdio. Claiming it here suppresses title/error output without printing.
    expect(new EvidenceReporter({ resultFile: file }).printsToStdio()).toBe(true)
    const before = readFileSync(file, 'utf8')
    expect(() => runReporter(file, ['passed'], canary)).toThrow('Evidence result could not be written')
    expect(readFileSync(file, 'utf8')).toBe(before)
  })

  it.each([
    ['timedOut', 'timedout', 'timedout'],
    ['interrupted', 'interrupted', 'interrupted'],
  ] as const)('maps %s to a fixed %s status without serializing the failure', (testStatus, fullStatus, expected) => {
    const directory = temporaryDirectory()
    const file = join(directory, 'browser-result.json')
    const canary = `synthetic-report-${randomUUID()}`
    const reporter = new EvidenceReporter({ resultFile: file })
    reporter.onBegin({} as FullConfig, {} as Suite)
    for (let index = 0; index < EXPECTED_EVIDENCE_TOTAL - 1; index += 1) {
      reporter.onTestEnd(fakeTest(`timeout-${index}`, canary), fakeResult('passed', canary))
    }
    reporter.onTestEnd(fakeTest('timeout-last', canary), fakeResult(testStatus, canary))
    reporter.onEnd(fullResult(fullStatus))
    const text = readFileSync(file, 'utf8')
    expect(JSON.parse(text)).toEqual({
      status: expected, total: EXPECTED_EVIDENCE_TOTAL,
      passed: EXPECTED_EVIDENCE_TOTAL - 1, failed: 1, skipped: 0,
    })
    expect(text).not.toContain(canary)
  })

  it('fails closed without exposing a path when the result file is not configured', () => {
    const previous = process.env.AUDIT_EVIDENCE_RESULT_FILE
    delete process.env.AUDIT_EVIDENCE_RESULT_FILE
    try {
      const reporter = new EvidenceReporter()
      expect(() => reporter.onEnd(fullResult('failed'))).toThrow('Evidence result file is not configured')
    } finally {
      if (previous !== undefined) process.env.AUDIT_EVIDENCE_RESULT_FILE = previous
    }
  })
})
