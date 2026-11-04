import { mkdtempSync, readFileSync, rmSync, statSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'
import type { APIRequestContext } from '@playwright/test'
import type { FullConfig, FullResult, Suite, TestCase, TestResult } from '@playwright/test/reporter'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { fixtureCall } from '../identity'
import GovernanceScopeEvidenceReporter, {
  EXPECTED_GOVERNANCE_SCOPE_EVIDENCE_TOTAL,
} from './governanceScopeReporter'
import { createEvidenceReporter, type EvidenceReporterInstance } from './reporter'

const HERE = dirname(fileURLToPath(import.meta.url))
const evidenceSource = readFileSync(join(HERE, 'governanceScope.evidence.ts'), 'utf8')
const configSource = readFileSync(join(HERE, 'governanceScope.playwright.config.ts'), 'utf8')
const reporterSource = readFileSync(join(HERE, 'governanceScopeReporter.ts'), 'utf8')
const temporaryDirectories: string[] = []

function temporaryDirectory(): string {
  const directory = mkdtempSync(join(tmpdir(), 'audit-governance-scope-policy-'))
  temporaryDirectories.push(directory)
  return directory
}

function fullResult(status: FullResult['status']): FullResult {
  return { status, startTime: new Date(0), duration: 0 }
}

function fakeTest(id: string, canary: string): TestCase {
  return { id, title: canary } as unknown as TestCase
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

function runReporter(
  reporter: EvidenceReporterInstance,
  statuses: TestResult['status'][],
  fullStatus: FullResult['status'],
  canary: string,
): void {
  reporter.onBegin({} as FullConfig, {} as Suite)
  for (let index = 0; index < statuses.length; index += 1) {
    reporter.onTestEnd(fakeTest(`fixed-${index}`, canary), fakeResult(statuses[index], canary))
  }
  reporter.onEnd(fullResult(fullStatus))
}

afterEach(() => {
  for (const directory of temporaryDirectories.splice(0)) {
    rmSync(directory, { recursive: true, force: true })
  }
  vi.restoreAllMocks()
})

describe('fixed governance-scope profile reporter', () => {
  it('accepts only the closed two-test factory total used by this profile', () => {
    expect(EXPECTED_GOVERNANCE_SCOPE_EVIDENCE_TOTAL).toBe(2)
    expect(() => createEvidenceReporter(2)).not.toThrow()
    for (const total of [0, 1, 3, 12, Number.MAX_SAFE_INTEGER]) {
      expect(() => createEvidenceReporter(total)).toThrow('Evidence total is not configured')
    }
    expect(reporterSource).toContain('createEvidenceReporter(2)')
  })

  it('writes exactly two passed results as a private sorted result with no reflected diagnostics', () => {
    const file = join(temporaryDirectory(), 'browser-result.json')
    const options = { resultFile: file, total: 11, expectedTotal: 9 }
    const reporter = new GovernanceScopeEvidenceReporter(options)
    const canary = 'governance-scope-title-error-url-credential-canary'
    const logs = vi.spyOn(console, 'log').mockImplementation(() => {})
    const errors = vi.spyOn(console, 'error').mockImplementation(() => {})
    runReporter(reporter, ['passed', 'passed'], 'passed', canary)
    const text = readFileSync(file, 'utf8')
    expect(JSON.parse(text)).toEqual({ status: 'passed', total: 2, passed: 2, failed: 0, skipped: 0 })
    expect(text).not.toContain(canary)
    expect(text).not.toContain('fixed-')
    expect(statSync(file).mode & 0o777).toBe(0o600)
    expect(new GovernanceScopeEvidenceReporter(options).printsToStdio()).toBe(true)
    expect(logs).not.toHaveBeenCalled()
    expect(errors).not.toHaveBeenCalled()
  })

  it.each([
    [['passed'], 'passed', { status: 'failed', total: 2, passed: 1, failed: 0, skipped: 0 }],
    [['passed', 'passed', 'passed'], 'passed', { status: 'failed', total: 2, passed: 0, failed: 2, skipped: 0 }],
    [['passed', 'skipped'], 'passed', { status: 'failed', total: 2, passed: 1, failed: 0, skipped: 1 }],
    [['passed', 'failed'], 'failed', { status: 'failed', total: 2, passed: 1, failed: 1, skipped: 0 }],
    [['passed', 'timedOut'], 'failed', { status: 'timedout', total: 2, passed: 1, failed: 1, skipped: 0 }],
    [['passed', 'interrupted'], 'interrupted', { status: 'interrupted', total: 2, passed: 1, failed: 1, skipped: 0 }],
  ] as const)('never turns a short, long, skipped or failed run green: %j', (statuses, fullStatus, expected) => {
    const file = join(temporaryDirectory(), 'browser-result.json')
    const reporter = new GovernanceScopeEvidenceReporter({ resultFile: file })
    runReporter(reporter, [...statuses], fullStatus, 'governance-scope-status-canary')
    const text = readFileSync(file, 'utf8')
    expect(JSON.parse(text)).toEqual(expected)
    expect(text).not.toContain('governance-scope-status-canary')
    expect(text).not.toContain('fixed-')
  })

  it('retires the shared FullResult when close fails and consumes the descriptor once', async () => {
    const file = join(temporaryDirectory(), 'browser-result.json')
    const filesystem = await vi.importActual<typeof import('node:fs')>('node:fs')
    let closeCalls = 0
    vi.doMock('node:fs', () => ({
      ...filesystem,
      closeSync: (...args: Parameters<typeof filesystem.closeSync>) => {
        closeCalls += 1
        filesystem.closeSync(...args)
        throw new Error('synthetic close failure after descriptor consumption')
      },
    }))
    vi.resetModules()
    try {
      const { default: Reporter } = await import('./governanceScopeReporter')
      const reporter = new Reporter({ resultFile: file })
      reporter.onBegin({} as FullConfig, {} as Suite)
      reporter.onTestEnd(fakeTest('close-one', 'fixed title'), fakeResult('passed', 'fixed context'))
      reporter.onTestEnd(fakeTest('close-two', 'fixed title'), fakeResult('passed', 'fixed context'))
      const result = fullResult('passed')
      expect(() => reporter.onEnd(result)).toThrow('Evidence result could not be written')
      expect(result.status).toBe('failed')
      expect(closeCalls).toBe(1)
      expect(statSync(file).mode & 0o777).toBe(0o600)
    } finally {
      vi.doUnmock('node:fs')
      vi.resetModules()
    }
  })
})

describe('fixed governance-scope browser wiring', () => {
  it('pins one two-test evidence file, fixed limits, disabled capture and the fixed reporter', () => {
    expect(configSource).toContain("testMatch: ['governanceScope.evidence.ts']")
    expect(configSource).toContain('workers: 1')
    expect(configSource).toContain('retries: 0')
    expect(configSource).toContain('timeout: 60_000')
    expect(configSource).toContain('expect: { timeout: 15_000 }')
    expect(configSource).toContain('globalTimeout: 240_000')
    expect(configSource).toContain("trace: 'off'")
    expect(configSource).toContain("video: 'off'")
    expect(configSource).toContain("screenshot: 'off'")
    expect(configSource).toContain("'governanceScopeReporter.ts'")
    expect(configSource).not.toContain('AUDIT_FACT_EXPECTATION_FILE')

    const hooks = [...evidenceSource.matchAll(/^\s*test\.beforeEach\(/gm)]
    const tests = [...evidenceSource.matchAll(/^\s*test\('/gm)]
    expect(hooks).toHaveLength(2)
    expect(tests).toHaveLength(2)
    for (const hook of hooks) {
      expect(tests.some((candidate) => candidate.index !== undefined && hook.index !== undefined &&
        candidate.index > hook.index)).toBe(true)
    }
    expect(evidenceSource).toContain('serveProductionBuild(page, EXPORT_SCOPES)')
    expect(evidenceSource).toContain('serveProductionBuild(page, HOLD_SCOPES)')
    expect(evidenceSource).toContain("'audit:export:create'")
    expect(evidenceSource).toContain("'audit:legal_hold:manage'")
    expect(evidenceSource).not.toContain("'audit:event:read'")
    expect(evidenceSource).not.toContain('route.continue')
    expect(evidenceSource).not.toContain('forwardNativeApi')
  })

  it('fails before I/O when the pinned scoped hook is unavailable', async () => {
    const operation = vi.fn(async () => 'not executed')
    await expect(fixtureCall({} as APIRequestContext, operation))
      .rejects.toThrow('Browser fixture failed; sensitive diagnostics withheld')
    expect(operation).not.toHaveBeenCalled()
  })
})
