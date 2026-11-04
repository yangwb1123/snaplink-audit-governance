import { mkdtempSync, readFileSync, rmSync, statSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import type { FullConfig, FullResult, Suite, TestCase, TestResult } from '@playwright/test/reporter'
import { afterEach, describe, expect, it, vi } from 'vitest'
import FactExpectationEvidenceReporter, { EXPECTED_FACT_EXPECTATION_EVIDENCE_TOTAL } from './factExpectationReporter'
import { createEvidenceReporter, type EvidenceReporterInstance } from './reporter'

const temporaryDirectories: string[] = []

function temporaryDirectory(): string {
  const directory = mkdtempSync(join(tmpdir(), 'audit-fact-expectation-policy-'))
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

describe('fixed fact-expectation profile reporter', () => {
  it('accepts only the closed two-test factory total used by this profile', () => {
    expect(EXPECTED_FACT_EXPECTATION_EVIDENCE_TOTAL).toBe(2)
    expect(() => createEvidenceReporter(2)).not.toThrow()
    for (const total of [0, 1, 3, 12, Number.MAX_SAFE_INTEGER]) {
      expect(() => createEvidenceReporter(total)).toThrow('Evidence total is not configured')
    }
  })

  it('writes exactly two passed results as a private sorted result with no reflected diagnostics', () => {
    const file = join(temporaryDirectory(), 'browser-result.json')
    const options = { resultFile: file, total: 11, expectedTotal: 9 }
    const reporter = new FactExpectationEvidenceReporter(options)
    const canary = 'fact-expectation-title-error-url-credential-canary'
    const logs = vi.spyOn(console, 'log').mockImplementation(() => {})
    const errors = vi.spyOn(console, 'error').mockImplementation(() => {})
    runReporter(reporter, ['passed', 'passed'], 'passed', canary)
    const text = readFileSync(file, 'utf8')
    expect(JSON.parse(text)).toEqual({ status: 'passed', total: 2, passed: 2, failed: 0, skipped: 0 })
    expect(text).not.toContain(canary)
    expect(text).not.toContain('fixed-')
    expect(statSync(file).mode & 0o777).toBe(0o600)
    expect(new FactExpectationEvidenceReporter(options).printsToStdio()).toBe(true)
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
    const reporter = new FactExpectationEvidenceReporter({ resultFile: file })
    runReporter(reporter, [...statuses], fullStatus, 'fact-expectation-status-canary')
    const text = readFileSync(file, 'utf8')
    expect(JSON.parse(text)).toEqual(expected)
    expect(text).not.toContain('fact-expectation-status-canary')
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
      const { default: Reporter } = await import('./factExpectationReporter')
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
