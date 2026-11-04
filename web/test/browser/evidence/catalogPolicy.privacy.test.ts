import { mkdtempSync, readFileSync, rmSync, statSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import type { FullConfig, FullResult, Suite, TestCase, TestResult } from '@playwright/test/reporter'
import { afterEach, describe, expect, it, vi } from 'vitest'
import CatalogEvidenceReporter, { EXPECTED_CATALOG_EVIDENCE_TOTAL } from './catalogReporter'
import EvidenceReporter, { EXPECTED_EVIDENCE_TOTAL, createEvidenceReporter, type EvidenceReporterInstance } from './reporter'

const temporaryDirectories: string[] = []

function temporaryDirectory(): string {
  const directory = mkdtempSync(join(tmpdir(), 'audit-catalog-policy-'))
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

describe('evidence reporter descriptor lifecycle', () => {
  it('fails the fixed report when close fails and consumes the descriptor exactly once', async () => {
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
      const { default: Reporter, EXPECTED_EVIDENCE_TOTAL: total } = await import('./reporter')
      const reporter = new Reporter({ resultFile: file })
      reporter.onBegin({} as FullConfig, {} as Suite)
      for (let index = 0; index < total; index += 1) {
        reporter.onTestEnd(fakeTest(`close-${index}`, 'fixed title'), fakeResult('passed', 'fixed context'))
      }
      expect(() => reporter.onEnd(fullResult('passed'))).toThrow('Evidence result could not be written')
      expect(closeCalls).toBe(1)
      expect(statSync(file).mode & 0o777).toBe(0o600)
    } finally {
      vi.doUnmock('node:fs')
      vi.resetModules()
    }
  })
})

describe('pinned Playwright reporter-error outcome boundary', () => {
  it('retires the shared FullResult before Playwright can swallow a reporter exception', async () => {
    const filesystem = await vi.importActual<typeof import('node:fs')>('node:fs')
    vi.doMock('node:fs', () => ({ ...filesystem, closeSync: (fd: number) => {
      filesystem.closeSync(fd)
      throw new Error('consumed close failure')
    } }))
    vi.resetModules()
    try {
      const { default: Reporter } = await import('./catalogReporter')
      const reporter = new Reporter({ resultFile: join(temporaryDirectory(), 'browser-result.json') })
      reporter.onBegin({} as FullConfig, {} as Suite)
      reporter.onTestEnd(fakeTest('one', 'canary'), fakeResult('passed', 'canary'))
      reporter.onTestEnd(fakeTest('two', 'canary'), fakeResult('passed', 'canary'))
      const result = fullResult('passed')
      // The actual pinned Multiplexer catches this throw and returns its
      // shared result. The controller also verifies this with the real CLI.
      expect(() => reporter.onEnd(result)).toThrow('Evidence result could not be written')
      expect(result.status).toBe('failed')
    } finally {
      vi.doUnmock('node:fs')
      vi.resetModules()
    }
  })
})

describe('fixed profile reporter counts', () => {
  it.each([0, 1, 3, 12, Number.MAX_SAFE_INTEGER])('rejects non-profile factory total %s', (total) => {
    expect(() => createEvidenceReporter(total)).toThrow('Evidence total is not configured')
  })

  it('keeps the default evidence profile at exactly eleven with fixed output', () => {
    const file = join(temporaryDirectory(), 'browser-result.json')
    const reporter = new EvidenceReporter({ resultFile: file })
    runReporter(reporter, Array.from({ length: EXPECTED_EVIDENCE_TOTAL }, () => 'passed'), 'passed', 'default-canary')
    expect(JSON.parse(readFileSync(file, 'utf8'))).toEqual({
      status: 'passed', total: 11, passed: 11, failed: 0, skipped: 0,
    })
    expect(EXPECTED_EVIDENCE_TOTAL).toBe(11)
  })

  it('keeps the catalog profile fixed at exactly two even when an extra count option is supplied', () => {
    const file = join(temporaryDirectory(), 'browser-result.json')
    const options = { resultFile: file, total: 11, expectedTotal: 9 }
    const reporter = new CatalogEvidenceReporter(options)
    const canary = 'catalog-title-error-url-credential-canary'
    const logs = vi.spyOn(console, 'log').mockImplementation(() => {})
    const errors = vi.spyOn(console, 'error').mockImplementation(() => {})
    runReporter(reporter, ['passed', 'passed'], 'passed', canary)
    expect(EXPECTED_CATALOG_EVIDENCE_TOTAL).toBe(2)
    expect(logs).not.toHaveBeenCalled()
    expect(errors).not.toHaveBeenCalled()
    const text = readFileSync(file, 'utf8')
    expect(JSON.parse(text)).toEqual({ status: 'passed', total: 2, passed: 2, failed: 0, skipped: 0 })
    expect(text).not.toContain(canary)
    expect(statSync(file).mode & 0o777).toBe(0o600)
    expect(new CatalogEvidenceReporter(options).printsToStdio()).toBe(true)
  })

  it.each([
    [['passed'], 'passed', { status: 'failed', total: 2, passed: 1, failed: 0, skipped: 0 }],
    [['passed', 'passed', 'passed'], 'passed', { status: 'failed', total: 2, passed: 0, failed: 2, skipped: 0 }],
    [['passed', 'skipped'], 'passed', { status: 'failed', total: 2, passed: 1, failed: 0, skipped: 1 }],
    [['passed', 'failed'], 'failed', { status: 'failed', total: 2, passed: 1, failed: 1, skipped: 0 }],
    [['passed', 'timedOut'], 'failed', { status: 'timedout', total: 2, passed: 1, failed: 1, skipped: 0 }],
    [['passed', 'interrupted'], 'interrupted', { status: 'interrupted', total: 2, passed: 1, failed: 1, skipped: 0 }],
  ] as const)('never turns a short, long, skipped or failed catalog run green: %j', (statuses, fullStatus, expected) => {
    const file = join(temporaryDirectory(), 'browser-result.json')
    const reporter = new CatalogEvidenceReporter({ resultFile: file })
    runReporter(reporter, [...statuses], fullStatus, 'catalog-status-canary')
    const text = readFileSync(file, 'utf8')
    expect(JSON.parse(text)).toEqual(expected)
    expect(text).not.toContain('catalog-status-canary')
    expect(text).not.toContain('fixed-')
  })

  it('fails closed without exposing a path when the catalog result file is not configured', () => {
    const previous = process.env.AUDIT_EVIDENCE_RESULT_FILE
    delete process.env.AUDIT_EVIDENCE_RESULT_FILE
    try {
      const reporter = new CatalogEvidenceReporter()
      expect(() => reporter.onEnd(fullResult('failed'))).toThrow('Evidence result file is not configured')
    } finally {
      if (previous !== undefined) process.env.AUDIT_EVIDENCE_RESULT_FILE = previous
    }
  })
})
