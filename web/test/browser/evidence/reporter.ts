import { fchmodSync, closeSync, constants, fsyncSync, openSync, writeFileSync } from 'node:fs'
import { basename, isAbsolute } from 'node:path'
import type { FullConfig, FullResult, Reporter, Suite, TestCase, TestResult } from '@playwright/test/reporter'

export const EXPECTED_EVIDENCE_TOTAL = 11

export type EvidenceStatus = 'passed' | 'failed' | 'timedout' | 'interrupted'

export interface EvidenceResult {
  status: EvidenceStatus
  total: number
  passed: number
  failed: number
  skipped: number
}

export interface EvidenceReporterOptions {
  resultFile?: string
}

export interface EvidenceReporterInstance extends Reporter {
  onBegin(config: FullConfig, suite: Suite): void
  onTestEnd(test: TestCase, result: TestResult): void
  onEnd(result: FullResult): void
  printsToStdio(): boolean
}

type ReporterConstructor = new (options?: EvidenceReporterOptions) => EvidenceReporterInstance

function safeCount(value: number, total: number): number {
  return Number.isSafeInteger(value) && value >= 0 && value <= total ? value : 0
}

function configuredResultFile(options: EvidenceReporterOptions): string {
  const value = options.resultFile ?? process.env.AUDIT_EVIDENCE_RESULT_FILE
  if (!value || !isAbsolute(value) || basename(value) !== 'browser-result.json') {
    throw new Error('Evidence result file is not configured')
  }
  return value
}

function writeResult(path: string, total: number, result: EvidenceResult): void {
  const body = `${JSON.stringify({
    status: result.status,
    total,
    passed: safeCount(result.passed, total),
    failed: safeCount(result.failed, total),
    skipped: safeCount(result.skipped, total),
  })}\n`
  let fd: number | undefined
  let failed = false
  try {
    fd = openSync(path, constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL | constants.O_NOFOLLOW, 0o600)
    writeFileSync(fd, body, { encoding: 'utf8' })
    fchmodSync(fd, 0o600)
    fsyncSync(fd)
  } catch {
    failed = true
  }
  // A descriptor is consumed by exactly one close attempt, including when the
  // close itself fails. Never retry or reuse an unknown descriptor. Unlike the
  // previous implementation, a failed close must fail the report too.
  if (fd !== undefined) {
    try { closeSync(fd) } catch { failed = true }
    fd = undefined
  }
  if (failed) throw new Error('Evidence result could not be written')
}

/** Internal factory for the two fixed profiles. The total is a code constant,
 * never a CLI/environment value or an arbitrary reporter option. */
export function createEvidenceReporter(expectedTotal: number): ReporterConstructor {
  if (expectedTotal !== EXPECTED_EVIDENCE_TOTAL && expectedTotal !== 2) {
    throw new Error('Evidence total is not configured')
  }
  return class FixedEvidenceReporter implements EvidenceReporterInstance {
    private readonly options: EvidenceReporterOptions
    private readonly results = new Map<string, string>()

    constructor(options: EvidenceReporterOptions = {}) {
      this.options = options
    }

    onBegin(_config: FullConfig, _suite: Suite): void {
      this.results.clear()
    }

    onTestEnd(test: TestCase, result: TestResult): void {
      // Titles, errors, URLs, attachments and steps are deliberately ignored.
      this.results.set(test.id, result.status)
    }

    onEnd(result: FullResult): void {
      try {
        this.writeOutcome(result)
      } catch (error) {
        // Pinned Playwright catches reporter exceptions without changing the
        // run status. Retire that status before rethrowing the fixed error so
        // the real CLI fails even if a complete report preceded a close error.
        result.status = 'failed'
        throw error
      }
    }

    private writeOutcome(result: FullResult): void {
      const statuses = [...this.results.values()]
      if (statuses.length > expectedTotal) {
        writeResult(configuredResultFile(this.options), expectedTotal, {
          status: 'failed', total: expectedTotal, passed: 0,
          failed: expectedTotal, skipped: 0,
        })
        return
      }
      const passed = statuses.filter((status) => status === 'passed').length
      const skipped = statuses.filter((status) => status === 'skipped').length
      const failed = statuses.length - passed - skipped
      const timedOut = statuses.includes('timedOut') || result.status === 'timedout'
      const interrupted = statuses.includes('interrupted') || result.status === 'interrupted'
      const status: EvidenceStatus = interrupted
        ? 'interrupted'
        : timedOut
          ? 'timedout'
          : result.status === 'passed' &&
              statuses.length === expectedTotal &&
              passed === expectedTotal
            ? 'passed'
            : 'failed'
      writeResult(configuredResultFile(this.options), expectedTotal, {
        status,
        total: expectedTotal,
        passed,
        failed,
        skipped,
      })
    }

    printsToStdio(): boolean {
      // Claim stdio ownership so Playwright does not inject its default line/dot
      // reporter (which would print titles and failure diagnostics). This reporter
      // intentionally prints nothing.
      return true
    }
  }
}

const EvidenceReporter = createEvidenceReporter(EXPECTED_EVIDENCE_TOTAL)

export default EvidenceReporter
