import { defineConfig } from '@playwright/test'
import { basename, dirname, isAbsolute, join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { validateEvidenceEnvironment } from './productionAssets'

const environment = validateEvidenceEnvironment()
if (process.argv.some((argument) => argument === '--reporter' || argument.startsWith('--reporter=')) ||
    process.env.PW_TEST_REPORTER) {
  throw new Error('Fact expectation evidence suite uses its fixed reporter')
}
const expectationFile = process.env.AUDIT_FACT_EXPECTATION_FILE
if (!expectationFile || !isAbsolute(expectationFile) || basename(expectationFile) !== 'fact-expectation.json') {
  throw new Error('Fact expectation evidence input is not configured')
}
process.env.PLAYWRIGHT_NO_COPY_PROMPT ??= '1'

const reporter = join(dirname(fileURLToPath(import.meta.url)), 'factExpectationReporter.ts')
const outputDir = join(dirname(environment.resultFile), 'playwright-output-facts')

export default defineConfig({
  testDir: '.',
  testMatch: ['factExpectation.evidence.ts'],
  outputDir,
  workers: 1,
  retries: 0,
  timeout: 60_000,
  expect: { timeout: 15_000 },
  globalTimeout: 240_000,
  forbidOnly: true,
  fullyParallel: false,
  reporter: [[reporter, {}]],
  use: {
    baseURL: environment.webOrigin,
    trace: 'off',
    video: 'off',
    screenshot: 'off',
    channel: 'chrome',
  },
})
