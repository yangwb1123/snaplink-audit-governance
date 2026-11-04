import { defineConfig } from '@playwright/test'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { validateEvidenceEnvironment } from './productionAssets'

const environment = validateEvidenceEnvironment()
if (process.argv.some((argument) => argument === '--reporter' || argument.startsWith('--reporter=')) ||
    process.env.PW_TEST_REPORTER) {
  throw new Error('Governance scope evidence suite uses its fixed reporter')
}
process.env.PLAYWRIGHT_NO_COPY_PROMPT ??= '1'

const reporter = join(dirname(fileURLToPath(import.meta.url)), 'governanceScopeReporter.ts')
const outputDir = join(dirname(environment.resultFile), 'playwright-output-scope')

export default defineConfig({
  testDir: '.',
  testMatch: ['governanceScope.evidence.ts'],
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
