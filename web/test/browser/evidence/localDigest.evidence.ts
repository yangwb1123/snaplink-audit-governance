import { expect, test } from '@playwright/test'
import { loginWithHeading } from './identityProduction'
import {
  DIGEST_EVIDENCE_SCOPES,
  forwardNativeApi,
  serveProductionBuild,
} from './productionAssets'

test.beforeEach(async ({ page }) => {
  await serveProductionBuild(page, DIGEST_EVIDENCE_SCOPES)
  await forwardNativeApi(page)
})

test('controlled completed-job metadata: real browser hashes selected bytes locally without uploading', async ({ page }) => {
  const id = 'export-aaaabbbbccccdddd'
  await page.route(`**/audit-api/api/v1/exports/${id}?**`, async (route) => {
    await route.fulfill({ status: 200, contentType: 'application/json', headers: { 'Cache-Control': 'no-store' },
      body: JSON.stringify({ id, tenant_id: 'platform-local', requested_by: 'fixture-owner', query: { from: '2026-10-28T00:00:00Z', to: '2026-10-30T00:00:00Z' }, status: 'completed',
        created_at: '2026-10-30T00:00:00Z', finished_at: '2026-10-30T00:00:01Z', event_count: 1,
        digest: 'ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad' }) })
  })
  const token = await loginWithHeading(page, 'admin', `#evidence/exports/${id}`, '证据与治理')
  const input = page.locator('input[type="file"]')
  await expect(input).toBeVisible()
  let networkWrites = 0
  page.on('request', (request) => { if (['POST', 'PUT', 'PATCH', 'DELETE'].includes(request.method())) networkWrites++ })
  await input.setInputFiles({ name: 'fixture-local.jsonl', mimeType: 'application/x-ndjson', buffer: Buffer.from('abc') })
  await page.getByRole('button', { name: '核对本地文件', exact: true }).click()
  await expect(page.locator('[role="status"] strong')).toHaveText('摘要一致')
  await input.setInputFiles({ name: 'fixture-local.jsonl', mimeType: 'application/x-ndjson', buffer: Buffer.from('abc\n') })
  await page.getByRole('button', { name: '核对本地文件', exact: true }).click()
  await expect(page.locator('[role="status"] strong')).toHaveText('摘要不一致')
  expect(networkWrites).toBe(0)
  const persisted = await page.evaluate((secret) => [localStorage, sessionStorage].some((storage) =>
    Object.values(storage).some((value) => String(value).includes(secret) || String(value).includes('fixture-local.jsonl'))), token)
  expect(persisted).toBe(false)
})
