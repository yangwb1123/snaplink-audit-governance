import { expect, test } from '@playwright/test'
import { fixtureCall, loginWithHeading } from './identityProduction'
import {
  INTEGRITY_EVIDENCE_SCOPES,
  forwardNativeApi,
  serveProductionBuild,
} from './productionAssets'

const endpoint = '/api/v1/integrity/verify'

test.beforeEach(async ({ page }) => {
  await serveProductionBuild(page, INTEGRITY_EVIDENCE_SCOPES)
  await forwardNativeApi(page)
})

async function openIntegrity(page: Parameters<typeof loginWithHeading>[0]): Promise<void> {
  const token = await loginWithHeading(page, 'admin', '#evidence/integrity', '证据与治理')
  await expect(page.getByRole('form', { name: '账本完整性验证' })).toBeVisible()
  await expect(page.locator('#tenant-scope')).toHaveValue('platform-local')
  const leaked = await page.evaluate((secret) => [localStorage, sessionStorage].some((storage) =>
    Object.values(storage).some((value) => String(value).includes(secret))), token)
  expect(leaked).toBe(false)
}

test('real identity and current native API: Enter submits one scoped verification with no-store', async ({ page }) => {
  await openIntegrity(page)
  const form = page.getByRole('form', { name: '账本完整性验证' })
  let calls = 0
  page.on('request', (request) => { if (new URL(request.url()).pathname.endsWith(endpoint)) calls++ })
  const finished = fixtureCall(page.request, () => page.waitForResponse((response) =>
    new URL(response.url()).pathname.endsWith(endpoint)))
  await form.getByRole('textbox', { name: 'Stream ID', exact: true }).press('Enter')
  const response = await finished
  await fixtureCall(page.request, async () => {
    expect(response.status()).toBe(200)
    expect(response.headers()['cache-control']).toContain('no-store')
    const value = await response.json() as { tenant_id: string; valid: boolean }
    expect(value.tenant_id === 'platform-local').toBe(true)
    expect(typeof value.valid).toBe('boolean')
    await expect(page.locator('p[role="status"]')).toHaveText(value.valid ? '验证通过' : '发现完整性问题')
  })
  await expect(form).toHaveAttribute('aria-busy', 'false')
  expect(calls).toBe(1)
})

test('controlled response: keyboard cancellation fences an old transport result after a new finding', async ({ page }) => {
  // These two integrity responses are fixtures and are not real evidence of
  // corrupted committed data. Real valid=false/diagnostic coverage is in Go.
  await page.addInitScript(() => {
    const original = window.fetch.bind(window)
    window.fetch = (input, init) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.href : input.url
      return original(input, url.includes('/api/v1/integrity/verify') ? { ...init, signal: undefined } : init)
    }
  })
  await openIntegrity(page)
  let release!: () => void
  const gate = new Promise<void>((resolve) => (release = resolve))
  let intercepted!: () => void
  const started = new Promise<void>((resolve) => (intercepted = resolve))
  let calls = 0
  await page.route('**/audit-api/api/v1/integrity/verify?**', async (route) => {
    const first = ++calls === 1
    if (first) { intercepted(); await gate }
    try {
      await route.fulfill({ status: 200, contentType: 'application/json', headers: { 'Cache-Control': 'no-store' },
        body: JSON.stringify({ tenant_id: 'platform-local', valid: first, event_count: first ? 111111 : 17,
          segment_count: 1, checked_at: new Date().toISOString(), errors: first ? [] : ['controlled-fixture-finding'] }) })
    } catch { /* Closing this owned fixture must not log request diagnostics. */ }
  })
  try {
    const form = page.getByRole('form', { name: '账本完整性验证' })
    const stream = form.getByRole('textbox', { name: 'Stream ID', exact: true })
    await stream.press('Enter')
    await started
    await expect(form).toHaveAttribute('aria-busy', 'true')
    const cancel = page.getByRole('button', { name: '取消等待', exact: true })
    await expect(cancel).toHaveAttribute('type', 'button')
    await cancel.focus()
    await page.keyboard.press('Enter')
    await expect(form).toHaveAttribute('aria-busy', 'false')
    expect(calls).toBe(1)
    await stream.press('Enter')
    await expect(page.locator('p[role="status"]')).toHaveText('发现完整性问题')
    await expect(page.getByText('事件 17 · 分段 1', { exact: true })).toBeVisible()
    expect(calls).toBe(2)
    const late = fixtureCall(page.request, () => page.waitForResponse((response) =>
      new URL(response.url()).pathname.endsWith(endpoint)))
    release()
    await late
    await expect(form).toHaveAttribute('aria-busy', 'false')
    await expect(page.locator('p[role="status"]')).toHaveText('发现完整性问题')
    await expect(page.getByText('事件 17 · 分段 1', { exact: true })).toBeVisible()
    await expect(page.getByText('事件 111111', { exact: false })).toHaveCount(0)
    expect(calls).toBe(2)
  } finally { release() }
})

for (const scenario of ['wrong-stream', 'wrong-valid-type', 'missing-count'] as const) {
  test(`controlled response: ${scenario} fails closed without a verdict or diagnostic disclosure`, async ({ page }) => {
    await openIntegrity(page)
    const payload: Record<string, unknown> = { tenant_id: 'platform-local', valid: true,
      event_count: 987654, segment_count: 1, checked_at: new Date().toISOString(),
      errors: ['fixture-private-diagnostic'] }
    if (scenario === 'wrong-stream') payload.stream_id = 'unrequested-fixture-stream'
    if (scenario === 'wrong-valid-type') payload.valid = 'false'
    if (scenario === 'missing-count') delete payload.event_count
    let calls = 0
    await page.route('**/audit-api/api/v1/integrity/verify?**', async (route) => {
      calls++
      await route.fulfill({ status: 200, contentType: 'application/json', headers: { 'Cache-Control': 'no-store' },
        body: JSON.stringify(payload) })
    })
    await page.getByRole('form', { name: '账本完整性验证' }).getByRole('textbox', { name: 'Stream ID', exact: true }).press('Enter')
    await expect(page.locator('p[role="status"]')).toHaveText('请求失败')
    await expect(page.getByText('fixture-private-diagnostic', { exact: true })).toHaveCount(0)
    await expect(page.getByText('事件 987654', { exact: false })).toHaveCount(0)
    await expect(page.locator('.result-panel')).toHaveCount(0)
    expect(calls).toBe(1)
  })
}

test('controlled response: repeated findings are escaped and retain both rows plus visible request scope', async ({ page }) => {
  await openIntegrity(page)
  let pageErrors = 0
  page.on('pageerror', () => { pageErrors++ })
  const finding = 'duplicate-fixture <b>not-markup</b>'
  const checkedAt = new Date().toISOString()
  await page.route('**/audit-api/api/v1/integrity/verify?**', async (route) => {
    await route.fulfill({ status: 200, contentType: 'application/json', headers: { 'Cache-Control': 'no-store' },
      body: JSON.stringify({ tenant_id: 'platform-local', stream_id: 'fixture-stream', valid: false,
        event_count: 2, segment_count: 1, checked_at: checkedAt, errors: [finding, finding] }) })
  })
  const stream = page.getByRole('form', { name: '账本完整性验证' }).getByRole('textbox', { name: 'Stream ID', exact: true })
  await stream.fill('  fixture-stream  ')
  await stream.press('Enter')
  await expect(page.locator('p[role="status"]')).toHaveText('发现完整性问题')
  await expect(page.getByText(finding, { exact: true })).toHaveCount(2)
  await expect(page.locator('li b')).toHaveCount(0)
  await expect(page.getByText('fixture-stream', { exact: false }).first()).toBeVisible()
  const checkedTime = page.locator('.result-panel time')
  await expect(checkedTime).toBeVisible()
  await expect(checkedTime).toHaveAttribute('datetime', checkedAt)
  await expect(checkedTime).not.toHaveText('')
  expect(pageErrors).toBe(0)
})
