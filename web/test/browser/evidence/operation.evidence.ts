import { expect, test } from '@playwright/test'
import { fixtureCall, loginWithHeading } from './identityProduction'
import {
  OPERATION_EVIDENCE_SCOPES,
  forwardNativeApi,
  serveProductionBuild,
} from './productionAssets'

test.beforeEach(async ({ page }) => {
  await serveProductionBuild(page, OPERATION_EVIDENCE_SCOPES)
  await forwardNativeApi(page)
})

for (const ignoresAbort of [false, true]) {
  test(`controlled operation read: keyboard cancellation preserves siblings and retries only replay (ignoresAbort=${ignoresAbort})`, async ({ page }) => {
    const op = 'op-browser-cancel'
    await page.addInitScript(({ op, ignoresAbort }) => {
      const target = window as typeof window & { operationAbortCount: number }
      target.operationAbortCount = 0
      const original = window.fetch.bind(window)
      window.fetch = (input, init) => {
        const url = typeof input === 'string' ? input : input instanceof URL ? input.href : input.url
        if (!url.includes(`/api/v1/operations/${op}`)) return original(input, init)
        init?.signal?.addEventListener('abort', () => { target.operationAbortCount++ }, { once: true })
        return original(input, ignoresAbort ? { ...init, signal: undefined } : init)
      }
    }, { op, ignoresAbort })
    let release!: () => void
    const gate = new Promise<void>((resolve) => { release = resolve })
    let intercepted!: () => void
    const started = new Promise<void>((resolve) => { intercepted = resolve })
    const calls = { summary: 0, timeline: 0, replay: 0 }
    await page.route(`**/audit-api/api/v1/operations/${op}**`, async (route) => {
      const path = new URL(route.request().url()).pathname
      let body: unknown
      let status = 200
      if (path.endsWith('/timeline')) {
        calls.timeline++
        body = { items: [], count: 0 }
      } else if (path.endsWith('/replay')) {
        const first = ++calls.replay === 1
        if (first) { intercepted(); await gate }
        status = first ? 401 : 200
        body = first ? { error: { code: 'unauthorized', request_id: 'fixture-retired-replay' } }
          : { tenant_id: 'platform-local', operation_id: op, event_count: 3,
            state: { status: 'fixture-current-replay' }, last_sequence: 3 }
      } else {
        calls.summary++
        body = { tenant_id: 'platform-local', operation_id: op, event_count: 3,
          first_at: '2026-10-30T00:00:00Z', last_at: '2026-10-30T00:00:01Z', outcomes: ['fixture-summary-preserved'] }
      }
      try {
        await route.fulfill({ status, contentType: 'application/json', headers: { 'Cache-Control': 'no-store' },
          body: JSON.stringify(body) })
      } catch { /* This owned request may already be aborted; never log its headers. */ }
    })
    try {
      const token = await loginWithHeading(page, 'admin', `#operations/op/${op}`, '业务历史与回放')
      await started
      const replay = page.getByRole('heading', { name: '状态回放', exact: true }).locator('..')
      await expect(page.getByText('fixture-summary-preserved', { exact: true })).toBeVisible()
      const cancel = replay.getByRole('button', { name: '取消等待', exact: true })
      await expect(cancel).toHaveAttribute('type', 'button')
      await cancel.focus()
      await page.keyboard.press('Enter')
      await expect(replay.getByRole('status')).toContainText('已取消等待')
      await expect.poll(() => page.evaluate(() =>
        (window as typeof window & { operationAbortCount: number }).operationAbortCount)).toBe(1)
      await expect(page.getByText('fixture-summary-preserved', { exact: true })).toBeVisible()
      let writes = 0
      page.on('request', request => { if (['POST', 'PUT', 'PATCH', 'DELETE'].includes(request.method())) writes++ })
      await replay.getByRole('button', { name: '重试', exact: true }).click()
      await expect(replay.locator('pre')).toContainText('fixture-current-replay')
      await expect(page.getByRole('button', { name: '查询操作', exact: true })).toBeEnabled()
      if (ignoresAbort) {
        const late = fixtureCall(page.request, () => page.waitForResponse(response =>
          new URL(response.url()).pathname.endsWith(`/operations/${op}/replay`) && response.status() === 401))
        release()
        await late
        await expect(replay.locator('pre')).toContainText('fixture-current-replay')
        await expect(page.getByRole('heading', { name: '业务历史与回放', exact: true })).toBeVisible()
        await expect(page.getByText('fixture-retired-replay', { exact: false })).toHaveCount(0)
      } else release()
      await expect(page.getByText('fixture-summary-preserved', { exact: true })).toBeVisible()
      expect(calls).toEqual({ summary: 1, timeline: 1, replay: 2 })
      expect(writes).toBe(0)
      const persisted = await page.evaluate(secret => [localStorage, sessionStorage].some(storage =>
        Object.values(storage).some(value => String(value).includes(secret))), token)
      expect(persisted).toBe(false)
    } finally { release() }
  })
}
