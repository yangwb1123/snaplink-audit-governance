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
  test(`controlled aggregate reads: keyboard first-page cancellation and same-cursor retry (ignoresAbort=${ignoresAbort})`, async ({ page }) => {
    const id = 'agg-browser-10'
    const endpoint = `/api/v1/aggregates/file/${id}/timeline`
    await page.addInitScript(({ endpoint, ignoresAbort }) => {
      const target = window as typeof window & { aggregateAbortCount: number }
      target.aggregateAbortCount = 0
      const original = window.fetch.bind(window)
      window.fetch = (input, init) => {
        const url = typeof input === 'string' ? input : input instanceof URL ? input.href : input.url
        if (!url.includes(endpoint)) return original(input, init)
        init?.signal?.addEventListener('abort', () => { target.aggregateAbortCount++ }, { once: true })
        return original(input, ignoresAbort ? { ...init, signal: undefined } : init)
      }
    }, { endpoint, ignoresAbort })
    let releaseFirst!: () => void
    let releaseMore!: () => void
    const firstGate = new Promise<void>(resolve => { releaseFirst = resolve })
    const moreGate = new Promise<void>(resolve => { releaseMore = resolve })
    let firstStarted!: () => void
    let moreStarted!: () => void
    const firstPending = new Promise<void>(resolve => { firstStarted = resolve })
    const morePending = new Promise<void>(resolve => { moreStarted = resolve })
    const calls: string[] = []
    const event = (version: number) => ({
      event_id: `fixture-agg-${version}`, tenant_id: 'platform-local', source_system: 'fixture-source',
      event_type: 'fixture.aggregate', schema_id: 'fixture.schema', schema_version: 1,
      occurred_at: '2026-11-02T00:00:00Z', received_at: '2026-11-02T00:00:01Z', actor: { id: 'fixture-actor' },
      action: `fixture-step-${version}`, outcome: 'success', data_classification: 'internal', retention_class: 'standard',
      aggregate_type: 'file', aggregate_id: id, aggregate_version: version,
    })
    await page.route(`**/audit-api${endpoint}?**`, async route => {
      const cursor = new URL(route.request().url()).searchParams.get('cursor') ?? ''
      const ordinal = calls.filter(value => value === cursor).length
      calls.push(cursor)
      let status = 200
      let body: unknown
      if (!cursor && ordinal === 0) {
        firstStarted(); await firstGate
        status = 401
        body = { error: { code: 'unauthorized', request_id: 'fixture-retired-aggregate' } }
      } else if (!cursor) {
        body = { items: [event(1)], count: 3, next_cursor: 'agg-cursor-1' }
      } else if (cursor === 'agg-cursor-1' && ordinal === 0) {
        moreStarted(); await moreGate
        body = { items: [event(99)], count: 987654, next_cursor: 'fixture-obsolete-cursor' }
      } else if (cursor === 'agg-cursor-1') {
        body = { items: [event(2)], count: 3, next_cursor: 'agg-cursor-2' }
      } else {
        expect(cursor).toBe('agg-cursor-2')
        body = { items: [event(3)], count: 3 }
      }
      try {
        await route.fulfill({ status, contentType: 'application/json', headers: { 'Cache-Control': 'no-store' },
          body: JSON.stringify(body) })
      } catch { /* This owned fixture may already be aborted; never print request headers. */ }
    })
    try {
      const token = await loginWithHeading(page, 'admin', `#operations/aggregate/file/${id}`, '业务历史与回放')
      await firstPending
      let writes = 0
      page.on('request', request => { if (['POST', 'PUT', 'PATCH', 'DELETE'].includes(request.method())) writes++ })
      const cancelFirst = page.getByRole('button', { name: '取消等待', exact: true })
      await expect(cancelFirst).toHaveAttribute('type', 'button')
      await cancelFirst.focus()
      await page.keyboard.press('Enter')
      await expect(page.getByText('已取消等待；聚合历史未读取，可显式重试。', { exact: true })).toBeVisible()
      await expect.poll(() => page.evaluate(() =>
        (window as typeof window & { aggregateAbortCount: number }).aggregateAbortCount)).toBe(1)
      await page.getByRole('button', { name: '重试', exact: true }).click()
      await expect(page.getByText('已显示 1 / 共 3 条；实时观察，翻页期间总数可能随提交变化。', { exact: true })).toBeVisible()
      if (ignoresAbort) {
        const late = fixtureCall(page.request, () => page.waitForResponse(response =>
          new URL(response.url()).pathname.endsWith(endpoint) && response.status() === 401))
        releaseFirst(); await late
        await expect(page.getByRole('heading', { name: '业务历史与回放', exact: true })).toBeVisible()
        await expect(page.getByText('fixture-retired-aggregate', { exact: false })).toHaveCount(0)
      } else releaseFirst()
      await page.getByRole('button', { name: '加载下一页', exact: true }).click()
      await morePending
      const cancelMore = page.getByRole('button', { name: '取消加载下一页', exact: true })
      await expect(cancelMore).toHaveAttribute('type', 'button')
      await cancelMore.focus()
      await page.keyboard.press('Enter')
      await expect.poll(() => page.evaluate(() =>
        (window as typeof window & { aggregateAbortCount: number }).aggregateAbortCount)).toBe(2)
      await expect(page.getByText('已显示 1 / 共 3 条；实时观察，翻页期间总数可能随提交变化。', { exact: true })).toBeVisible()
      await page.getByRole('button', { name: '加载下一页', exact: true }).click()
      await expect(page.getByText('已显示 2 / 共 3 条；实时观察，翻页期间总数可能随提交变化。', { exact: true })).toBeVisible()
      await expect(page.getByRole('button', { name: '查询对象历史', exact: true })).toBeEnabled()
      if (ignoresAbort) {
        const late = fixtureCall(page.request, () => page.waitForResponse(response =>
          new URL(response.url()).pathname.endsWith(endpoint) && new URL(response.url()).searchParams.get('cursor') === 'agg-cursor-1'))
        releaseMore(); await late
        await expect(page.getByText('fixture-step-99', { exact: false })).toHaveCount(0)
        await expect(page.getByText('987654', { exact: false })).toHaveCount(0)
      } else releaseMore()
      await expect(page.getByRole('button', { name: '加载下一页', exact: true })).toBeEnabled()
      await page.getByRole('button', { name: '加载下一页', exact: true }).click()
      await expect(page.getByText('已显示 3 / 共 3 条；实时观察，翻页期间总数可能随提交变化。', { exact: true })).toBeVisible()
      await expect(page.getByRole('button', { name: '查询对象历史', exact: true })).toBeEnabled()
      await expect(page.getByRole('button', { name: '加载下一页', exact: true })).toHaveCount(0)
      const rows = await page.locator('.aggregate-result .timeline-description').allTextContents()
      expect(rows).toHaveLength(3)
      for (let i = 0; i < rows.length; i++) {
        expect(rows[i]).toContain(`v${i + 1}`)
        expect(rows[i]).toContain(`fixture-step-${i + 1}`)
      }
      expect(calls).toEqual(['', '', 'agg-cursor-1', 'agg-cursor-1', 'agg-cursor-2'])
      expect(writes).toBe(0)
      const persisted = await page.evaluate(secret => [localStorage, sessionStorage].some(storage =>
        Object.values(storage).some(value => String(value).includes(secret))), token)
      expect(persisted).toBe(false)
    } finally { releaseFirst(); releaseMore() }
  })
}
