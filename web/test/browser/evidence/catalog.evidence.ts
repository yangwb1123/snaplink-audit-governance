import { expect, test, type Page, type Route } from '@playwright/test'
import { fixtureCall, loginWithHeading } from './identityProduction'
import { serveProductionBuild } from './productionAssets'

// Canonical existing permission spelling (controller clarification 001).
// The existing IdP/client must allow these; no new grant or fallback scope.
const CATALOG_EVIDENCE_SCOPES = [
  'openid',
  'profile',
  'audit:policy:read',
  'audit:policy:write',
  'audit:platform:cross_tenant',
] as const

const SOURCE_ID = 'fixture-catalog-source'
const SOURCE_NAME = '受控来源'
const SOURCE_CLIENTS = ['zeta-client', 'alpha-client']
const REVIEW_PROOF = '当前观察不是本次提交的执行证明；未发现不证明未执行；不要盲目重发'
const EXISTING_SCHEMA_ID = 'fixture-existing-schema'
const SCHEMA_ID = 'fixture-created-schema'
const SCHEMA_EVENT_TYPE = 'fixture.catalog.created'
const SCHEMA_VERSION = 2

function fixtureError(): Error {
  return new Error('Catalog fixture failed; sensitive diagnostics withheld')
}

function decodeClaims(token: string): Record<string, unknown> {
  const encoded = token.split('.')[1]
  if (!encoded) throw fixtureError()
  const padded = encoded.replace(/-/g, '+').replace(/_/g, '/').padEnd(Math.ceil(encoded.length / 4) * 4, '=')
  try {
    return JSON.parse(Buffer.from(padded, 'base64').toString('utf8')) as Record<string, unknown>
  } catch {
    throw fixtureError()
  }
}

function tokenTenant(token: string): string {
  const claims = decodeClaims(token)
  const tenant = claims.tenant_id ?? claims.tenant
  if (typeof tenant !== 'string' || tenant === '') throw fixtureError()
  return tenant
}

function requestTenant(route: Route): string {
  const authorization = route.request().headers().authorization ?? ''
  if (!authorization.startsWith('Bearer ')) throw fixtureError()
  return tokenTenant(authorization.slice('Bearer '.length))
}

async function json(route: Route, status: number, body: unknown): Promise<void> {
  await route.fulfill({
    status,
    contentType: 'application/json',
    headers: { 'Cache-Control': 'no-store' },
    body: JSON.stringify(body),
  })
}

async function openCatalog(page: Page, tenant: string): Promise<void> {
  const add = page.getByRole('button', { name: '添加来源', exact: true })
  const picker = page.getByLabel('租户范围', { exact: true })
  if (await picker.count()) {
    await expect(picker.locator(`option[value="${tenant}"]`)).toHaveCount(1)
    await picker.selectOption(tenant)
  }
  await expect(add).toBeVisible()
}

async function ignoreSourceReviewAbort(page: Page): Promise<void> {
  await page.addInitScript(() => {
    const original = window.fetch.bind(window)
    window.fetch = (input, init) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.href : input.url
      if (url.includes('/api/v1/sources') && (!init?.method || init.method === 'GET')) {
        return original(input, { ...init, signal: undefined })
      }
      return original(input, init)
    }
  })
}

test.beforeEach(async ({ page }) => {
  await serveProductionBuild(page, CATALOG_EVIDENCE_SCOPES)
})

test('controlled source write review: 503 stays unknown, cancelled late read cannot overwrite, re-edit performs no I/O', async ({ page }) => {
  const calls = {
    sourceReads: 0,
    reviewReads: 0,
    sourcePosts: 0,
    otherWrites: 0,
    sourceQueries: [] as string[],
    postQueries: [] as string[],
    postPayloads: [] as Array<Record<string, unknown>>,
    violations: [] as string[],
  }
  let finishReview!: () => void
  const reviewGate = new Promise<void>((resolve) => { finishReview = resolve })
  let reviewStarted!: () => void
  const started = new Promise<void>((resolve) => { reviewStarted = resolve })

  await ignoreSourceReviewAbort(page)
  await page.route('**/audit-api/**', async (route) => {
    try {
      await fixtureCall(page.request, async () => {
        const request = route.request()
        const method = request.method()
        const url = new URL(request.url())
        const path = url.pathname.replace(/^\/audit-api/, '')
        const tenant = requestTenant(route)
        if (method === 'POST' && path === '/api/v1/sources') {
          calls.sourcePosts += 1
          calls.postQueries.push(url.searchParams.get('tenant_id') ?? '')
          calls.postPayloads.push(request.postDataJSON() as Record<string, unknown>)
          await json(route, 503, { error: { code: 'controlled_unavailable', request_id: 'fixture-controlled-503' } })
          return
        }
        if (method === 'GET' && path === '/api/v1/sources') {
          calls.sourceReads += 1
          calls.sourceQueries.push(url.searchParams.get('tenant_id') ?? '')
          if (!calls.sourcePosts) {
            await json(route, 200, { items: [], count: 0 })
            return
          }
          calls.reviewReads += 1
          const review = calls.reviewReads
          if (review === 1) {
            reviewStarted()
            await reviewGate
          }
          const current = review !== 1
          await json(route, 200, {
            items: [{
              id: SOURCE_ID,
              tenant_id: tenant,
              name: current ? SOURCE_NAME : '受控来源（迟结果）',
              allowed_client_ids: current ? ['alpha-client', 'zeta-client'] : ['alpha-client'],
              active: true,
              created_at: '2026-11-03T00:00:00Z',
            }],
            count: 1,
          })
          return
        }
        if (method === 'GET' && path === '/api/v1/schemas') {
          await json(route, 200, { items: [], count: 0 })
          return
        }
        if (method === 'GET' && path === '/api/v1/tenants') {
          await json(route, 200, { items: [{ id: tenant, name: '受控测试租户', home_region: 'local', data_region: 'local', active: true, events_per_second: 1000, burst: 2000, created_at: '2026-11-03T00:00:00Z' }], count: 1 })
          return
        }
        if (method === 'GET' && path === '/api/v1/policies/retention') {
          await json(route, 200, { tenant_id: tenant, hot_days: 1, warm_days: 2, archive_days: 3, retention_class: 'fixture-only' })
          return
        }
        if (method === 'GET') {
          await json(route, 200, { items: [], count: 0 })
          return
        }
        calls.otherWrites += 1
        calls.violations.push(`${method} ${path}`)
        await json(route, 500, { error: { code: 'controlled_unexpected_write' } })
      })
    } catch {
      try { await route.abort('failed') } catch { /* Never expose route or credential diagnostics. */ }
    }
  })

  const token = await loginWithHeading(page, 'admin', '#catalog', '治理目录')
  const tenant = tokenTenant(token)
  await openCatalog(page, tenant)

  const sourceId = page.getByLabel('Source ID', { exact: true })
  const sourceName = page.getByLabel('名称', { exact: true }).last()
  const sourceClients = page.getByLabel('允许的 client_id（逗号分隔）', { exact: true })
  const add = page.getByRole('button', { name: '添加来源', exact: true })
  await sourceId.fill(SOURCE_ID)
  await sourceName.fill(SOURCE_NAME)
  await sourceClients.fill(SOURCE_CLIENTS.join(', '))
  await add.click()

  const region = page.getByRole('region', { name: '来源变更结果核对', exact: true })
  await expect(region).toBeVisible()
  await expect(region.getByText(/提交结果未知/)).toBeVisible()
  await expect(add).toBeDisabled()
  await add.dispatchEvent('click')
  await expect.poll(() => calls.sourcePosts).toBe(1)

  const read = region.getByRole('button', { name: '只读核对', exact: true })
  await read.click()
  await started
  await expect(region.getByRole('button', { name: '正在只读核对', exact: true })).toBeVisible()
  const cancel = region.getByRole('button', { name: '取消核对', exact: true })
  await expect(cancel).toBeVisible()
  await cancel.click()
  await expect(region.getByText(/提交结果未知/)).toBeVisible()
  const lateResponse = fixtureCall(page.request, () => page.waitForResponse((response) => {
    const url = new URL(response.url())
    return url.pathname === '/audit-api/api/v1/sources' && response.request().method() === 'GET' && response.status() === 200
  }))
  finishReview()
  await lateResponse
  await expect(region.getByText('当前配置一致', { exact: true })).toHaveCount(0)
  await expect(region.getByText('当前配置不同', { exact: true })).toHaveCount(0)
  await expect(region.getByText(/提交结果未知/)).toBeVisible()

  await region.getByRole('button', { name: '只读核对', exact: true }).click()
  await expect(region.getByText('当前配置一致', { exact: true })).toBeVisible()
  await expect(region.getByText(REVIEW_PROOF, { exact: true })).toBeVisible()
  await expect.poll(() => calls.reviewReads).toBe(2)

  expect(calls.sourcePosts).toBe(1)
  expect(calls.postQueries).toEqual([tenant])
  expect(calls.postPayloads).toHaveLength(1)
  expect(calls.postPayloads[0]).toMatchObject({
    id: SOURCE_ID,
    tenant_id: tenant,
    name: SOURCE_NAME,
    active: true,
  })
  expect([...(calls.postPayloads[0].allowed_client_ids as string[])].sort()).toEqual([...SOURCE_CLIENTS].sort())
  expect(calls.sourceQueries.length).toBeGreaterThanOrEqual(3)
  expect(calls.sourceQueries.every((value) => value === tenant)).toBe(true)

  const before = {
    sourceReads: calls.sourceReads,
    sourcePosts: calls.sourcePosts,
    otherWrites: calls.otherWrites,
  }
  const reedit = region.getByRole('button', { name: '重新编辑（不重发）', exact: true })
  await expect(reedit).toBeEnabled()
  await reedit.click()
  await expect(sourceId).toHaveValue(SOURCE_ID)
  await page.waitForTimeout(50)
  expect({
    sourceReads: calls.sourceReads,
    sourcePosts: calls.sourcePosts,
    otherWrites: calls.otherWrites,
  }).toEqual(before)

  const persisted = await page.evaluate((secret) => [localStorage, sessionStorage].some((storage) =>
    Object.values(storage).some((value) => String(value).includes(secret))), token)
  expect(persisted).toBe(false)
  expect(calls.violations).toEqual([])
})

test('controlled schema response mismatch stays unknown; different, missing and failed reads keep the draft and never unlock or re-post', async ({ page }) => {
  const calls = {
    schemaReads: 0,
    reviewReads: 0,
    schemaPosts: 0,
    otherWrites: 0,
    schemaQueries: [] as string[],
    postQueries: [] as string[],
    postPayloads: [] as Array<Record<string, unknown>>,
    violations: [] as string[],
  }

  await page.route('**/audit-api/**', async (route) => {
    try {
      await fixtureCall(page.request, async () => {
        const request = route.request()
        const method = request.method()
        const url = new URL(request.url())
        const path = url.pathname.replace(/^\/audit-api/, '')
        const tenant = requestTenant(route)
        if (method === 'POST' && path === '/api/v1/schemas') {
          calls.schemaPosts += 1
          calls.postQueries.push(url.searchParams.get('tenant_id') ?? '')
          calls.postPayloads.push(request.postDataJSON() as Record<string, unknown>)
          await json(route, 200, {
            tenant_id: `${tenant}-bound-elsewhere`,
            schema_id: SCHEMA_ID,
            version: 7,
            event_type: SCHEMA_EVENT_TYPE,
            required_fields: ['event_id'],
            allowed_fields: ['resource'],
            encrypted_fields: [],
            searchable_fields: [],
            classification: 'public',
            active: true,
            created_at: '2026-11-03T00:00:00Z',
          })
          return
        }
        if (method === 'GET' && path === '/api/v1/schemas') {
          calls.schemaReads += 1
          calls.schemaQueries.push(url.searchParams.get('tenant_id') ?? '')
          if (!calls.schemaPosts) {
            await json(route, 200, {
              items: [{
                tenant_id: tenant,
                schema_id: EXISTING_SCHEMA_ID,
                version: 1,
                event_type: 'fixture.catalog.existing',
                required_fields: ['event_id'],
                allowed_fields: ['resource'],
                encrypted_fields: [],
                searchable_fields: [],
                classification: 'internal',
                active: true,
                created_at: '2026-11-02T00:00:00Z',
              }],
              count: 1,
            })
            return
          }
          calls.reviewReads += 1
          const review = calls.reviewReads
          if (review === 1) {
            await json(route, 200, {
              items: [{
                tenant_id: tenant,
                schema_id: SCHEMA_ID,
                version: SCHEMA_VERSION,
                event_type: SCHEMA_EVENT_TYPE,
                required_fields: ['event_id'],
                allowed_fields: ['resource'],
                encrypted_fields: [],
                searchable_fields: [],
                classification: 'internal',
                active: true,
                created_at: '2026-11-03T00:00:00Z',
              }],
              count: 1,
            })
          } else if (review === 2) {
            await json(route, 200, {
              items: [{
                tenant_id: tenant,
                schema_id: SCHEMA_ID,
                version: SCHEMA_VERSION + 1,
                event_type: SCHEMA_EVENT_TYPE,
                required_fields: ['event_id', 'actor.id'],
                allowed_fields: ['resource', 'object_id'],
                encrypted_fields: ['email'],
                searchable_fields: ['email'],
                classification: 'internal',
                active: true,
                created_at: '2026-11-03T00:00:01Z',
              }],
              count: 1,
            })
          } else {
            await json(route, 503, { error: { code: 'controlled_unavailable', request_id: 'fixture-schema-read-failed' } })
          }
          return
        }
        if (method === 'GET' && path === '/api/v1/sources') {
          await json(route, 200, { items: [], count: 0 })
          return
        }
        if (method === 'GET' && path === '/api/v1/tenants') {
          await json(route, 200, { items: [{ id: tenant, name: '受控测试租户', home_region: 'local', data_region: 'local', active: true, events_per_second: 1000, burst: 2000, created_at: '2026-11-03T00:00:00Z' }], count: 1 })
          return
        }
        if (method === 'GET' && path === '/api/v1/policies/retention') {
          await json(route, 200, { tenant_id: tenant, hot_days: 1, warm_days: 2, archive_days: 3, retention_class: 'fixture-only' })
          return
        }
        if (method === 'GET') {
          await json(route, 200, { items: [], count: 0 })
          return
        }
        calls.otherWrites += 1
        calls.violations.push(`${method} ${path}`)
        await json(route, 500, { error: { code: 'controlled_unexpected_write' } })
      })
    } catch {
      try { await route.abort('failed') } catch { /* Never expose route or credential diagnostics. */ }
    }
  })

  const token = await loginWithHeading(page, 'admin', '#catalog', '治理目录')
  const tenant = tokenTenant(token)
  await openCatalog(page, tenant)

  const existingRow = page.locator('tbody tr').filter({ hasText: EXISTING_SCHEMA_ID })
  await expect(existingRow).toHaveCount(1)
  await existingRow.focus()
  await page.keyboard.press('Enter')
  await expect(existingRow).toHaveAttribute('aria-selected', 'true')
  await expect(page.getByText(`策略详情：${EXISTING_SCHEMA_ID} v1`, { exact: true })).toBeVisible()

  await page.getByLabel('Schema ID', { exact: true }).fill(SCHEMA_ID)
  await page.getByLabel('事件类型', { exact: true }).fill(SCHEMA_EVENT_TYPE)
  await page.getByLabel('版本', { exact: true }).fill(String(SCHEMA_VERSION))
  await page.getByLabel('必填字段（逗号分隔）', { exact: true }).fill('event_id, actor.id')
  await page.getByLabel('允许的 payload 字段', { exact: true }).fill('resource, object_id, email')
  await page.getByLabel('加密字段', { exact: true }).fill('email')
  await page.getByLabel('可搜索字段', { exact: true }).fill('email')
  const register = page.getByRole('button', { name: '注册 Schema', exact: true })
  await register.click()

  const region = page.getByRole('region', { name: 'Schema 变更结果核对', exact: true })
  await expect(region).toBeVisible()
  await expect(region.getByText(/提交结果未知/)).toBeVisible()
  await expect(page.getByLabel('Schema ID', { exact: true })).toHaveValue(SCHEMA_ID)
  await expect(page.getByLabel('版本', { exact: true })).toHaveValue(String(SCHEMA_VERSION))
  await expect(page.getByLabel('必填字段（逗号分隔）', { exact: true })).toHaveValue('event_id, actor.id')
  await expect(page.getByLabel('允许的 payload 字段', { exact: true })).toHaveValue('resource, object_id, email')
  await expect(page.getByLabel('加密字段', { exact: true })).toHaveValue('email')
  await expect(page.getByLabel('可搜索字段', { exact: true })).toHaveValue('email')
  await expect(register).toBeDisabled()
  await register.dispatchEvent('click')
  await expect.poll(() => calls.schemaPosts).toBe(1)
  await expect(page.getByRole('region', { name: '来源变更结果核对', exact: true })).toHaveCount(0)
  await expect(page.getByLabel('Source ID', { exact: true })).toBeEnabled()

  await region.getByRole('button', { name: '只读核对', exact: true }).click()
  await expect(region.getByText('当前配置不同', { exact: true })).toBeVisible()
  await expect.poll(() => calls.reviewReads).toBe(1)
  const reedit = region.getByRole('button', { name: '重新编辑（不重发）', exact: true })
  await expect(reedit).toBeEnabled()

  await region.getByRole('button', { name: '只读核对', exact: true }).click()
  await expect(region.getByText('当前未发现目标', { exact: true })).toBeVisible()
  await expect.poll(() => calls.reviewReads).toBe(2)

  await region.getByRole('button', { name: '只读核对', exact: true }).click()
  await expect(region.getByText('无法核对当前配置', { exact: true })).toBeVisible()
  await expect.poll(() => calls.reviewReads).toBe(3)
  await expect(region.getByText(REVIEW_PROOF, { exact: true })).toBeVisible()
  await expect(region.getByText(/提交结果未知/)).toBeVisible()

  expect(calls.schemaPosts).toBe(1)
  expect(calls.postQueries).toEqual([tenant])
  expect(calls.postPayloads).toHaveLength(1)
  expect(Object.keys(calls.postPayloads[0]).sort()).toEqual([
    'active',
    'allowed_fields',
    'classification',
    'encrypted_fields',
    'event_type',
    'required_fields',
    'schema_id',
    'searchable_fields',
    'tenant_id',
    'version',
  ])
  expect(calls.postPayloads[0]).toEqual({
    tenant_id: tenant,
    schema_id: SCHEMA_ID,
    version: SCHEMA_VERSION,
    event_type: SCHEMA_EVENT_TYPE,
    required_fields: ['event_id', 'actor.id'],
    allowed_fields: ['resource', 'object_id', 'email'],
    encrypted_fields: ['email'],
    searchable_fields: ['email'],
    classification: 'internal',
    active: true,
  })
  expect(calls.schemaQueries.length).toBeGreaterThanOrEqual(4)
  expect(calls.schemaQueries.every((value) => value === tenant)).toBe(true)
  expect(calls.otherWrites).toBe(0)
  expect(calls.violations).toEqual([])
  await expect(page.getByLabel('Schema ID', { exact: true })).toHaveValue(SCHEMA_ID)

  const persisted = await page.evaluate((secret) => [localStorage, sessionStorage].some((storage) =>
    Object.values(storage).some((value) => String(value).includes(secret))), token)
  expect(persisted).toBe(false)
})
