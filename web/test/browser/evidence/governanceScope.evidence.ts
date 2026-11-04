import { expect, test, type Locator, type Page, type Route } from '@playwright/test'
import { fixtureCall, loginWithHeading } from './identityProduction'
import { serveProductionBuild } from './productionAssets'

// Exact closed scopes for the two independently authorized journeys. Existing
// IdP/account/client grants are prerequisites; no missing grant is supplied.
const EXPORT_SCOPES = [
  'openid',
  'profile',
  'audit:export:create',
  'audit:policy:read',
  'audit:platform:cross_tenant',
] as const
const HOLD_SCOPES = [
  'openid',
  'profile',
  'audit:legal_hold:manage',
  'audit:policy:read',
  'audit:platform:cross_tenant',
] as const

const TENANT = 'platform-local'
const EXPORT_ID = 'export-0123456789abcdef'
const CREATED_HOLD_ID = 'hold-0123456789abcdef'
const EXISTING_HOLD_ID = 'hold-fedcba9876543210'
const CREATED_AT = '2026-11-03T00:00:00Z'
const PAIR_ERROR = 'Payload Field 与 Payload Digest 必须同时填写'
const MASKED_DIGEST = '字段摘要已设置（不展示值）'
const RFC3339 = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/

const BASE_FIELDS = [
  ['来源系统', 'source_system', 'fixture-source'],
  ['事件类型', 'event_type', 'fixture.event'],
  ['Operation ID', 'operation_id', 'fixture-operation'],
  ['Actor ID', 'actor_id', 'fixture-actor'],
  ['Correlation ID', 'correlation_id', 'fixture-correlation'],
  ['结果', 'outcome', 'fixture-outcome'],
] as const
const ADVANCED_FIELDS = [
  ['Target ID', 'target_id', 'fixture-target'],
  ['Causation ID', 'causation_id', 'fixture-causation'],
  ['Trace ID', 'trace_id', 'fixture-trace'],
  ['Aggregate Type', 'aggregate_type', 'fixture-aggregate-type'],
  ['Aggregate ID', 'aggregate_id', 'fixture-aggregate-id'],
  ['Stream ID', 'stream_id', 'fixture-stream-id'],
  ['Payload Field', 'payload_field', 'fixture.payload.field'],
  ['Payload Digest', 'payload_digest', 'synthetic-governance-scope-digest-canary-7f31'],
] as const
const CONDITION_FIELDS = [...BASE_FIELDS, ...ADVANCED_FIELDS] as const
const DIGEST_VALUE = ADVANCED_FIELDS[7][2]
const PAYLOAD_FIELD_VALUE = ADVANCED_FIELDS[6][2]
const CONDITION_VALUES = CONDITION_FIELDS.map(([, , value]) => value)
const SUMMARY_PREFIX: Record<string, string> = {
  source_system: '来源',
  event_type: '类型',
  operation_id: '操作',
  actor_id: '主体',
  correlation_id: '关联',
  outcome: '结果',
  target_id: '目标',
  causation_id: '因果',
  trace_id: 'Trace',
  aggregate_type: '聚合类型',
  aggregate_id: '聚合ID',
  stream_id: '流',
  payload_field: '字段',
}
const EXPECTED_QUERY_KEYS = [...CONDITION_FIELDS.map(([, key]) => key), 'from', 'to', 'page_size'].sort()

const CREATE_EXPORT = '创建范围导出'
const CREATE_HOLD = '创建范围保留'
const EXPORT_HEADING = '证据与治理'
const CREATED_HOLD_NAME = 'synthetic-hold-created'
const CREATED_HOLD_REASON = 'synthetic hold reason'
const EXISTING_HOLD_NAME = 'synthetic-hold-existing'
const EXISTING_DIGEST = 'synthetic-existing-hold-digest-canary-91bc'

interface Calls {
  total: number
  tenants: number
  lists: number
  details: number
  creates: number
  writes: number
  downloads: number
  releases: number
  violations: string[]
  urls: string[]
  bodies: Array<Record<string, unknown>>
  listQueries: string[]
  createQueries: string[]
  detailPaths: string[]
  createdHold?: Record<string, unknown>
}

function fixtureError(): Error {
  return new Error('Governance scope fixture failed; sensitive diagnostics withheld')
}

function emptyCalls(): Calls {
  return {
    total: 0,
    tenants: 0,
    lists: 0,
    details: 0,
    creates: 0,
    writes: 0,
    downloads: 0,
    releases: 0,
    violations: [],
    urls: [],
    bodies: [],
    listQueries: [],
    createQueries: [],
    detailPaths: [],
  }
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
  const tenant = decodeClaims(token).tenant_id ?? decodeClaims(token).tenant
  if (typeof tenant !== 'string' || tenant === '') throw fixtureError()
  return tenant
}

function tokenSubject(token: string): string {
  const subject = decodeClaims(token).sub
  if (typeof subject !== 'string' || subject === '') throw fixtureError()
  return subject
}

function requestIdentity(route: Route): { tenant: string; subject: string } {
  const authorization = route.request().headers().authorization ?? ''
  if (!authorization.startsWith('Bearer ')) throw fixtureError()
  const token = authorization.slice('Bearer '.length)
  const tenant = tokenTenant(token)
  if (tenant !== TENANT) throw fixtureError()
  return { tenant, subject: tokenSubject(token) }
}

async function json(route: Route, status: number, body: unknown): Promise<void> {
  await route.fulfill({
    status,
    contentType: 'application/json',
    headers: { 'Cache-Control': 'no-store' },
    body: JSON.stringify(body),
  })
}

async function unexpected(calls: Calls, route: Route, path: string): Promise<void> {
  const method = route.request().method()
  if (method !== 'GET') calls.writes += 1
  // Only the method and pathname are retained; never query values or headers.
  calls.violations.push(`${method} ${path.slice(0, 128)}`)
  await json(route, 500, { error: { code: 'controlled_unexpected_request' } })
}

function tenant(): Record<string, unknown> {
  return {
    id: TENANT,
    name: 'Platform Local',
    home_region: 'local',
    data_region: 'local',
    active: true,
    events_per_second: 1000,
    burst: 2000,
    created_at: CREATED_AT,
  }
}

function exportSummary(job: Record<string, unknown>): Record<string, unknown> {
  return {
    id: job.id,
    tenant_id: job.tenant_id,
    requested_by: job.requested_by,
    status: job.status,
    created_at: job.created_at,
  }
}

function controlledFilter(overrides: Record<string, string> = {}): Record<string, unknown> {
  const filter: Record<string, unknown> = {
    from: '2026-10-01T00:00:00Z',
    to: '2026-10-31T00:00:00Z',
    page_size: 1000,
  }
  for (const [, key, value] of CONDITION_FIELDS) filter[key] = overrides[key] ?? value
  return filter
}

function existingHold(subject: string): Record<string, unknown> {
  return {
    id: EXISTING_HOLD_ID,
    tenant_id: TENANT,
    name: EXISTING_HOLD_NAME,
    reason: 'synthetic existing hold reason',
    filter: controlledFilter({ payload_digest: EXISTING_DIGEST }),
    created_by: subject,
    created_at: '2026-10-31T00:00:00Z',
  }
}

async function installExportApi(page: Page): Promise<Calls> {
  const calls = emptyCalls()
  let job: Record<string, unknown> | null = null
  await page.route('**/audit-api/**', async (route) => {
    try {
      await fixtureCall(page.request, async () => {
        calls.total += 1
        const method = route.request().method()
        const url = new URL(route.request().url())
        const path = url.pathname.replace(/^\/audit-api/, '')
        calls.urls.push(url.toString())
        const identity = requestIdentity(route)

        if (method === 'GET' && path === '/api/v1/tenants') {
          calls.tenants += 1
          await json(route, 200, { items: [tenant()], count: 1 })
          return
        }
        if (method === 'GET' && path === '/api/v1/exports') {
          if (url.searchParams.get('tenant_id') !== TENANT) throw fixtureError()
          calls.lists += 1
          calls.listQueries.push(url.searchParams.get('tenant_id') ?? '')
          const items = job ? [exportSummary(job)] : []
          await json(route, 200, { items, count: items.length, next_cursor: '' })
          return
        }
        if (method === 'POST' && path === '/api/v1/exports') {
          if (url.searchParams.get('tenant_id') !== TENANT) throw fixtureError()
          calls.creates += 1
          calls.createQueries.push(url.searchParams.get('tenant_id') ?? '')
          const query = route.request().postDataJSON() as Record<string, unknown>
          calls.bodies.push(query)
          job = {
            id: EXPORT_ID,
            tenant_id: TENANT,
            requested_by: identity.subject,
            status: 'completed',
            created_at: CREATED_AT,
            started_at: CREATED_AT,
            finished_at: CREATED_AT,
            event_count: 7,
            digest: 'ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad',
            query,
          }
          await json(route, 202, job)
          return
        }
        if (method === 'GET' && path === `/api/v1/exports/${EXPORT_ID}`) {
          if (url.searchParams.get('tenant_id') !== TENANT || job === null) throw fixtureError()
          calls.details += 1
          calls.detailPaths.push(path)
          await json(route, 200, job)
          return
        }
        if (path.endsWith('/download')) calls.downloads += 1
        await unexpected(calls, route, path)
      })
    } catch {
      try { await route.abort('failed') } catch { /* Never expose route or credential diagnostics. */ }
    }
  })
  page.on('download', () => { calls.downloads += 1 })
  return calls
}

async function installHoldApi(page: Page): Promise<Calls> {
  const calls = emptyCalls()
  await page.route('**/audit-api/**', async (route) => {
    try {
      await fixtureCall(page.request, async () => {
        calls.total += 1
        const method = route.request().method()
        const url = new URL(route.request().url())
        const path = url.pathname.replace(/^\/audit-api/, '')
        calls.urls.push(url.toString())
        const identity = requestIdentity(route)

        if (method === 'GET' && path === '/api/v1/tenants') {
          calls.tenants += 1
          await json(route, 200, { items: [tenant()], count: 1 })
          return
        }
        if (method === 'GET' && path === '/api/v1/legal-holds') {
          if (url.searchParams.get('tenant_id') !== TENANT) throw fixtureError()
          calls.lists += 1
          calls.listQueries.push(url.searchParams.get('tenant_id') ?? '')
          const items = [existingHold(identity.subject)]
          const created = calls.createdHold
          if (created) items.push(created)
          await json(route, 200, { items, count: items.length })
          return
        }
        if (method === 'POST' && path === '/api/v1/legal-holds') {
          if (url.searchParams.get('tenant_id') !== TENANT) throw fixtureError()
          calls.creates += 1
          calls.createQueries.push(url.searchParams.get('tenant_id') ?? '')
          const request = route.request().postDataJSON() as Record<string, unknown>
          calls.bodies.push(request)
          if (typeof request.name !== 'string' || typeof request.reason !== 'string' ||
              !request.filter || typeof request.filter !== 'object' || Array.isArray(request.filter)) {
            throw fixtureError()
          }
          calls.createdHold = {
            id: CREATED_HOLD_ID,
            tenant_id: TENANT,
            name: request.name,
            reason: request.reason,
            filter: request.filter,
            created_by: identity.subject,
            created_at: CREATED_AT,
          }
          await json(route, 201, calls.createdHold)
          return
        }
        if (path.includes('/release')) calls.releases += 1
        await unexpected(calls, route, path)
      })
    } catch {
      try { await route.abort('failed') } catch { /* Never expose route or credential diagnostics. */ }
    }
  })
  page.on('download', () => { calls.downloads += 1 })
  return calls
}

function verifiedToken(token: string): void {
  if (tokenTenant(token) !== TENANT || tokenSubject(token) === '') throw fixtureError()
}

async function chooseTenant(page: Page): Promise<void> {
  const picker = page.getByLabel('租户范围', { exact: true })
  await expect(picker.locator(`option[value="${TENANT}"]`)).toHaveCount(1)
  await expect(picker).toBeEnabled()
  await picker.selectOption(TENANT)
}

async function openExport(page: Page): Promise<{ calls: Calls; token: string }> {
  const calls = await installExportApi(page)
  const token = await loginWithHeading(page, 'admin', '#evidence/exports', EXPORT_HEADING)
  verifiedToken(token)
  await chooseTenant(page)
  await expect(page.getByRole('button', { name: CREATE_EXPORT, exact: true })).toBeVisible()
  return { calls, token }
}

async function openHold(page: Page): Promise<{ calls: Calls; token: string }> {
  const calls = await installHoldApi(page)
  const token = await loginWithHeading(page, 'admin', '#evidence/holds', EXPORT_HEADING)
  verifiedToken(token)
  await chooseTenant(page)
  await expect(page.getByRole('button', { name: CREATE_HOLD, exact: true })).toBeVisible()
  await expect(page.locator('tbody tr').filter({ hasText: EXISTING_HOLD_NAME })).toHaveCount(1)
  return { calls, token }
}

function advancedDetails(page: Page) {
  return page.locator('details').filter({ hasText: '高级范围条件' })
}

async function ensureAdvancedOpen(page: Page) {
  const details = advancedDetails(page)
  await expect(details).toHaveCount(1)
  if (!(await details.evaluate((node) => (node as HTMLDetailsElement).open))) {
    await details.locator('summary').click()
  }
  await expect.poll(() => details.evaluate((node) => (node as HTMLDetailsElement).open)).toBe(true)
  return details
}

async function toggleClosedAndReopen(details: Locator): Promise<void> {
  await details.locator('summary').click()
  await expect.poll(() => details.evaluate((node) => (node as HTMLDetailsElement).open)).toBe(false)
  await details.locator('summary').click()
  await expect.poll(() => details.evaluate((node) => (node as HTMLDetailsElement).open)).toBe(true)
}

async function fillField(page: Page, label: string, value: string): Promise<void> {
  await page.getByLabel(label, { exact: true }).fill(value)
}

async function expectAdvancedValues(page: Page): Promise<void> {
  await expect(page.getByLabel('Payload Digest', { exact: true })).toHaveAttribute('type', 'password')
  for (const [label, , value] of ADVANCED_FIELDS) {
    await expect(page.getByLabel(label, { exact: true })).toHaveValue(` ${value} `)
  }
}

function assertControlledQuery(query: Record<string, unknown>): void {
  expect(Object.keys(query).sort()).toEqual(EXPECTED_QUERY_KEYS)
  expect(query.page_size).toBe(1000)
  for (const [, key, value] of CONDITION_FIELDS) expect(query[key]).toBe(value)
  expect(typeof query.from).toBe('string')
  expect(typeof query.to).toBe('string')
  const from = String(query.from)
  const to = String(query.to)
  expect(from).toMatch(RFC3339)
  expect(to).toMatch(RFC3339)
  expect(Date.parse(from)).toBeLessThan(Date.parse(to))
}

async function expectSummary(summary: Locator): Promise<void> {
  for (const [, key, value] of CONDITION_FIELDS) {
    if (key === 'payload_digest') continue
    await expect(summary).toContainText(`${SUMMARY_PREFIX[key]} ${value}`)
  }
  await expect(summary).toContainText(MASKED_DIGEST)
  await expect(summary).not.toContainText('字段条件不完整')
}

async function persisted(page: Page, secrets: readonly string[]): Promise<boolean> {
  return page.evaluate((values) => {
    const stored = [localStorage, sessionStorage].flatMap((storage) =>
      Object.values(storage).map((value) => String(value)))
    return stored.some((value) => values.some((secret) => value.includes(secret))) ||
      values.some((secret) => window.name.includes(secret)) ||
      values.some((secret) => window.location.href.includes(secret))
  }, secrets)
}

function expectNoSensitiveQuery(calls: Calls, token: string): void {
  for (const value of calls.urls) {
    expect(value).not.toContain(DIGEST_VALUE)
    expect(value).not.toContain(PAYLOAD_FIELD_VALUE)
    expect(value).not.toContain(token)
  }
}

test.describe('export evidence scope', () => {
  test.beforeEach(async ({ page }) => {
    await serveProductionBuild(page, EXPORT_SCOPES)
  })

  test('advanced export scope: pair guard, disclosure preservation, one trimmed fourteen-predicate create and masked completed summary', async ({ page }) => {
    const { calls, token } = await openExport(page)
    await expect(page.getByLabel('Payload Digest', { exact: true })).toHaveAttribute('type', 'password')
    const details = await ensureAdvancedOpen(page)

    for (const [label, key, value] of CONDITION_FIELDS) {
      if (key !== 'payload_digest') await fillField(page, label, ` ${value} `)
    }
    await expect(page.getByLabel('Payload Field', { exact: true })).toHaveValue(` ${PAYLOAD_FIELD_VALUE} `)
    await expect(page.getByLabel('Payload Digest', { exact: true })).toHaveValue('')

    await page.getByRole('button', { name: CREATE_EXPORT, exact: true }).click()
    await expect(page.getByText(PAIR_ERROR, { exact: true }).first()).toBeVisible()
    await expect(page.getByText('请选择有效且非空的导出时间范围', { exact: true })).toHaveCount(0)
    await page.waitForTimeout(100)
    expect(calls.creates).toBe(0)
    expect(calls.bodies).toEqual([])
    expect(calls.writes).toBe(0)
    for (const [label, key, value] of CONDITION_FIELDS) {
      if (key !== 'payload_digest') await expect(page.getByLabel(label, { exact: true })).toHaveValue(` ${value} `)
    }

    await fillField(page, 'Payload Digest', ` ${DIGEST_VALUE} `)
    const beforeToggle = calls.total
    await toggleClosedAndReopen(details)
    await expectAdvancedValues(page)
    for (const [label, , value] of BASE_FIELDS) {
      await expect(page.getByLabel(label, { exact: true })).toHaveValue(` ${value} `)
    }
    expect(calls.total).toBe(beforeToggle)

    await page.getByRole('button', { name: CREATE_EXPORT, exact: true }).click()
    await expect.poll(() => calls.creates).toBe(1)
    await expect.poll(() => calls.details).toBeGreaterThanOrEqual(1)
    await expect(page).toHaveURL(new RegExp(`#evidence/exports/${EXPORT_ID}$`))
    const summary = page.getByText(/^范围：/)
    await expect(summary).toContainText(MASKED_DIGEST)
    await expectSummary(summary)

    expect(calls.bodies).toHaveLength(1)
    assertControlledQuery(calls.bodies[0])
    expect(calls.createQueries).toEqual([TENANT])
    expect(calls.listQueries.length).toBeGreaterThanOrEqual(1)
    expect(calls.listQueries.every((value) => value === TENANT)).toBe(true)
    expect(calls.detailPaths.length).toBeGreaterThanOrEqual(1)
    expect(calls.detailPaths.every((value) => value === `/api/v1/exports/${EXPORT_ID}`)).toBe(true)
    expect(calls.tenants).toBeGreaterThanOrEqual(1)
    expect(calls.writes).toBe(0)
    expect(calls.downloads).toBe(0)
    expect(calls.releases).toBe(0)
    expect(calls.violations).toEqual([])

    const bodyText = await page.locator('body').innerText()
    expect(bodyText).not.toContain(DIGEST_VALUE)
    expect(bodyText).not.toContain('字段条件不完整')
    expectNoSensitiveQuery(calls, token)
    expect(await persisted(page, [token, ...CONDITION_VALUES])).toBe(false)
  })
})

test.describe('legal hold evidence scope', () => {
  test.beforeEach(async ({ page }) => {
    await serveProductionBuild(page, HOLD_SCOPES)
  })

  test('advanced hold scope: digest-only guard, disclosure preservation, one bound create and masked full-filter readback without release', async ({ page }) => {
    const { calls, token } = await openHold(page)
    await expect(page.getByRole('button', { name: '释放', exact: true }).first()).toBeVisible()
    await fillField(page, '名称', ` ${CREATED_HOLD_NAME} `)
    await fillField(page, '原因', ` ${CREATED_HOLD_REASON} `)
    // This journey asserts all fourteen returned conditions below; explicitly
    // supply the six basic predicates too rather than assuming fixture rows
    // prefill a new Hold draft.
    for (const [label, , value] of BASE_FIELDS) await fillField(page, label, ` ${value} `)
    const details = await ensureAdvancedOpen(page)

    for (const [label, , value] of ADVANCED_FIELDS) await fillField(page, label, ` ${value} `)
    await expectAdvancedValues(page)
    await fillField(page, 'Payload Field', '')
    await expect(page.getByLabel('Payload Field', { exact: true })).toHaveValue('')
    await expect(page.getByLabel('Payload Digest', { exact: true })).toHaveValue(` ${DIGEST_VALUE} `)

    await page.getByRole('button', { name: CREATE_HOLD, exact: true }).click()
    await expect(page.getByText(PAIR_ERROR, { exact: true }).first()).toBeVisible()
    await expect(page.getByText('请选择有效且非空的保留时间范围', { exact: true })).toHaveCount(0)
    await page.waitForTimeout(100)
    expect(calls.creates).toBe(0)
    expect(calls.bodies).toEqual([])
    expect(calls.writes).toBe(0)
    await expect(page.getByLabel('名称', { exact: true })).toHaveValue(` ${CREATED_HOLD_NAME} `)
    await expect(page.getByLabel('原因', { exact: true })).toHaveValue(` ${CREATED_HOLD_REASON} `)
    await expect(page.getByLabel('Payload Digest', { exact: true })).toHaveValue(` ${DIGEST_VALUE} `)

    await fillField(page, 'Payload Field', ` ${PAYLOAD_FIELD_VALUE} `)
    const beforeToggle = calls.total
    await toggleClosedAndReopen(details)
    await expectAdvancedValues(page)
    await expect(page.getByLabel('名称', { exact: true })).toHaveValue(` ${CREATED_HOLD_NAME} `)
    await expect(page.getByLabel('原因', { exact: true })).toHaveValue(` ${CREATED_HOLD_REASON} `)
    expect(calls.total).toBe(beforeToggle)

    await page.getByRole('button', { name: CREATE_HOLD, exact: true }).click()
    await expect.poll(() => calls.creates).toBe(1)
    await expect.poll(() => calls.lists).toBeGreaterThanOrEqual(2)
    const createdRow = page.locator('tbody tr').filter({ hasText: CREATED_HOLD_NAME })
    await expect(createdRow).toHaveCount(1)
    await expect(createdRow).toContainText(CREATED_HOLD_REASON)
    await expect(createdRow).toContainText(tokenSubject(token))
    await expectSummary(createdRow)

    expect(calls.bodies).toHaveLength(1)
    const request = calls.bodies[0]
    expect(Object.keys(request).sort()).toEqual(['filter', 'name', 'reason'])
    expect(request.name).toBe(CREATED_HOLD_NAME)
    expect(request.reason).toBe(CREATED_HOLD_REASON)
    const filter = request.filter as Record<string, unknown>
    assertControlledQuery(filter)
    expect(calls.createQueries).toEqual([TENANT])
    expect(calls.listQueries.length).toBeGreaterThanOrEqual(2)
    expect(calls.listQueries.every((value) => value === TENANT)).toBe(true)
    expect(calls.createdHold?.filter).toEqual(filter)
    expect(calls.createdHold?.created_by).toBe(tokenSubject(token))
    expect(calls.createdHold?.tenant_id).toBe(TENANT)
    expect(calls.tenants).toBeGreaterThanOrEqual(1)
    expect(calls.details).toBe(0)
    expect(calls.writes).toBe(0)
    expect(calls.downloads).toBe(0)
    expect(calls.releases).toBe(0)
    expect(calls.violations).toEqual([])

    for (const [label] of CONDITION_FIELDS) {
      await expect(page.getByLabel(label, { exact: true })).toHaveValue('')
    }
    await expect(page.getByLabel('名称', { exact: true })).toHaveValue('')
    await expect(page.getByLabel('原因', { exact: true })).toHaveValue('')
    const bodyText = await page.locator('body').innerText()
    expect(bodyText).not.toContain(DIGEST_VALUE)
    expect(bodyText).not.toContain(EXISTING_DIGEST)
    expectNoSensitiveQuery(calls, token)
    expect(await persisted(page, [token, ...CONDITION_VALUES, EXISTING_DIGEST])).toBe(false)
  })
})
