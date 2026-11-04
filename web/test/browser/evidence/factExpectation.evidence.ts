import { lstatSync, realpathSync } from 'node:fs'
import { basename, isAbsolute } from 'node:path'
import { expect, test, type Page, type Route } from '@playwright/test'
import { fixtureCall, loginWithHeading } from './identityProduction'
import { serveProductionBuild } from './productionAssets'

// Exact closed scope for this profile. Existing IdP/client grants are a
// prerequisite; no missing grant is provisioned or substituted here.
const FACT_EVIDENCE_SCOPES = [
  'openid',
  'profile',
  'audit:event:read',
  'audit:policy:read',
  'audit:platform:cross_tenant',
] as const

const TENANT = 'platform-local'
const EVENT_ID = 'fixture-external-fact-1'
const SOURCE = 'fixture-external.source'
const EVENT_TYPE = 'fixture.external.security'
const SCHEMA_ID = 'fixture.external.security'
const SCHEMA_VERSION = 1
const OPERATION_ID = 'fixture-operation-1'
const CORRELATION_ID = 'fixture-correlation-1'
const FACT_KIND = 'file.created'
const STREAM_ID = 'fixture-external-stream-1'
const SEQUENCE = 1
const HASH = 'a1'.repeat(32)
const MISMATCH_HASH = 'b2'.repeat(32)
const FORMAT = 'snaplink.audit.fact-expectation.v1'
const BOUNDARY = '只比较所选预期与当前事件/回执的观察字段；清单未签名，不证明外部业务操作、relay、签名或全链完整性。'
const CHECKED = '所选预期字段一致'
const MISMATCH = '所选预期或回执坐标不一致'
const UNAVAILABLE = '无法核对'
const CANCELLED = '已取消本地核对'

interface Calls {
  total: number
  writes: number
  queries: number
  eventReads: number
  receiptReads: number
  tenantReads: number
  violations: string[]
}

type FactIo = {
  started: boolean
  resolve: () => void
  reject: (reason?: unknown) => void
}

function fixtureError(): Error {
  return new Error('Fact expectation fixture failed; sensitive diagnostics withheld')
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

function expectationPath(): string {
  const value = process.env.AUDIT_FACT_EXPECTATION_FILE
  if (!value || !isAbsolute(value) || basename(value) !== 'fact-expectation.json') throw fixtureError()
  try {
    const info = lstatSync(value)
    if (!info.isFile() || info.isSymbolicLink() || info.nlink !== 1 ||
        info.size > 65_536 || (info.mode & 0o077) !== 0 ||
        (typeof process.getuid === 'function' && info.uid !== process.getuid()) ||
        realpathSync(value) !== value) {
      throw fixtureError()
    }
  } catch {
    throw fixtureError()
  }
  return value
}

async function json(route: Route, status: number, body: unknown): Promise<void> {
  await route.fulfill({
    status,
    contentType: 'application/json',
    headers: { 'Cache-Control': 'no-store' },
    body: JSON.stringify(body),
  })
}

function syntheticEvent(): Record<string, unknown> {
  return {
    event_id: EVENT_ID,
    tenant_id: TENANT,
    source_system: SOURCE,
    event_type: EVENT_TYPE,
    schema_id: SCHEMA_ID,
    schema_version: SCHEMA_VERSION,
    operation_id: OPERATION_ID,
    correlation_id: CORRELATION_ID,
    occurred_at: '2026-11-03T00:00:00Z',
    received_at: '2026-11-03T00:00:01Z',
    actor: { id: 'fixture-actor', name: 'fixture actor' },
    action: 'create',
    outcome: 'success',
    data_classification: 'internal',
    retention_class: 'standard',
    payload: { fact_kind: FACT_KIND },
    stream_id: STREAM_ID,
    sequence: SEQUENCE,
    hash: HASH,
  }
}

function syntheticReceipt(hash: string): Record<string, unknown> {
  return {
    event_id: EVENT_ID,
    tenant_id: TENANT,
    status: 'archived',
    accepted_at: '2026-11-03T00:00:01Z',
    ledgered_at: '2026-11-03T00:00:02Z',
    indexed_at: '2026-11-03T00:00:03Z',
    archived_at: '2026-11-03T00:00:04Z',
    stream_id: STREAM_ID,
    sequence: SEQUENCE,
    hash,
  }
}

async function installApi(page: Page, receiptHash: string): Promise<Calls> {
  const calls: Calls = {
    total: 0,
    writes: 0,
    queries: 0,
    eventReads: 0,
    receiptReads: 0,
    tenantReads: 0,
    violations: [],
  }
  await page.route('**/audit-api/**', async (route) => {
    try {
      await fixtureCall(page.request, async () => {
        calls.total += 1
        const request = route.request()
        const method = request.method()
        const url = new URL(request.url())
        const path = url.pathname.replace(/^\/audit-api/, '')
        const tenant = url.searchParams.get('tenant_id')
        if (method === 'GET' && path === '/api/v1/tenants') {
          calls.tenantReads += 1
          await json(route, 200, {
            items: [{
              id: TENANT,
              name: 'Platform Local',
              home_region: 'local',
              data_region: 'local',
              active: true,
              events_per_second: 1000,
              burst: 2000,
              created_at: '2026-11-03T00:00:00Z',
            }],
            count: 1,
          })
          return
        }
        if (method === 'POST' && path === '/api/v1/events:query') {
          if (tenant !== TENANT) throw fixtureError()
          calls.queries += 1
          await json(route, 200, { items: [], count: 0, next_cursor: '' })
          return
        }
        if (method === 'GET' && path === `/api/v1/events/${EVENT_ID}`) {
          if (tenant !== TENANT) throw fixtureError()
          calls.eventReads += 1
          await json(route, 200, syntheticEvent())
          return
        }
        if (method === 'GET' && path === `/api/v1/events/${EVENT_ID}/receipt`) {
          if (tenant !== TENANT) throw fixtureError()
          calls.receiptReads += 1
          await json(route, 200, syntheticReceipt(receiptHash))
          return
        }
        if (method !== 'GET' && !(method === 'POST' && path === '/api/v1/events:query')) calls.writes += 1
        calls.violations.push(`${method} ${path}`)
        await json(route, 500, { error: { code: 'controlled_unexpected_request' } })
      })
    } catch {
      try { await route.abort('failed') } catch { /* Never expose route or credential diagnostics. */ }
    }
  })
  return calls
}

async function openFactDetail(page: Page, receiptHash: string): Promise<{ calls: Calls; token: string }> {
  const calls = await installApi(page, receiptHash)
  const token = await loginWithHeading(page, 'admin', `#events/event/${EVENT_ID}`, '审计事件')
  if (tokenTenant(token) !== TENANT) throw fixtureError()
  await expect(page.getByText(EVENT_ID, { exact: true }).first()).toBeVisible()
  await expect(page.getByText('archived', { exact: true }).first()).toBeVisible()
  const region = page.getByRole('region', { name: '外证字段核对', exact: true })
  await expect(region).toBeVisible()
  return { calls, token }
}

function persisted(page: Page, token: string): Promise<boolean> {
  return page.evaluate(([secret, format]) => {
    const values = [localStorage, sessionStorage].flatMap((storage) =>
      Object.values(storage).map((value) => String(value)))
    return values.some((value) => value.includes(secret) || value.includes(format)) ||
      window.name.includes(secret) || window.name.includes(format)
  }, [token, FORMAT] as const)
}

async function installPendingFile(page: Page): Promise<void> {
  await page.evaluate(() => {
    const target = window as unknown as { __factIo?: FactIo }
    const original = File.prototype.arrayBuffer
    const state: FactIo = {
      started: false,
      resolve: () => {},
      reject: () => {},
    }
    target.__factIo = state
    File.prototype.arrayBuffer = function arrayBuffer(this: File): Promise<ArrayBuffer> {
      if (this.name === 'fixture-pending.json') {
        // Invoke the real native File read first. Hold its valid original
        // bytes at the completion boundary, not an unstarted mock read.
        return original.call(this).then((bytes) => {
          state.started = true
          return new Promise<ArrayBuffer>((resolve, reject) => {
            state.resolve = () => resolve(bytes)
            state.reject = reject
          })
        })
      }
      return original.call(this)
    }
  })
}

test.beforeEach(async ({ page }) => {
  await serveProductionBuild(page, FACT_EVIDENCE_SCOPES)
})

test('offline tool artifact matches the exact event and receipt coordinates without an extra API request', async ({ page }) => {
  const { calls, token } = await openFactDetail(page, HASH)
  const region = page.getByRole('region', { name: '外证字段核对', exact: true })
  const path = expectationPath()
  const before = calls.total

  for (const value of [EVENT_ID, TENANT, SOURCE, EVENT_TYPE, OPERATION_ID, CORRELATION_ID, FACT_KIND, STREAM_ID, String(SEQUENCE), HASH]) {
    await expect(page.locator('body')).toContainText(value)
  }

  await region.getByLabel('选择外证预期清单', { exact: true }).setInputFiles(path)
  await region.getByRole('button', { name: '核对当前字段', exact: true }).click()
  await expect(region.getByText(CHECKED, { exact: true }).first()).toBeVisible()
  await expect(region.getByText(BOUNDARY, { exact: true }).first()).toBeVisible()

  expect(calls.total).toBe(before)
  expect(calls.writes).toBe(0)
  expect(calls.violations).toEqual([])
  expect(await page.locator('body').innerText()).not.toContain(basename(path))
  expect(await persisted(page, token)).toBe(false)
})

test('receipt mismatch, unknown secret, hanging read cancellation and late completion never become a match', async ({ page }) => {
  const { calls, token } = await openFactDetail(page, MISMATCH_HASH)
  const region = page.getByRole('region', { name: '外证字段核对', exact: true })
  const path = expectationPath()
  const file = region.getByLabel('选择外证预期清单', { exact: true })
  const check = region.getByRole('button', { name: '核对当前字段', exact: true })
  const before = calls.total
  const secret = 'fixture-unknown-secret-canary-8f61'
  const unknownName = 'fixture-unknown-secret-file.json'

  await file.setInputFiles(path)
  await check.click()
  await expect(region.getByText(MISMATCH, { exact: true }).first()).toBeVisible()
  await expect(region.getByText(CHECKED, { exact: true })).toHaveCount(0)

  await file.setInputFiles({
    name: unknownName,
    mimeType: 'application/json',
    buffer: Buffer.from(JSON.stringify({
      tenant_id: TENANT,
      event_id: EVENT_ID,
      source_system: SOURCE,
      event_type: EVENT_TYPE,
      schema_id: SCHEMA_ID,
      schema_version: SCHEMA_VERSION,
      operation_id: OPERATION_ID,
      correlation_id: CORRELATION_ID,
      fact_kind: FACT_KIND,
      format: FORMAT,
      unknown_secret: secret,
    })),
  })
  await check.click()
  await expect(region.getByText(UNAVAILABLE, { exact: true }).first()).toBeVisible()
  const afterUnknown = await page.locator('body').innerText()
  expect(afterUnknown).not.toContain(secret)
  expect(afterUnknown).not.toContain(unknownName)
  expect(afterUnknown).not.toContain(CHECKED)

  await installPendingFile(page)
  await file.setInputFiles({
    name: 'fixture-pending.json',
    mimeType: 'application/json',
    buffer: Buffer.from(JSON.stringify({
      tenant_id: TENANT,
      event_id: EVENT_ID,
      source_system: SOURCE,
      event_type: EVENT_TYPE,
      schema_id: SCHEMA_ID,
      schema_version: SCHEMA_VERSION,
      operation_id: OPERATION_ID,
      correlation_id: CORRELATION_ID,
      fact_kind: FACT_KIND,
      format: FORMAT,
    })),
  })
  await check.click()
  await expect(region.getByRole('button', { name: '取消本地核对', exact: true })).toBeVisible()
  await expect.poll(() => page.evaluate(() => {
    const target = window as unknown as { __factIo?: FactIo }
    return target.__factIo?.started ?? false
  })).toBe(true)
  await region.getByRole('button', { name: '取消本地核对', exact: true }).click()
  await expect(region.getByText(CANCELLED, { exact: true }).first()).toBeVisible()
  await page.evaluate(() => {
    const target = window as unknown as { __factIo?: FactIo }
    target.__factIo?.resolve()
  })
  await page.waitForTimeout(50)
  await expect(region.getByText(CANCELLED, { exact: true }).first()).toBeVisible()
  await expect(region.getByText('正在本地核对', { exact: true })).toHaveCount(0)

  await file.setInputFiles(path)
  await check.click()
  await expect(region.getByText(MISMATCH, { exact: true }).first()).toBeVisible()

  expect(calls.total).toBe(before)
  expect(calls.writes).toBe(0)
  expect(calls.violations).toEqual([])
  expect(await page.locator('body').innerText()).not.toContain(secret)
  expect(await persisted(page, token)).toBe(false)
})
