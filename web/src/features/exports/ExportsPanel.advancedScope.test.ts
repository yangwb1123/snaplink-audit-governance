// @vitest-environment happy-dom
import { afterEach, beforeEach, describe, expect, it, vi, type MockInstance } from 'vitest'
import { mount, tick, unmount } from 'svelte'
import { AuditApi } from '../../api/audit'
import type { EventQuery, ExportJob } from '../../api/types'
import { authState } from '../../auth/store'
import Harness from './ExportsPanel.advancedScope.testHarness.svelte'

const now = new Date('2026-10-25T12:34:56.789Z')
const pairError = 'Payload Field 与 Payload Digest 必须同时填写'
const fields = [
  ['来源系统', 'source_system', 'source.example'], ['事件类型', 'event_type', 'event.example'],
  ['Operation ID', 'operation_id', 'operation/example'], ['Actor ID', 'actor_id', 'actor/example'],
  ['Correlation ID', 'correlation_id', 'correlation/example'], ['结果', 'outcome', 'custom outcome'],
  ['Target ID', 'target_id', 'target/example'], ['Causation ID', 'causation_id', 'cause/example'],
  ['Trace ID', 'trace_id', 'trace/example'], ['Aggregate Type', 'aggregate_type', 'aggregate type'],
  ['Aggregate ID', 'aggregate_id', 'aggregate/example'], ['Stream ID', 'stream_id', 'stream/example'],
  ['Payload Field', 'payload_field', 'customer.email'], ['Payload Digest', 'payload_digest', 'synthetic-export-scope-digest-canary'],
] as const
const emptyQuery: EventQuery = {
  from: new Date(now.getTime() - 86_400_000).toISOString(), to: now.toISOString(), page_size: 1000,
  source_system: '', event_type: '', operation_id: '', actor_id: '', correlation_id: '', outcome: '',
  target_id: '', causation_id: '', trace_id: '', aggregate_type: '', aggregate_id: '', stream_id: '', payload_field: '', payload_digest: '',
}
const fullQuery: EventQuery = { ...emptyQuery, ...Object.fromEntries(fields.map(([, key, value]) => [key, value])) }
let target: HTMLDivElement
let component: ReturnType<typeof mount> | undefined
let fetchMock: MockInstance<typeof fetch>
let create: MockInstance<AuditApi['createExport']>
let lists: MockInstance<AuditApi['listExports']>
let reads: MockInstance<AuditApi['getExport']>
let downloads: MockInstance<AuditApi['downloadExport']>
let cancels: MockInstance<AuditApi['cancelExport']>
let retries: MockInstance<AuditApi['retryExport']>
let posted: EventQuery[]
let historical: EventQuery
let previousConfig: typeof window.__AUDIT_GOVERNANCE_CONFIG__
let previousUrl: string

function login(platform = true, tenantId = 'signed-tenant-not-selector', permissions = ['audit:export:create']): void {
  authState.set({ status: 'authenticated', error: null, session: { subject: 'scope-actor', displayName: 'scope actor',
    accessToken: 'synthetic-export-token', idToken: 'synthetic-id-token', expiresAt: now.getTime() + 100000,
    tenantId, platform, roles: [], permissions: new Set(permissions) } })
}
function response(query: EventQuery, tenantId: string): ExportJob {
  return { id: 'export-aaaaaaaaaaaaaaaa', tenant_id: tenantId, requested_by: 'scope-actor', status: 'completed',
    created_at: now.toISOString(), event_count: 7, query }
}
function json(value: unknown, status = 200): Response {
  return new Response(JSON.stringify(value), { status, headers: { 'Content-Type': 'application/json' } })
}
async function settle(): Promise<void> { await tick(); await tick() }
async function render(tenantId?: string, initialId = ''): Promise<void> {
  component = mount(Harness, { target, props: { tenantId, initialId } }); await settle()
  await vi.waitFor(() => expect(lists).toHaveBeenCalledTimes(1))
}
function button(label: string): HTMLButtonElement {
  const found = [...target.querySelectorAll('button')].find((node) => node.textContent?.trim() === label)
  if (!found) throw new Error(`missing fixture control ${label}`)
  return found
}
function input(label: string): HTMLInputElement {
  const node = [...target.querySelectorAll<HTMLLabelElement>('label[for]')].find((candidate) => candidate.textContent?.trim() === label)
  if (!node) throw new Error(`missing fixture field ${label}`)
  return document.getElementById(node.htmlFor) as HTMLInputElement
}
async function fill(label: string, value: string): Promise<void> {
  const node = input(label); node.value = value; node.dispatchEvent(new Event('input', { bubbles: true })); await settle()
}
async function toggle(): Promise<void> { target.querySelector('summary')!.click(); await settle() }
function forceCreate(): void {
  const node = button('创建范围导出'); const disabled = node.disabled
  node.disabled = false; node.dispatchEvent(new MouseEvent('click', { bubbles: true })); node.disabled = disabled
}
function postCall(): [string, RequestInit] {
  const call = fetchMock.mock.calls.find(([, init]) => init?.method === 'POST')!
  return [String(call[0]), call[1]!]
}

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['Date'] }); vi.setSystemTime(now)
  previousConfig = window.__AUDIT_GOVERNANCE_CONFIG__; previousUrl = window.location.href
  window.__AUDIT_GOVERNANCE_CONFIG__ = { auditApiBaseUrl: '/controlled-audit' }
  login(); posted = []; historical = { ...fullQuery }
  create = vi.spyOn(AuditApi.prototype, 'createExport'); lists = vi.spyOn(AuditApi.prototype, 'listExports')
  reads = vi.spyOn(AuditApi.prototype, 'getExport'); downloads = vi.spyOn(AuditApi.prototype, 'downloadExport')
  cancels = vi.spyOn(AuditApi.prototype, 'cancelExport'); retries = vi.spyOn(AuditApi.prototype, 'retryExport')
  // Every transport is controlled in memory; never forward a request to any server.
  fetchMock = vi.spyOn(globalThis, 'fetch').mockImplementation(async (resource, init) => {
    const url = new URL(String(resource), 'http://synthetic.invalid')
    if (url.pathname === '/controlled-audit/api/v1/exports' && init?.method === 'POST') {
      const query = JSON.parse(String(init.body)) as EventQuery; posted.push(query)
      return json(response(query, url.searchParams.get('tenant_id')!), 202)
    }
    if (url.pathname === '/controlled-audit/api/v1/exports' && !init?.method) return json({ items: [], count: 0 })
    if (url.pathname === '/controlled-audit/api/v1/exports/export-bbbbbbbbbbbbbbbb' && !init?.method) return json({ ...response(historical, 'tenant-a'), id: 'export-bbbbbbbbbbbbbbbb' })
    throw new Error('unexpected controlled export transport')
  })
  target = document.createElement('div'); document.body.append(target)
})
afterEach(async () => {
  if (component) await unmount(component)
  component = undefined; target.remove()
  authState.set({ status: 'anonymous', session: null, error: null })
  window.__AUDIT_GOVERNANCE_CONFIG__ = previousConfig; window.history.replaceState(null, '', previousUrl)
  vi.restoreAllMocks(); vi.useRealTimers()
})

describe('real export parent advanced scope and unchanged API protocol', () => {
  it('rejects field-only without I/O, retains the draft across disclosure, then posts the exact fourteen-predicate body once', async () => {
    await render('tenant-a')
    const storage = [vi.spyOn(Storage.prototype, 'setItem'), vi.spyOn(Storage.prototype, 'getItem')]
    const logs = [vi.spyOn(console, 'log'), vi.spyOn(console, 'info'), vi.spyOn(console, 'warn'), vi.spyOn(console, 'error'), vi.spyOn(console, 'debug')]
    await toggle()
    for (const [label, key, value] of fields) if (key !== 'payload_digest') await fill(label, ` ${value} `)
    expect(input('Payload Digest').type).toBe('password')
    button('创建范围导出').click(); await settle()
    expect(create).not.toHaveBeenCalled(); expect(fetchMock).toHaveBeenCalledTimes(1)
    expect(lists).toHaveBeenCalledTimes(1)
    expect(target.querySelectorAll('[role="alert"]').length).toBeGreaterThan(0)
    expect([...target.querySelectorAll('[role="alert"]')].some((node) => node.textContent?.includes(pairError))).toBe(true)
    expect(target.textContent).not.toContain('请选择有效且非空的导出时间范围')
    for (const [label, key, value] of fields) expect(input(label).value).toBe(key === 'payload_digest' ? '' : ` ${value} `)
    await fill('Payload Digest', ' synthetic-export-scope-digest-canary ')
    await toggle(); expect(target.querySelector('details')!.open).toBe(false)
    await toggle(); expect(target.querySelector('details')!.open).toBe(true)
    expect(input('Payload Digest').value).toBe(' synthetic-export-scope-digest-canary ')
    expect(fetchMock).toHaveBeenCalledTimes(1)
    button('创建范围导出').click(); await settle()
    await vi.waitFor(() => expect(target.textContent).toContain('字段摘要已设置（不展示值）'))
    expect(posted).toEqual([fullQuery])
    expect(create).toHaveBeenCalledTimes(1)
    expect(create.mock.calls[0]).toEqual([fullQuery, 'tenant-a', expect.any(AbortSignal)])
    expect(lists).toHaveBeenCalledTimes(2)
    expect(lists.mock.calls[0]).toEqual([{ status: '', view: 'all', requested_by: '', operation_id: '', cursor: '', page_size: 50 }, 'tenant-a', expect.any(AbortSignal)])
    expect(fetchMock).toHaveBeenCalledTimes(3)
    const [url, init] = postCall()
    expect(url).toBe('/controlled-audit/api/v1/exports?tenant_id=tenant-a')
    expect(init.credentials).toBe('omit')
    expect(new Headers(init.headers).get('Authorization')).toBe('Bearer synthetic-export-token')
    expect(new Headers(init.headers).get('Content-Type')).toBe('application/json')
    expect(JSON.parse(String(init.body))).toEqual(fullQuery)
    for (const text of ['来源 source.example', '类型 event.example', '操作 operation/example', '主体 actor/example', '关联 correlation/example', '结果 custom outcome', '目标 target/example', '因果 cause/example', 'Trace trace/example', '聚合类型 aggregate type', '聚合ID aggregate/example', '流 stream/example', '字段 customer.email']) expect(target.textContent).toContain(text)
    expect(target.textContent).not.toContain('synthetic-export-scope-digest-canary')
    expect(window.location.hash).toBe('#evidence/exports/export-aaaaaaaaaaaaaaaa')
    for (const [resource] of fetchMock.mock.calls) {
      expect(String(resource)).not.toContain('synthetic-export-scope-digest-canary')
      expect(String(resource)).not.toContain('customer.email')
    }
    for (const spy of [...storage, ...logs]) expect(spy).not.toHaveBeenCalled()
    for (const spy of [reads, downloads, cancels, retries]) expect(spy).not.toHaveBeenCalled()
  })

  it.each([['', 'synthetic-orphan-export-canary'], ['field', ' \t'], [' \t', 'synthetic-orphan-export-canary']])(
    'keeps incomplete pair %# out of every API while preserving the raw draft', async (field, digest) => {
      await render('tenant-a'); await toggle(); await fill('Payload Field', field); await fill('Payload Digest', digest)
      forceCreate(); await settle()
      expect(create).not.toHaveBeenCalled(); expect(fetchMock).toHaveBeenCalledTimes(1)
      expect(input('Payload Field').value).toBe(field); expect(input('Payload Digest').value).toBe(digest)
      expect(target.textContent).toContain(pairError)
      expect(target.textContent).not.toContain('synthetic-orphan-export-canary')
    },
  )

  it.each([
    [false, undefined, 'signed-tenant', 'signed-tenant'],
    [true, 'selected-tenant', 'ignored-signed-tenant', 'selected-tenant'],
  ] as const)('keeps base-only defaults and the original signed/platform tenant source %#', async (platform, selector, signedTenant, expectedTenant) => {
    login(platform, signedTenant); await render(selector)
    button('创建范围导出').click(); await settle()
    await vi.waitFor(() => expect(create).toHaveBeenCalledTimes(1))
    expect(create.mock.calls[0]).toEqual([emptyQuery, expectedTenant, expect.any(AbortSignal)])
    expect(posted).toEqual([emptyQuery])
    expect(postCall()[0]).toBe(`/controlled-audit/api/v1/exports?tenant_id=${expectedTenant}`)
    expect(lists.mock.calls[0]?.[1]).toBe(selector)
    expect(lists).toHaveBeenCalledTimes(2)
    expect(reads).not.toHaveBeenCalled()
  })

  it.each(['no permission', 'unselected platform', 'foreign tenant'] as const)('does not change create authorization for %s', async (scope) => {
    if (scope === 'no permission') login(false, 'tenant-a', [])
    if (scope === 'foreign tenant') login(false, 'signed-tenant')
    await render(scope === 'unselected platform' ? undefined : 'tenant-a')
    await toggle(); await fill('Target ID', 'retained-target')
    forceCreate(); await settle()
    expect(create).not.toHaveBeenCalled(); expect(posted).toEqual([])
    expect(input('Target ID').value).toBe('retained-target')
    expect(lists).toHaveBeenCalledTimes(1)
    for (const spy of [reads, downloads, cancels, retries]) expect(spy).not.toHaveBeenCalled()
  })

  it.each([
    { payload_field: 'historical.email', payload_digest: '' },
    { payload_field: '', payload_digest: 'synthetic-historical-export-canary' },
  ])('shows incomplete historical job.query without disclosing an orphan digest %#', async (pair) => {
    historical = { ...fullQuery, ...pair }
    await render('tenant-a', 'export-bbbbbbbbbbbbbbbb')
    await vi.waitFor(() => expect(target.textContent).toContain('字段条件不完整'))
    expect(reads).toHaveBeenCalledWith('export-bbbbbbbbbbbbbbbb', 'tenant-a', expect.any(AbortSignal))
    expect(target.textContent).toContain('目标 target/example')
    expect(target.textContent).not.toContain('synthetic-historical-export-canary')
    if (pair.payload_digest) expect(target.textContent).toContain('字段摘要已设置（不展示值）')
    expect(create).not.toHaveBeenCalled(); expect(downloads).not.toHaveBeenCalled()
  })
})
