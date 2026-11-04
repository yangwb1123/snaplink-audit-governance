// @vitest-environment happy-dom
import { afterEach, beforeEach, describe, expect, it, vi, type MockInstance } from 'vitest'
import { mount, tick, unmount } from 'svelte'
import { AuditApi } from '../../api/audit'
import type { EventQuery, LegalHold } from '../../api/types'
import { authState } from '../../auth/store'
import { HoldCreateOwner } from './createOwner.svelte'
import Harness from './HoldsPanel.advancedScope.testHarness.svelte'

const now = new Date('2026-10-25T12:34:56.789Z')
const pairError = 'Payload Field 与 Payload Digest 必须同时填写'
const fields = [
  ['来源系统', 'source_system', 'source.example'], ['事件类型', 'event_type', 'event.example'],
  ['Operation ID', 'operation_id', 'operation/example'], ['Actor ID', 'actor_id', 'actor/example'],
  ['Correlation ID', 'correlation_id', 'correlation/example'], ['结果', 'outcome', 'custom outcome'],
  ['Target ID', 'target_id', 'target/example'], ['Causation ID', 'causation_id', 'cause/example'],
  ['Trace ID', 'trace_id', 'trace/example'], ['Aggregate Type', 'aggregate_type', 'aggregate type'],
  ['Aggregate ID', 'aggregate_id', 'aggregate/example'], ['Stream ID', 'stream_id', 'stream/example'],
  ['Payload Field', 'payload_field', 'customer.email'], ['Payload Digest', 'payload_digest', 'synthetic-hold-scope-digest-canary'],
] as const
const advancedKeys = ['target_id', 'causation_id', 'trace_id', 'aggregate_type', 'aggregate_id', 'stream_id', 'payload_field', 'payload_digest'] as const
const emptyQuery: EventQuery = {
  from: new Date(now.getTime() - 30 * 86_400_000).toISOString(), to: now.toISOString(), page_size: 1000,
  source_system: '', event_type: '', operation_id: '', actor_id: '', correlation_id: '', outcome: '',
  target_id: '', causation_id: '', trace_id: '', aggregate_type: '', aggregate_id: '', stream_id: '', payload_field: '', payload_digest: '',
}
const fullQuery: EventQuery = { ...emptyQuery, ...Object.fromEntries(fields.map(([, key, value]) => [key, value])) }
type HoldInput = Pick<LegalHold, 'name' | 'reason' | 'filter'>
let target: HTMLDivElement
let component: ReturnType<typeof mount> | undefined
let fetchMock: MockInstance<typeof fetch>
let create: MockInstance<AuditApi['createLegalHold']>
let lists: MockInstance<AuditApi['listLegalHolds']>
let releases: MockInstance<AuditApi['releaseLegalHold']>
let begins: MockInstance<HoldCreateOwner['begin']>
let clears: MockInstance<HoldCreateOwner['clear']>
let uncertain: MockInstance<HoldCreateOwner['uncertain']>
let posted: HoldInput[]
let rows: LegalHold[]
let mismatch: typeof advancedKeys[number] | 'created_by' | undefined
let previousConfig: typeof window.__AUDIT_GOVERNANCE_CONFIG__
let previousUrl: string

function login(platform = true, tenantId = 'signed-tenant-not-selector', permissions = ['audit:legal_hold:manage']): void {
  authState.set({ status: 'authenticated', error: null, session: { subject: 'scope-actor', displayName: 'scope actor',
    accessToken: 'synthetic-hold-token', idToken: 'synthetic-id-token', expiresAt: now.getTime() + 100000,
    tenantId, platform, roles: [], permissions: new Set(permissions) } })
}
function response(request: HoldInput, tenantId: string): LegalHold {
  return { ...request, filter: { ...request.filter }, id: 'hold-aaaaaaaaaaaaaaaa', tenant_id: tenantId,
    created_by: 'scope-actor', created_at: now.toISOString() }
}
function json(value: unknown, status = 200): Response {
  return new Response(JSON.stringify(value), { status, headers: { 'Content-Type': 'application/json' } })
}
async function settle(): Promise<void> { await tick(); await tick() }
async function render(tenantId?: string): Promise<void> {
  component = mount(Harness, { target, props: { tenantId } }); await settle()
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
async function nameDraft(): Promise<void> { await fill('名称', ' synthetic-hold '); await fill('原因', ' synthetic-reason ') }
async function fullDraft(): Promise<void> {
  await nameDraft(); target.querySelector('summary')!.click(); await settle()
  for (const [label, , value] of fields) await fill(label, ` ${value} `)
}
function forceCreate(): void {
  const node = button('创建范围保留'); const disabled = node.disabled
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
  login(); posted = []; rows = []; mismatch = undefined
  create = vi.spyOn(AuditApi.prototype, 'createLegalHold'); lists = vi.spyOn(AuditApi.prototype, 'listLegalHolds')
  releases = vi.spyOn(AuditApi.prototype, 'releaseLegalHold'); begins = vi.spyOn(HoldCreateOwner.prototype, 'begin')
  clears = vi.spyOn(HoldCreateOwner.prototype, 'clear'); uncertain = vi.spyOn(HoldCreateOwner.prototype, 'uncertain')
  // Real adapter serialization/auth headers, with all transport fulfilled in memory.
  fetchMock = vi.spyOn(globalThis, 'fetch').mockImplementation(async (resource, init) => {
    const url = new URL(String(resource), 'http://synthetic.invalid')
    if (url.pathname === '/controlled-audit/api/v1/legal-holds' && init?.method === 'POST') {
      const request = JSON.parse(String(init.body)) as HoldInput; posted.push(request)
      const next = response(request, url.searchParams.get('tenant_id')!)
      if (mismatch === 'created_by') next.created_by = 'different-synthetic-actor'
      else if (mismatch) next.filter[mismatch] = 'mismatched-synthetic-value'
      rows = [next]
      return json(next, 201)
    }
    if (url.pathname === '/controlled-audit/api/v1/legal-holds' && !init?.method) return json({ items: rows, count: rows.length })
    throw new Error('unexpected controlled hold transport')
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

describe('real Hold parent advanced scope with the original create owner', () => {
  it('blocks digest-only before owner.begin, preserves the draft, then accepts a full-query/creator-bound response with one POST', async () => {
    await render('tenant-a')
    await vi.waitFor(() => expect(lists).toHaveBeenCalledTimes(1))
    const storage = [vi.spyOn(Storage.prototype, 'setItem'), vi.spyOn(Storage.prototype, 'getItem')]
    const logs = [vi.spyOn(console, 'log'), vi.spyOn(console, 'info'), vi.spyOn(console, 'warn'), vi.spyOn(console, 'error'), vi.spyOn(console, 'debug')]
    const urlBefore = window.location.href
    await nameDraft(); target.querySelector('summary')!.click(); await settle()
    for (const [label, key, value] of fields) if (key !== 'payload_field') await fill(label, ` ${value} `)
    button('创建范围保留').click(); await settle()
    expect(create).not.toHaveBeenCalled(); expect(begins).not.toHaveBeenCalled()
    expect(fetchMock).toHaveBeenCalledTimes(1); expect(lists).toHaveBeenCalledTimes(1)
    expect(target.textContent).toContain(pairError)
    expect(target.textContent).not.toContain('请选择有效且非空的保留时间范围')
    expect(target.textContent).not.toContain('创建可能已提交')
    expect(input('名称').value).toBe(' synthetic-hold '); expect(input('原因').value).toBe(' synthetic-reason ')
    expect(input('Payload Digest').value).toBe(' synthetic-hold-scope-digest-canary ')
    expect(input('Payload Digest').type).toBe('password')
    await fill('Payload Field', ' customer.email ')
    target.querySelector('summary')!.click(); await settle(); expect(target.querySelector('details')!.open).toBe(false)
    target.querySelector('summary')!.click(); await settle(); expect(target.querySelector('details')!.open).toBe(true)
    for (const [label, , value] of fields) expect(input(label).value).toBe(` ${value} `)
    expect(fetchMock).toHaveBeenCalledTimes(1)
    button('创建范围保留').click(); await settle()
    await vi.waitFor(() => expect(target.querySelector('tbody')!.textContent).toContain('字段摘要已设置（不展示值）'))
    const requested = { name: 'synthetic-hold', reason: 'synthetic-reason', filter: fullQuery }
    expect(posted).toEqual([requested])
    expect(create).toHaveBeenCalledTimes(1)
    expect(create.mock.calls[0]).toEqual([requested, 'tenant-a', expect.any(AbortSignal)])
    expect(begins).toHaveBeenCalledExactlyOnceWith('tenant-a')
    expect(clears).toHaveBeenCalledTimes(1); expect(uncertain).not.toHaveBeenCalled()
    expect(lists).toHaveBeenCalledTimes(2)
    for (const call of lists.mock.calls) expect(call).toEqual(['tenant-a', expect.any(AbortSignal)])
    expect(fetchMock).toHaveBeenCalledTimes(3)
    const [url, init] = postCall()
    expect(url).toBe('/controlled-audit/api/v1/legal-holds?tenant_id=tenant-a')
    expect(init.credentials).toBe('omit')
    expect(new Headers(init.headers).get('Authorization')).toBe('Bearer synthetic-hold-token')
    expect(new Headers(init.headers).get('Content-Type')).toBe('application/json')
    expect(JSON.parse(String(init.body))).toEqual(requested)
    const table = target.querySelector('tbody')!.textContent!
    for (const text of ['来源 source.example', '类型 event.example', '操作 operation/example', '主体 actor/example', '关联 correlation/example', '结果 custom outcome', '目标 target/example', '因果 cause/example', 'Trace trace/example', '聚合类型 aggregate type', '聚合ID aggregate/example', '流 stream/example', '字段 customer.email', 'scope-actor']) expect(table).toContain(text)
    expect(target.textContent).not.toContain('synthetic-hold-scope-digest-canary')
    expect(target.textContent).not.toContain('创建可能已提交')
    expect(input('名称').value).toBe(''); expect(input('原因').value).toBe('')
    for (const [label] of fields) expect(input(label).value).toBe('')
    expect(window.location.href).toBe(urlBefore)
    for (const [resource] of fetchMock.mock.calls) {
      expect(String(resource)).not.toContain('synthetic-hold-scope-digest-canary')
      expect(String(resource)).not.toContain('customer.email')
    }
    for (const spy of [...storage, ...logs]) expect(spy).not.toHaveBeenCalled()
    expect(releases).not.toHaveBeenCalled()
  })

  it.each([['field', ''], ['field', ' \t'], [' \t', 'synthetic-orphan-hold-canary']])(
    'does not begin an owner attempt or clear incomplete pair %#', async (field, digest) => {
      await render('tenant-a'); await nameDraft()
      target.querySelector('summary')!.click(); await settle()
      await fill('Payload Field', field); await fill('Payload Digest', digest)
      forceCreate(); await settle()
      expect(create).not.toHaveBeenCalled(); expect(begins).not.toHaveBeenCalled()
      expect(lists).toHaveBeenCalledTimes(1); expect(fetchMock).toHaveBeenCalledTimes(1)
      expect(input('名称').value).toBe(' synthetic-hold '); expect(input('原因').value).toBe(' synthetic-reason ')
      expect(input('Payload Field').value).toBe(field); expect(input('Payload Digest').value).toBe(digest)
      expect(target.textContent).toContain(pairError)
      expect(target.textContent).not.toContain('创建可能已提交')
      expect(target.textContent).not.toContain('synthetic-orphan-hold-canary')
    },
  )

  it.each([...advancedKeys, 'created_by'] as const)('retains the existing unknown-create barrier when response %s mismatches', async (key) => {
    mismatch = key
    await render('tenant-a'); await fullDraft(); button('创建范围保留').click(); await settle()
    await vi.waitFor(() => expect(target.textContent).toContain('创建可能已提交'))
    expect(target.textContent).toContain('创建结果与当前请求不匹配，请只读刷新核对')
    expect(posted).toEqual([{ name: 'synthetic-hold', reason: 'synthetic-reason', filter: fullQuery }])
    expect(begins).toHaveBeenCalledTimes(1); expect(uncertain).toHaveBeenCalledTimes(1)
    expect(clears).not.toHaveBeenCalled()
    expect(input('Payload Digest').value).toBe(' synthetic-hold-scope-digest-canary ')
    expect(input('名称').value).toBe(' synthetic-hold ')
    expect(button('创建范围保留').disabled).toBe(true)
    expect(button('已核对，开始新草稿').disabled).toBe(true)
    await fill('Target ID', 'edited-after-unknown')
    forceCreate(); await settle()
    expect(create).toHaveBeenCalledTimes(1); expect(lists).toHaveBeenCalledTimes(1)
    expect(fetchMock).toHaveBeenCalledTimes(2); expect(begins).toHaveBeenCalledTimes(1)
    expect(releases).not.toHaveBeenCalled()
    expect(target.textContent).not.toContain('synthetic-hold-scope-digest-canary')
  })

  it.each([
    [false, undefined, 'signed-tenant', 'signed-tenant'],
    [true, 'selected-tenant', 'ignored-signed-tenant', 'selected-tenant'],
  ] as const)('keeps base-only query defaults and the original signed/platform tenant source %#', async (platform, selector, signedTenant, expectedTenant) => {
    login(platform, signedTenant); await render(selector); await nameDraft()
    button('创建范围保留').click(); await settle()
    await vi.waitFor(() => expect(clears).toHaveBeenCalledTimes(1))
    const requested = { name: 'synthetic-hold', reason: 'synthetic-reason', filter: emptyQuery }
    expect(create.mock.calls[0]).toEqual([requested, expectedTenant, expect.any(AbortSignal)])
    expect(posted).toEqual([requested])
    expect(postCall()[0]).toBe(`/controlled-audit/api/v1/legal-holds?tenant_id=${expectedTenant}`)
    expect(lists).toHaveBeenCalledTimes(2)
    for (const call of lists.mock.calls) expect(call).toEqual([expectedTenant, expect.any(AbortSignal)])
    expect(releases).not.toHaveBeenCalled()
  })

  it.each(['no permission', 'unselected platform', 'foreign tenant'] as const)('retains fail-closed scope and disabled new inputs for %s', async (scope) => {
    if (scope === 'no permission') login(false, 'tenant-a', [])
    if (scope === 'foreign tenant') login(false, 'signed-tenant')
    await render(scope === 'unselected platform' ? undefined : 'tenant-a')
    await nameDraft(); target.querySelector('summary')!.click(); await settle()
    for (const [label] of fields.slice(6)) expect(input(label).disabled).toBe(true)
    forceCreate(); await settle()
    expect(create).not.toHaveBeenCalled(); expect(lists).not.toHaveBeenCalled()
    expect(begins).not.toHaveBeenCalled(); expect(releases).not.toHaveBeenCalled()
    expect(fetchMock).not.toHaveBeenCalled()
  })

  it.each([
    { payload_field: 'historical.email', payload_digest: '' },
    { payload_field: '', payload_digest: 'synthetic-historical-hold-canary' },
  ])('shows incomplete historical hold.filter and conceals orphan digests %#', async (pair) => {
    rows = [response({ name: 'historical-hold', reason: 'historical-reason', filter: { ...fullQuery, ...pair } }, 'tenant-a')]
    await render('tenant-a')
    await vi.waitFor(() => expect(target.querySelector('tbody')!.textContent).toContain('字段条件不完整'))
    expect(target.querySelector('tbody')!.textContent).toContain('目标 target/example')
    expect(target.textContent).not.toContain('synthetic-historical-hold-canary')
    if (pair.payload_digest) expect(target.textContent).toContain('字段摘要已设置（不展示值）')
    expect(create).not.toHaveBeenCalled(); expect(releases).not.toHaveBeenCalled()
  })
})
