// @vitest-environment happy-dom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { mount, tick, unmount } from 'svelte'
import { get } from 'svelte/store'
import type { AuditEvent, EventReceipt } from '../api/types'
import { authState } from '../auth/store'
import Detail from './EventDetail.svelte'
import Harness from './EventDetail.expectation.testHarness.svelte'

const { api } = vi.hoisted(() => ({ api: { getEvent: vi.fn(), getReceipt: vi.fn() } }))
vi.mock('../api/useAuditApi', () => ({ useAuditApi: () => api }))
const event = (): AuditEvent => ({ event_id: 'event-a', tenant_id: 'tenant-a', source_system: 'independent.source', event_type: 'external.fact', schema_id: 'external.schema', schema_version: 1, actor: { id: 'actor' }, action: 'observe', outcome: 'success', occurred_at: '', received_at: '', data_classification: 'public', retention_class: 'audit', payload: { marker: 'OLD PRIVATE OBSERVATION' }, stream_id: 'stream-a', sequence: 1, hash: 'hash-a' })
const receipt = (): EventReceipt => ({ event_id: 'event-a', tenant_id: 'tenant-a', status: 'archived', accepted_at: '', ledgered_at: 'present', stream_id: 'stream-a', sequence: 1, hash: 'hash-a' })
function deferred<T>() { let resolve!: (value: T) => void; let reject!: (cause: unknown) => void; const promise = new Promise<T>((yes, no) => { resolve = yes; reject = no }); return { promise, resolve, reject } }
let target: HTMLDivElement
let page: ReturnType<typeof mount> | undefined
async function settle() { await tick(); await Promise.resolve(); await tick() }
function text() { return document.body.textContent ?? '' }
function aba(mode: 'replacement' | 'mutation') {
  const original = get(authState)
  const session = original.session!
  if (mode === 'replacement') {
    authState.set({ ...original, session: { ...session, accessToken: 'replacement-credential', permissions: new Set() } })
    authState.set(original)
  } else {
    const token = session.accessToken
    session.accessToken = 'mutated-credential'
    session.permissions.delete('audit:event:read')
    authState.set(original)
    session.accessToken = token
    session.permissions.add('audit:event:read')
    authState.set(original)
  }
}

beforeEach(() => {
  vi.resetAllMocks()
  authState.set({ status: 'authenticated', session: { accessToken: 'credential-a', idToken: 'identity-a', subject: 'actor', displayName: 'actor', tenantId: 'tenant-a', platform: false, roles: [], permissions: new Set(['audit:event:read']), expiresAt: Date.now() + 100000 }, error: null })
  api.getEvent.mockResolvedValue(event()); api.getReceipt.mockResolvedValue(receipt())
  target = document.createElement('div'); document.body.append(target)
})
afterEach(async () => {
  if (page) await unmount(page)
  page = undefined; target.remove()
  authState.set({ status: 'anonymous', session: null, error: null })
})

const independentManifest = '{"format":"snaplink.audit.fact-expectation.v1","tenant_id":"tenant-a","event_id":"event-a","source_system":"independent.source","event_type":"external.fact","schema_id":"external.schema","schema_version":1}'
function region() { return document.querySelector<HTMLElement>('[role="region"][aria-label="外证字段核对"]')! }
function localSummary() { return region().querySelector('[role="status"]')?.textContent }
function button(label: string, root: ParentNode = document) {
  const found = [...root.querySelectorAll('button')].find(node => node.textContent?.trim() === label)
  if (!found) throw new Error('Missing fixed-label test button')
  return found
}
async function choose(file = new File([independentManifest], 'PRIVATE-DETAIL-FILENAME.json')) {
  const input = region().querySelector<HTMLInputElement>('input[type="file"]')!
  Object.defineProperty(input, 'files', { configurable: true, value: [file] })
  input.dispatchEvent(new Event('change', { bubbles: true })); await settle()
}

describe('existing EventDetail authentication ABA observation retirement', () => {
  it.each(['replacement', 'mutation'] as const)('synchronously retires pending event and receipt after same-turn %s ABA', async (mode) => {
    const oldEvent = deferred<AuditEvent>(), oldReceipt = deferred<EventReceipt>()
    api.getEvent.mockReturnValueOnce(oldEvent.promise); api.getReceipt.mockReturnValueOnce(oldReceipt.promise)
    page = mount(Detail, { target, props: { tenantId: 'tenant-a', eventId: 'event-a', onClose: vi.fn() } }); await settle()
    const eventSignal = api.getEvent.mock.calls[0][2] as AbortSignal
    const receiptSignal = api.getReceipt.mock.calls[0][2] as AbortSignal
    aba(mode)
    expect(api.getEvent).toHaveBeenCalledTimes(1); expect(api.getReceipt).toHaveBeenCalledTimes(1)
    expect(eventSignal.aborted).toBe(true); expect(receiptSignal.aborted).toBe(true)
    oldEvent.resolve(event()); oldReceipt.resolve(receipt()); await settle()
    expect(text()).not.toContain('OLD PRIVATE OBSERVATION')
    expect(text()).not.toContain('archived')
  })

  it.each(['replacement', 'mutation'] as const)('withdraws already loaded observations after same-turn %s ABA without automatic reads', async (mode) => {
    page = mount(Detail, { target, props: { tenantId: 'tenant-a', eventId: 'event-a', onClose: vi.fn() } }); await settle()
    expect(text()).toContain('OLD PRIVATE OBSERVATION'); expect(text()).toContain('archived')
    aba(mode); await settle()
    expect(text()).not.toContain('OLD PRIVATE OBSERVATION'); expect(text()).not.toContain('archived')
    expect(api.getEvent).toHaveBeenCalledTimes(1); expect(api.getReceipt).toHaveBeenCalledTimes(1)
  })
})

describe('EventDetail local expectation wiring and original read protocol', () => {
  it.each(['event', 'receipt'] as const)('starts original parallel reads and requires both when only %s has loaded', async loaded => {
    const pendingEvent = deferred<AuditEvent>(), pendingReceipt = deferred<EventReceipt>()
    api.getEvent.mockReturnValueOnce(pendingEvent.promise); api.getReceipt.mockReturnValueOnce(pendingReceipt.promise)
    page = mount(Detail, { target, props: { tenantId: 'tenant-a', eventId: 'event-a', onClose: vi.fn() } }); await settle()
    expect(api.getEvent).toHaveBeenCalledExactlyOnceWith('event-a', 'tenant-a', expect.any(AbortSignal))
    expect(api.getReceipt).toHaveBeenCalledExactlyOnceWith('event-a', 'tenant-a', expect.any(AbortSignal))
    if (loaded === 'event') pendingEvent.resolve(event()); else pendingReceipt.resolve(receipt())
    await settle()
    expect(region().textContent).toContain('当前缺少完整且有效的事件与回执观察，无法进行本地核对。')
    expect(button('核对当前字段').disabled).toBe(true)
    expect(localSummary()).toBe('尚未核对')
    if (loaded === 'event') pendingReceipt.resolve(receipt()); else pendingEvent.resolve(event())
    await settle(); const file = new File([independentManifest], 'PRIVATE-DETAIL-FILENAME.json'), read = vi.spyOn(file, 'arrayBuffer')
    await choose(file); expect(read).not.toHaveBeenCalled()
    button('核对当前字段').click(); await settle(); await settle()
    expect(localSummary()).toBe('所选预期字段一致'); expect(read).toHaveBeenCalledTimes(1)
    expect(region().textContent).not.toContain('PRIVATE-DETAIL-FILENAME')
    expect(api.getEvent).toHaveBeenCalledTimes(1); expect(api.getReceipt).toHaveBeenCalledTimes(1)
  })

  it('keeps event and receipt failure retries independent and never reads APIs from selection/comparison', async () => {
    api.getEvent.mockRejectedValueOnce(new Error('event-only-controlled-error'))
    page = mount(Detail, { target, props: { tenantId: 'tenant-a', eventId: 'event-a', onClose: vi.fn() } }); await settle()
    expect(button('核对当前字段').disabled).toBe(true)
    button('重试').click(); await settle()
    expect(api.getEvent).toHaveBeenCalledTimes(2); expect(api.getReceipt).toHaveBeenCalledTimes(1)
    await choose(); button('核对当前字段').click(); await settle(); await settle()
    expect(localSummary()).toBe('所选预期字段一致')
    expect(api.getEvent).toHaveBeenCalledTimes(2); expect(api.getReceipt).toHaveBeenCalledTimes(1)
  })

  it.each(['replacement', 'mutation'] as const)('clears local results/files and current observations on loaded authentication %s ABA', async mode => {
    page = mount(Detail, { target, props: { tenantId: 'tenant-a', eventId: 'event-a', onClose: vi.fn() } }); await settle()
    await choose(); button('核对当前字段').click(); await settle(); await settle()
    expect(localSummary()).toBe('所选预期字段一致')
    aba(mode); await settle()
    expect(localSummary()).toBe('尚未核对')
    expect(region().querySelector('ul')).toBeNull(); expect(button('核对当前字段').disabled).toBe(true)
    expect(text()).not.toContain('OLD PRIVATE OBSERVATION')
    expect(api.getEvent).toHaveBeenCalledTimes(1); expect(api.getReceipt).toHaveBeenCalledTimes(1)
  })

  it.each(['resolve', 'reject'] as const)('prevents old local %s/finally after page target replacement while keeping original request coordinates', async finish => {
    const controls = mount(Harness, { target }); page = controls; await settle()
    const file = new File([independentManifest], 'PRIVATE-DETAIL-FILENAME.json')
    const native = file.arrayBuffer.bind(file), started = deferred<ArrayBuffer>(), pending = deferred<ArrayBuffer>()
    vi.spyOn(file, 'arrayBuffer').mockImplementationOnce(() => { void native().then(started.resolve, started.reject); return pending.promise })
    await choose(file); button('核对当前字段').click(); await settle(); const bytes = await started.promise
    expect(localSummary()).toBe('正在本地核对')
    api.getEvent.mockResolvedValue({ ...event(), event_id: 'event-b' }); api.getReceipt.mockResolvedValue({ ...receipt(), event_id: 'event-b' })
    controls.replaceEventId('event-b'); await settle()
    if (finish === 'resolve') pending.resolve(bytes); else pending.reject(new Error('OLD LOCAL ERROR CANARY'))
    await settle()
    expect(localSummary()).toBe('尚未核对'); expect(button('核对当前字段').disabled).toBe(true)
    expect(api.getEvent).toHaveBeenLastCalledWith('event-b', 'tenant-a', expect.any(AbortSignal))
    expect(api.getReceipt).toHaveBeenLastCalledWith('event-b', 'tenant-a', expect.any(AbortSignal))
    expect(api.getEvent).toHaveBeenCalledTimes(2); expect(api.getReceipt).toHaveBeenCalledTimes(2)
    expect(text()).not.toContain('OLD LOCAL ERROR CANARY')
  })

  it('closes/unmounts the local region and ignores late reads without making new API calls', async () => {
    const controls = mount(Harness, { target }); page = controls; await settle()
    const file = new File([independentManifest], 'PRIVATE-DETAIL-FILENAME.json')
    const native = file.arrayBuffer.bind(file), started = deferred<ArrayBuffer>(), pending = deferred<ArrayBuffer>()
    vi.spyOn(file, 'arrayBuffer').mockImplementationOnce(() => { void native().then(started.resolve, started.reject); return pending.promise })
    await choose(file); button('核对当前字段').click(); await settle(); const bytes = await started.promise
    controls.close(); await settle(); pending.resolve(bytes); await settle()
    expect(region()).toBeNull(); expect(text()).not.toContain('所选预期字段一致')
    expect(api.getEvent).toHaveBeenCalledTimes(1); expect(api.getReceipt).toHaveBeenCalledTimes(1)
  })
})
