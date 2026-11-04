// @vitest-environment happy-dom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { mount, tick, unmount } from 'svelte'
import { get } from 'svelte/store'
import { authState, type AuthState } from '../../auth/store'
import { FACT_EXPECTATION_BOUNDARY, FACT_EXPECTATION_FORMAT, INCOMPLETE_OBSERVATION } from './factExpectation'
import Harness from './FactExpectationPanel.testHarness.svelte'

const manifest = { format: FACT_EXPECTATION_FORMAT, tenant_id: 'platform-local', event_id: 'fixture-external-fact-1', source_system: 'fixture-external.source', event_type: 'fixture.external.security', schema_id: 'fixture.external.security', schema_version: 1, operation_id: 'fixture-operation-1', correlation_id: 'fixture-correlation-1', fact_kind: 'file.created' }
const event = () => ({ ...manifest, payload: { fact_kind: manifest.fact_kind, secret: 'REMOTE PAYLOAD CANARY' }, stream_id: 'synthetic-stream', sequence: 1, hash: 'synthetic-hash' })
const receipt = () => ({ tenant_id: manifest.tenant_id, event_id: manifest.event_id, stream_id: 'synthetic-stream', sequence: 1, hash: 'synthetic-hash', status: 'archived', ledgered_at: 'present-not-date-authentication' })
const source = () => JSON.stringify(manifest)
const localFile = (value = source()) => new File([value], 'PRIVATE-FILENAME-CANARY.json', { type: 'application/x-untrusted' })
function deferred<T>() { let resolve!: (value: T) => void; let reject!: (cause: unknown) => void; const promise = new Promise<T>((yes, no) => { resolve = yes; reject = no }); return { promise, resolve, reject } }
function controlledFile() {
  const file = localFile()
  const nativeRead = file.arrayBuffer.bind(file)
  const queue: Array<{ started: ReturnType<typeof deferred<ArrayBuffer>>; pending: ReturnType<typeof deferred<ArrayBuffer>> }> = []
  const read = vi.spyOn(file, 'arrayBuffer').mockImplementation(() => {
    const next = queue.shift()
    const actual = nativeRead() // Start the real File/Blob arrayBuffer, not just a size mock.
    if (!next) return actual
    void actual.then(next.started.resolve, next.started.reject)
    return next.pending.promise
  })
  const gate = () => {
    const next = { started: deferred<ArrayBuffer>(), pending: deferred<ArrayBuffer>() }
    queue.push(next)
    return next
  }
  return { file, read, gate }
}
let target: HTMLDivElement
let page: ReturnType<typeof mount> | undefined
async function settle() { await tick(); await Promise.resolve(); await tick(); await Promise.resolve(); await tick() }
function region() { return target.querySelector<HTMLElement>('[role="region"][aria-label="外证字段核对"]')! }
function summary() { return region()?.querySelector('[role="status"]')?.textContent }
function button(label: string) {
  const found = [...target.querySelectorAll('button')].find(node => node.textContent === label)
  if (!found) throw new Error('Missing fixed-label test button')
  return found
}
function input() { return target.querySelector<HTMLInputElement>('input[aria-label="选择外证预期清单"]')! }
async function choose(file: File) {
  const control = input()
  Object.defineProperty(control, 'files', { configurable: true, value: [file] })
  control.dispatchEvent(new Event('change', { bubbles: true }))
  await settle()
}
async function click(label = '核对当前字段') { button(label).click(); await settle() }
async function render(initialEvent: unknown = event(), initialReceipt: unknown = receipt()) {
  const mounted = mount(Harness, { target, props: { initialEvent, initialReceipt } })
  page = mounted
  await settle()
  return mounted
}
function login(): AuthState {
  const state: AuthState = { status: 'authenticated', error: null, session: { accessToken: 'synthetic-access', idToken: 'synthetic-id', subject: 'synthetic-operator', displayName: 'synthetic', tenantId: manifest.tenant_id, platform: false, roles: [], permissions: new Set(['audit:event:read']), expiresAt: Date.now() + 100000 } }
  authState.set(state)
  return state
}
function authABA(mode: 'replacement' | 'mutation') {
  const original = get(authState), session = original.session!
  if (mode === 'replacement') {
    authState.set({ ...original, session: { ...session, accessToken: 'other-synthetic-access' } })
    authState.set(original)
  } else {
    const access = session.accessToken
    session.accessToken = 'other-synthetic-access'; authState.set(original)
    session.accessToken = access; authState.set(original)
  }
}

beforeEach(() => {
  vi.restoreAllMocks(); login()
  target = document.createElement('div'); document.body.append(target)
})
afterEach(async () => {
  if (page) await unmount(page)
  page = undefined; target.remove()
  authState.set({ status: 'anonymous', session: null, error: null })
  vi.restoreAllMocks(); vi.unstubAllGlobals(); vi.useRealTimers()
})

describe('local-only accessible fact expectation panel', () => {
  it('captures File and clears native value without reading; explicit native button reads real bytes only once', async () => {
    const fetcher = vi.fn(); vi.stubGlobal('fetch', fetcher)
    const storage = ['getItem', 'setItem', 'removeItem'].map(method => vi.spyOn(Storage.prototype, method as 'setItem'))
    const logs = ['log', 'warn', 'error', 'info', 'debug'].map(method => vi.spyOn(console, method as 'log'))
    const push = vi.spyOn(history, 'pushState'), replace = vi.spyOn(history, 'replaceState')
    await render()
    expect(region()).not.toBeNull(); expect(summary()).toBe('尚未核对')
    expect(region().textContent).toContain(FACT_EXPECTATION_BOUNDARY)
    expect(region().textContent).toContain('Blob.arrayBuffer 不能强行停止')
    expect(region().textContent).toContain('不是服务端停止或回滚')
    const file = localFile(), read = vi.spyOn(file, 'arrayBuffer'), clear = vi.spyOn(input(), 'value', 'set')
    await choose(file)
    expect(clear).toHaveBeenCalledWith(''); expect(input().value).toBe('')
    expect(read).not.toHaveBeenCalled(); expect(summary()).toBe('尚未核对')
    expect(button('核对当前字段').tagName).toBe('BUTTON')
    expect(input().type).toBe('file')
    await click()
    expect(summary()).toBe('所选预期字段一致'); expect(read).toHaveBeenCalledTimes(1)
    expect([...region().querySelectorAll('li')]).toHaveLength(20)
    for (const item of region().querySelectorAll('li')) expect(item.lastElementChild?.textContent).toBe('match')
    for (const canary of ['PRIVATE-FILENAME-CANARY', manifest.event_id, manifest.tenant_id, manifest.operation_id, 'REMOTE PAYLOAD CANARY']) expect(region().outerHTML).not.toContain(canary)
    expect(fetcher).not.toHaveBeenCalled(); expect(storage.every(spy => spy.mock.calls.length === 0)).toBe(true)
    expect(logs.every(spy => spy.mock.calls.length === 0)).toBe(true)
    expect(push).not.toHaveBeenCalled(); expect(replace).not.toHaveBeenCalled()
    expect(target.querySelector('a[download]')).toBeNull()
  })

  it.each(['event', 'receipt'] as const)('one loaded %s is not a complete observation and cannot read even via forced click', async (loaded) => {
    await render(loaded === 'event' ? event() : null, loaded === 'receipt' ? receipt() : null)
    const file = localFile(), read = vi.spyOn(file, 'arrayBuffer')
    expect(region().textContent).toContain(INCOMPLETE_OBSERVATION)
    expect(input().disabled).toBe(true); expect(button('核对当前字段').disabled).toBe(true)
    await choose(file)
    const control = button('核对当前字段'); control.disabled = false; control.dispatchEvent(new MouseEvent('click', { bubbles: true })); await settle()
    expect(read).not.toHaveBeenCalled(); expect(summary()).not.toBe('所选预期字段一致')
  })

  it.each(['anonymous', 'checking', 'expired', 'permission', 'tenant'] as const)('does not authorize a local read with invalid %s context', async kind => {
    const state = get(authState)
    if (kind === 'anonymous') { state.status = 'anonymous'; state.session = null }
    else if (kind === 'checking') state.status = 'checking'
    else if (kind === 'expired') state.session!.expiresAt = Date.now() - 1
    else if (kind === 'permission') state.session!.permissions.clear()
    else state.session!.tenantId = 'other-tenant'
    authState.set(state); await render()
    expect(input().disabled).toBe(true)
    const file = localFile(), read = vi.spyOn(file, 'arrayBuffer'); await choose(file)
    const control = button('核对当前字段'); control.disabled = false; control.dispatchEvent(new MouseEvent('click', { bubbles: true })); await settle()
    expect(read).not.toHaveBeenCalled()
  })

  it.each(['receipt.hash', 'receipt.status', 'event.source_system', 'event.schema_version', 'event.payload.fact_kind'])('shows only closed mismatches for %s', async field => {
    const observed = event(), acknowledged = receipt()
    if (field === 'receipt.hash') acknowledged.hash = 'REMOTE VALUE CANARY'
    else if (field === 'receipt.status') acknowledged.status = 'REMOTE VALUE CANARY'
    else if (field === 'event.source_system') observed.source_system = 'REMOTE VALUE CANARY'
    else if (field === 'event.schema_version') observed.schema_version = 2
    else observed.payload.fact_kind = 'REMOTE VALUE CANARY'
    await render(observed, acknowledged); await choose(localFile()); await click()
    expect(summary()).toBe('所选预期或回执坐标不一致')
    expect(region().outerHTML).not.toContain('REMOTE VALUE CANARY')
    expect(region().textContent).toContain('mismatch')
  })

  it('never renders arbitrary parser/read exceptions, unknown secret keys, filenames, contents, or remote values in the live region', async () => {
    await render()
    await choose(localFile(JSON.stringify({ ...manifest, secret: 'SECRET CONTENT CANARY' }))); await click()
    expect(summary()).toBe('无法核对')
    expect(region().querySelector('ul')).toBeNull()
    const failing = localFile(); vi.spyOn(failing, 'arrayBuffer').mockRejectedValue(new Error('PRIVATE ERROR CANARY /private/path'))
    await choose(failing); await click()
    expect(summary()).toBe('无法核对')
    for (const value of ['SECRET CONTENT CANARY', 'PRIVATE ERROR CANARY', '/private/path', 'PRIVATE-FILENAME-CANARY']) expect(region().outerHTML).not.toContain(value)
    await choose(localFile()); await click(); expect(summary()).toBe('所选预期字段一致')
  })

  it.each([0, 65536, 65537])('uses actual File bytes and declared size at boundary %i', async size => {
    await render()
    const content = size === 0 ? '' : source() + ' '.repeat(size - new TextEncoder().encode(source()).byteLength)
    const file = localFile(content), read = vi.spyOn(file, 'arrayBuffer')
    expect(file.size).toBe(size)
    await choose(file); expect(read).not.toHaveBeenCalled(); await click()
    expect(summary()).toBe(size === 65536 ? '所选预期字段一致' : '无法核对')
    expect(read).toHaveBeenCalledTimes(size === 65536 ? 1 : 0)
  })
  it.each([-1, 0, 1, 65536, 65537, 1.5, NaN, Infinity])('rejects bad or mismatched declared File.size %s against actual arrayBuffer', async size => {
    await render()
    const file = localFile(), read = vi.spyOn(file, 'arrayBuffer')
    Object.defineProperty(file, 'size', { value: size })
    await choose(file); await click()
    expect(summary()).toBe('无法核对')
    expect(read).toHaveBeenCalledTimes(Number.isSafeInteger(size) && size > 0 && size <= 65536 ? 1 : 0)
  })

  it('clears a completed checklist and old file when observations or authentication are replaced', async () => {
    const controls = await render(); const file = localFile(), read = vi.spyOn(file, 'arrayBuffer')
    await choose(file); await click(); expect(summary()).toBe('所选预期字段一致')
    controls.replaceEvent(event()); await settle()
    expect(summary()).toBe('尚未核对'); expect(region().querySelector('ul')).toBeNull(); expect(button('核对当前字段').disabled).toBe(true)
    await choose(localFile()); await click(); authABA('mutation'); await settle()
    expect(summary()).toBe('尚未核对'); expect(region().querySelector('ul')).toBeNull(); expect(button('核对当前字段').disabled).toBe(true)
    expect(read).toHaveBeenCalledTimes(1)
  })
})

describe('publication generation after real File.arrayBuffer has started', () => {
  it.each(['resolve', 'reject'] as const)('preserves cancellation against old %s without any new submission', async finish => {
    await render()
    const old = controlledFile(), pending = old.gate()
    await choose(old.file); await click(); const bytes = await pending.started.promise
    await click('取消本地核对')
    if (finish === 'resolve') pending.pending.resolve(bytes)
    else pending.pending.reject(new Error('OLD PRIVATE ERROR'))
    await settle()
    expect(summary()).toBe('已取消本地核对'); expect(button('核对当前字段').disabled).toBe(true)
    expect(region().querySelector('ul')).toBeNull(); expect(region().textContent).not.toContain('OLD PRIVATE ERROR')
  })

  it.each(['resolve', 'reject'] as const)('keeps a new selection unread against old %s until a new explicit click', async finish => {
    await render()
    const old = controlledFile(), pending = old.gate()
    await choose(old.file); await click(); const bytes = await pending.started.promise
    const fresh = localFile(), read = vi.spyOn(fresh, 'arrayBuffer')
    await choose(fresh)
    if (finish === 'resolve') pending.pending.resolve(bytes)
    else pending.pending.reject(new Error('OLD PRIVATE ERROR'))
    await settle()
    expect(summary()).toBe('尚未核对'); expect(read).not.toHaveBeenCalled()
    expect(region().querySelector('ul')).toBeNull(); expect(button('核对当前字段').disabled).toBe(false)
    await click(); expect(summary()).toBe('所选预期字段一致'); expect(read).toHaveBeenCalledTimes(1)
  })

  it('revokes publication before a best-effort abort throws, without exposing the diagnostic', async () => {
    await render()
    const old = controlledFile(), pending = old.gate()
    await choose(old.file); await click(); const bytes = await pending.started.promise
    vi.spyOn(AbortController.prototype, 'abort').mockImplementation(() => { throw new Error('PRIVATE ABORT CANARY') })
    await click('取消本地核对'); pending.pending.resolve(bytes); await settle()
    expect(summary()).toBe('已取消本地核对'); expect(region().textContent).not.toContain('PRIVATE ABORT CANARY')
  })

  for (const action of ['cancel', 'new-file', 'resubmit'] as const) {
    it.each(['resolve', 'reject'] as const)(`${action}: old %s/finally cannot publish or clear a newer busy run`, async finish => {
      await render()
      const old = controlledFile(), first = old.gate()
      await choose(old.file); await click(); const oldBytes = await first.started.promise
      expect(summary()).toBe('正在本地核对')
      let fresh: ReturnType<typeof controlledFile>
      if (action === 'cancel') {
        await click('取消本地核对'); expect(summary()).toBe('已取消本地核对')
        expect(button('核对当前字段').disabled).toBe(true)
        fresh = controlledFile()
      } else fresh = action === 'resubmit' ? old : controlledFile()
      const second = fresh.gate()
      if (action !== 'resubmit') await choose(fresh.file)
      await click(); const newBytes = await second.started.promise
      expect(summary()).toBe('正在本地核对')
      if (finish === 'resolve') first.pending.resolve(oldBytes)
      else first.pending.reject(new Error('OLD PRIVATE ERROR'))
      await settle()
      expect(summary()).toBe('正在本地核对'); expect(button('取消本地核对')).toBeDefined()
      expect(region().querySelector('ul')).toBeNull()
      second.pending.resolve(newBytes); await settle()
      expect(summary()).toBe('所选预期字段一致')
      expect(region().outerHTML).not.toContain('OLD PRIVATE ERROR')
    })
  }

  for (const action of ['replace-auth', 'mutate-auth', 'event', 'receipt', 'target', 'tenant', 'eventId', 'close', 'unmount'] as const) {
    it.each(['resolve', 'reject'] as const)(`${action}: old %s/finally cannot revive a retired selection or checklist`, async finish => {
      const controls = await render()
      const old = controlledFile(), pending = old.gate()
      await choose(old.file); await click(); const bytes = await pending.started.promise
      expect(summary()).toBe('正在本地核对')
      if (action === 'replace-auth') authABA('replacement')
      else if (action === 'mutate-auth') authABA('mutation')
      else if (action === 'event') controls.replaceEvent(event())
      else if (action === 'receipt') controls.replaceReceipt(receipt())
      else if (action === 'target') controls.replaceTarget()
      else if (action === 'tenant') controls.replaceTenant('other-tenant')
      else if (action === 'eventId') controls.replaceEventId('other-event')
      else if (action === 'close') controls.close()
      else { await unmount(page!); page = undefined }
      await settle()
      if (finish === 'resolve') pending.pending.resolve(bytes)
      else pending.pending.reject(new Error('OLD PRIVATE ERROR'))
      await settle()
      if (action === 'close' || action === 'unmount') expect(region()).toBeNull()
      else {
        expect(summary()).toBe('尚未核对'); expect(region().querySelector('ul')).toBeNull()
        expect(button('核对当前字段').disabled).toBe(true)
      }
      expect(target.textContent).not.toContain('OLD PRIVATE ERROR')
      if (action === 'close') {
        controls.reopen(); await settle(); expect(summary()).toBe('尚未核对'); expect(button('核对当前字段').disabled).toBe(true)
      }
    })
  }

  for (const action of ['replace-auth', 'mutate-auth', 'event', 'receipt', 'target', 'tenant', 'eventId', 'close', 'unmount'] as const) {
    it.each(['resolve', 'reject'] as const)(`${action}: old %s/finally cannot clear busy after explicit context rebind and resubmit`, async finish => {
      let controls = await render()
      const old = controlledFile(), first = old.gate()
      await choose(old.file); await click(); const oldBytes = await first.started.promise
      if (action === 'replace-auth') authABA('replacement')
      else if (action === 'mutate-auth') authABA('mutation')
      else if (action === 'event') controls.replaceEvent(event())
      else if (action === 'receipt') controls.replaceReceipt(receipt())
      else if (action === 'target') controls.replaceTarget()
      else if (action === 'tenant') { controls.replaceTenant('other-tenant'); await settle(); controls.replaceTenant(manifest.tenant_id) }
      else if (action === 'eventId') { controls.replaceEventId('other-event'); await settle(); controls.replaceEventId(manifest.event_id) }
      else if (action === 'close') { controls.close(); await settle(); controls.reopen() }
      else { await unmount(page!); page = undefined; controls = await render() }
      await settle()
      expect(summary()).toBe('尚未核对'); expect(button('核对当前字段').disabled).toBe(true)
      const fresh = controlledFile(), second = fresh.gate()
      await choose(fresh.file); await click(); const freshBytes = await second.started.promise
      if (finish === 'resolve') first.pending.resolve(oldBytes)
      else first.pending.reject(new Error('OLD PRIVATE ERROR'))
      await settle()
      expect(summary()).toBe('正在本地核对'); expect(region().querySelector('ul')).toBeNull()
      expect(button('取消本地核对')).toBeDefined()
      second.pending.resolve(freshBytes); await settle()
      expect(summary()).toBe('所选预期字段一致')
    })
  }

  it.each(['status', 'session', 'accessToken', 'idToken', 'subject', 'tenantId', 'platform', 'roles', 'permissions', 'expiry'] as const)('retires in-place original authentication %s ABA with no automatic read/recompute', async field => {
    await render()
    const old = controlledFile(), pending = old.gate()
    await choose(old.file); await click(); const bytes = await pending.started.promise
    const original = get(authState), session = original.session!
    const restore = () => {
      if (field === 'status') { original.status = 'checking'; authState.set(original); original.status = 'authenticated' }
      else if (field === 'session') { original.session = { ...session }; authState.set(original); original.session = session }
      else if (field === 'roles') { session.roles.push('auditor'); authState.set(original); session.roles.pop() }
      else if (field === 'permissions') { session.permissions.add('audit:operation:read'); authState.set(original); session.permissions.delete('audit:operation:read') }
      else if (field === 'expiry') { const before = session.expiresAt; session.expiresAt--; authState.set(original); session.expiresAt = before }
      else if (field === 'platform') { session.platform = true; authState.set(original); session.platform = false }
      else { const before = session[field]; session[field] = 'different'; authState.set(original); session[field] = before }
      authState.set(original)
    }
    restore(); pending.pending.resolve(bytes); await settle()
    expect(summary()).toBe('尚未核对'); expect(old.read).toHaveBeenCalledTimes(1)
    expect(region().querySelector('ul')).toBeNull(); expect(button('核对当前字段').disabled).toBe(true)
  })

  it.each(['state', 'roles', 'permissions'] as const)('binds equal-valued authentication %s object replacements as distinct generations', async field => {
    await render()
    const old = controlledFile(), pending = old.gate()
    await choose(old.file); await click(); const bytes = await pending.started.promise
    const original = get(authState), session = original.session!
    if (field === 'state') { authState.set({ ...original }); authState.set(original) }
    else if (field === 'roles') {
      const roles = session.roles; session.roles = [...roles]; authState.set(original); session.roles = roles; authState.set(original)
    } else {
      const permissions = session.permissions; session.permissions = new Set(permissions); authState.set(original); session.permissions = permissions; authState.set(original)
    }
    pending.pending.resolve(bytes); await settle()
    expect(summary()).toBe('尚未核对'); expect(old.read).toHaveBeenCalledTimes(1)
    expect(button('核对当前字段').disabled).toBe(true)
  })

  it('does not expire a valid long-lived session at the browser timer clamp', async () => {
    vi.useFakeTimers()
    const state = get(authState); state.session!.expiresAt = Date.now() + 2_147_483_647 + 1000; authState.set(state)
    await render()
    await choose(localFile()); await click(); expect(summary()).toBe('所选预期字段一致')
    await vi.advanceTimersByTimeAsync(2_147_483_647); await settle()
    expect(summary()).toBe('所选预期字段一致')
    await vi.advanceTimersByTimeAsync(1000); await settle()
    expect(summary()).toBe('尚未核对'); expect(button('核对当前字段').disabled).toBe(true)
  })

  it('retires at session expiry and cannot publish a late successful read', async () => {
    vi.useFakeTimers()
    const state = get(authState); state.session!.expiresAt = Date.now() + 100; authState.set(state)
    await render()
    const old = controlledFile(), pending = old.gate()
    await choose(old.file); await click(); const bytes = await pending.started.promise
    await vi.advanceTimersByTimeAsync(100); await settle()
    pending.pending.resolve(bytes); await settle()
    expect(summary()).toBe('尚未核对'); expect(button('核对当前字段').disabled).toBe(true)
    expect(region().textContent).toContain(INCOMPLETE_OBSERVATION)
  })
})
