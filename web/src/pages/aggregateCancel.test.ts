// @vitest-environment happy-dom
import { get } from 'svelte/store'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { mount, tick, unmount } from 'svelte'
import { authState, type AuthState } from '../auth/store'
import type { UserSession } from '../auth/types'
import type { AuditEvent, QueryResult } from '../api/types'
import OperationsPage from './OperationsPage.svelte'
import Harness from './aggregateCancel.testHarness.svelte'
import { eventHash } from './navigation'

const { api, read, calls, contexts, useAuditApi } = vi.hoisted(() => {
  type Captured = { args: unknown[]; signal?: AbortSignal }
  const calls: Captured[] = []
  const contexts: Array<{ signal?: AbortSignal } | undefined> = []
  const read = vi.fn()
  const api = {
    getOperation: vi.fn(),
    getOperationTimeline: vi.fn(),
    replayOperation: vi.fn(),
    getAggregateTimeline: vi.fn((...args: unknown[]) => {
      const context = contexts.shift()
      calls.push({ args, signal: context?.signal })
      return read(...args)
    }),
  }
  const useAuditApi = vi.fn((context?: { signal?: AbortSignal }) => {
    contexts.push(context)
    return api
  })
  return { api, read, calls, contexts, useAuditApi }
})
vi.mock('../api/useAuditApi', () => ({ useAuditApi }))

let target: HTMLDivElement
let component: ReturnType<typeof mount> | undefined

function session(
  token = 'token-a',
  tenantId = 'tenant-a',
  permissions = ['audit:operation:read', 'audit:event:read'],
): UserSession {
  return {
    accessToken: token,
    idToken: `id-${token}`,
    expiresAt: Date.now() + 100_000,
    subject: 'actor',
    displayName: 'actor',
    tenantId,
    roles: [],
    permissions: new Set(permissions),
    platform: false,
  }
}

function authenticated(current = session()): AuthState {
  return { status: 'authenticated', session: current, error: null }
}

function deferred<T>() {
  let resolve!: (value: T) => void
  let reject!: (cause: unknown) => void
  const promise = new Promise<T>((done, fail) => {
    resolve = done
    reject = fail
  })
  return { promise, resolve, reject }
}

function auditEvent(id: string, version = 1, tenant = 'tenant-a'): AuditEvent {
  return {
    event_id: id,
    tenant_id: tenant,
    aggregate_type: 'file',
    aggregate_id: 'file-9',
    aggregate_version: version,
    source_system: 'aero-vault',
    event_type: 'file.downloaded',
    schema_id: 'audit.event',
    schema_version: 1,
    occurred_at: '2026-10-01T00:00:00Z',
    received_at: '2026-10-01T00:00:01Z',
    actor: { id: 'alice' },
    action: `step-${id}`,
    outcome: 'success',
    data_classification: 'internal',
    retention_class: 'standard',
  }
}

function page(items: AuditEvent[], count = items.length, nextCursor?: string): QueryResult {
  return nextCursor === undefined
    ? { items, count }
    : { items, count, next_cursor: nextCursor }
}

function resetReads(): void {
  read.mockReset()
  read.mockResolvedValue(page([]))
  api.getAggregateTimeline.mockClear()
  api.getOperation.mockClear()
  api.getOperationTimeline.mockClear()
  api.replayOperation.mockClear()
  useAuditApi.mockClear()
  calls.length = 0
  contexts.length = 0
}

async function settle(): Promise<void> {
  await tick()
  await Promise.resolve()
  await tick()
  await Promise.resolve()
  await tick()
}

function mountHarness(): void {
  component = mount(Harness, { target, props: { tenantId: 'tenant-a', initialType: 'file', initialId: 'file-9' } })
}

function mountOperationsAt(hash: string): void {
  window.history.replaceState(null, '', hash)
  component = mount(OperationsPage, { target, props: { tenantId: 'tenant-a' } })
}

function button(label: string, scope: ParentNode = target): HTMLButtonElement {
  const found = [...scope.querySelectorAll('button')].find(node => node.textContent?.trim() === label)
  if (!found) throw new Error(`missing button ${label}`)
  return found as HTMLButtonElement
}

function buttonMaybe(label: string, scope: ParentNode = target): HTMLButtonElement | undefined {
  return [...scope.querySelectorAll('button')].find(node => node.textContent?.trim() === label) as
    | HTMLButtonElement
    | undefined
}

function loadingLabels(): string[] {
  return [...target.querySelectorAll('.loading-block[role="status"]')]
    .map(node => node.lastElementChild?.textContent?.trim() ?? '')
}

function inputAt(index: number, value: string): void {
  const node = target.querySelectorAll('input')[index] as HTMLInputElement
  node.value = value
  node.dispatchEvent(new Event('input', { bubbles: true }))
}

function enter(): void {
  target.querySelectorAll('input')[1].dispatchEvent(new KeyboardEvent('keydown', { key: 'Enter', bubbles: true }))
}

function signalFor(index = 0): AbortSignal {
  const signal = calls[index]?.signal
  if (!(signal instanceof AbortSignal)) throw new Error(`missing signal for aggregate read ${index}`)
  return signal
}

function displayedOrder(): string[] {
  const text = target.textContent ?? ''
  return ['one', 'two', 'three', 'four', 'obsolete']
    .filter(id => text.includes(`step-${id}`))
    .sort((a, b) => text.indexOf(`step-${a}`) - text.indexOf(`step-${b}`))
}

function cursorOf(call: unknown[]): string {
  return (call[2] as { cursor: string }).cursor
}

function aggregateOptions(cursor: string, tenantId = 'tenant-a') {
  return { pageSize: 200, cursor, tenantId }
}

beforeEach(() => {
  resetReads()
  authState.set({ status: 'anonymous', session: null, error: null })
  target = document.createElement('div')
  document.body.append(target)
})

afterEach(async () => {
  if (component) await unmount(component)
  component = undefined
  target.remove()
  window.history.replaceState(null, '', '#')
  authState.set({ status: 'anonymous', session: null, error: null })
  vi.restoreAllMocks()
})

describe('aggregate first-page cancellation', () => {
  it('cancels a pending first page as a non-error state and retries explicitly', async () => {
    const first = deferred<QueryResult>()
    read.mockReturnValueOnce(first.promise)
    mountHarness()
    await settle()

    expect(calls).toHaveLength(1)
    expect(signalFor(0).aborted).toBe(false)
    expect(loadingLabels()).toEqual(['正在读取聚合历史…'])

    button('取消等待').click()
    await settle()

    expect(signalFor(0).aborted).toBe(true)
    expect(loadingLabels()).toEqual([])
    expect(target.textContent).toContain('已取消等待')
    expect(target.textContent).not.toContain('请求失败')
    expect(target.textContent).not.toContain('obsolete')
    expect(button('查询对象历史').disabled).toBe(false)

    const retry = deferred<QueryResult>()
    read.mockReturnValueOnce(retry.promise)
    button('重试').click()
    await settle()

    expect(calls).toHaveLength(2)
    expect(api.getAggregateTimeline).toHaveBeenLastCalledWith('file', 'file-9', aggregateOptions(''))
    expect(signalFor(1)).not.toBe(signalFor(0))
    expect(signalFor(1).aborted).toBe(false)
    expect(loadingLabels()).toEqual(['正在读取聚合历史…'])

    retry.resolve(page([auditEvent('two', 2), auditEvent('one', 1)], 2))
    await settle()
    expect(displayedOrder()).toEqual(['two', 'one'])
    expect(target.textContent).toContain('已显示 2 / 共 2')
    expect(loadingLabels()).toEqual([])
  })

  it.each(
    (['success', 'failure'] as const).flatMap(stale => (
      (['while retry waits', 'after retry completes'] as const).map(arrival => ({ stale, arrival }))
    )),
  )(
    'ignores a stale first-page $stale arriving $arrival without clearing the retry busy state',
    async ({ stale, arrival }) => {
      const old = deferred<QueryResult>()
      read.mockReturnValueOnce(old.promise)
      mountHarness()
      await settle()
      const oldSignal = signalFor(0)
      button('取消等待').click()
      await settle()
      expect(oldSignal.aborted).toBe(true)

      const fresh = deferred<QueryResult>()
      read.mockReturnValueOnce(fresh.promise)
      button('重试').click()
      await settle()
      const freshSignal = signalFor(1)
      expect(freshSignal.aborted).toBe(false)
      expect(loadingLabels()).toEqual(['正在读取聚合历史…'])

      const settleOld = (): void => {
        if (stale === 'success') old.resolve(page([auditEvent('obsolete', 9)], 987654, 'obsolete-cursor'))
        else old.reject(new Error('obsolete aggregate failure'))
      }

      if (arrival === 'while retry waits') {
        settleOld()
        await settle()
        expect(loadingLabels()).toEqual(['正在读取聚合历史…'])
        expect(target.textContent).not.toContain('obsolete')
        expect(target.textContent).not.toContain('obsolete aggregate failure')
      }

      fresh.resolve(page([auditEvent('one', 1)], 1))
      await settle()
      expect(displayedOrder()).toEqual(['one'])
      expect(loadingLabels()).toEqual([])

      if (arrival === 'after retry completes') {
        const before = target.textContent
        settleOld()
        await settle()
        expect(target.textContent).toBe(before)
        expect(loadingLabels()).toEqual([])
      }
      expect(target.textContent).not.toContain('obsolete')
      expect(target.textContent).not.toContain('obsolete aggregate failure')
      expect(calls).toHaveLength(2)
    },
  )
})

describe('aggregate next-page append completion', () => {
  it.each(['cursor-2', 'none'] as const)(
    'releases busy after appending a page with a %s successor cursor',
    async (nextCursorName) => {
      const nextCursor = nextCursorName === 'none' ? undefined : nextCursorName
      read.mockReset()
        .mockResolvedValueOnce(page([auditEvent('one', 1)], 3, 'cursor-1'))
        .mockResolvedValueOnce(page([auditEvent('two', 2)], 3, nextCursor))
      mountHarness()
      await settle()
      expect(button('加载下一页').disabled).toBe(false)

      button('加载下一页').click()
      await settle()
      expect(displayedOrder()).toEqual(['one', 'two'])
      expect(target.textContent).toContain('已显示 2 / 共 3')
      expect(loadingLabels()).toEqual([])
      expect(button('查询对象历史').disabled).toBe(false)

      if (nextCursor) {
        expect(button('加载下一页').disabled).toBe(false)
        const third = deferred<QueryResult>()
        read.mockReturnValueOnce(third.promise)
        button('加载下一页').click()
        await settle()
        expect(api.getAggregateTimeline).toHaveBeenLastCalledWith('file', 'file-9', aggregateOptions('cursor-2'))
        button('取消加载下一页').click()
        await settle()
        expect(signalFor(2).aborted).toBe(true)
        expect(displayedOrder()).toEqual(['one', 'two'])
        expect(button('加载下一页').disabled).toBe(false)
        third.resolve(page([auditEvent('obsolete', 9)], 987654, 'obsolete-cursor'))
        await settle()
        expect(displayedOrder()).toEqual(['one', 'two'])
        expect(target.textContent).not.toContain('987654')
      } else {
        expect(buttonMaybe('加载下一页')).toBeUndefined()
        expect(loadingLabels()).toEqual([])
      }
    },
  )
})

describe('aggregate next-page cancellation', () => {
  it.each(['success', 'failure'] as const)(
    'preserves loaded order, count and the same cursor when a next-page $stale arrives after cancel',
    async stale => {
      const oldNext = deferred<QueryResult>()
      read.mockReset()
        .mockResolvedValueOnce(page([auditEvent('two', 2), auditEvent('one', 1)], 3, 'cursor-1'))
        .mockReturnValueOnce(oldNext.promise)
      mountHarness()
      await settle()
      expect(displayedOrder()).toEqual(['two', 'one'])
      expect(button('加载下一页').disabled).toBe(false)

      button('加载下一页').click()
      await settle()
      const oldSignal = signalFor(1)
      expect(oldSignal.aborted).toBe(false)
      button('取消加载下一页').click()
      await settle()

      expect(oldSignal.aborted).toBe(true)
      expect(displayedOrder()).toEqual(['two', 'one'])
      expect(target.textContent).toContain('已显示 2 / 共 3')
      expect(target.textContent).toContain('已取消下一次分页读取')
      expect(button('加载下一页').disabled).toBe(false)
      expect(calls).toHaveLength(2)
      expect(api.getAggregateTimeline.mock.calls[0]).toEqual([
        'file', 'file-9', aggregateOptions(''),
      ])

      if (stale === 'success') {
        oldNext.resolve(page([auditEvent('obsolete', 9)], 987654, 'obsolete-cursor'))
      } else {
        oldNext.reject(new Error('obsolete page failure'))
      }
      await settle()
      expect(displayedOrder()).toEqual(['two', 'one'])
      expect(target.textContent).not.toContain('obsolete')
      expect(target.textContent).not.toContain('987654')
      expect(target.textContent).not.toContain('obsolete page failure')
      expect(target.textContent).toContain('已显示 2 / 共 3')

      const freshNext = deferred<QueryResult>()
      read.mockReturnValueOnce(freshNext.promise)
      button('加载下一页').click()
      await settle()
      expect(calls).toHaveLength(3)
      expect(api.getAggregateTimeline.mock.calls.slice(1)).toEqual([
        ['file', 'file-9', aggregateOptions('cursor-1')],
        ['file', 'file-9', aggregateOptions('cursor-1')],
      ])
      const freshSignal = signalFor(2)
      expect(freshSignal).not.toBe(oldSignal)
      expect(freshSignal.aborted).toBe(false)

      freshNext.resolve(page([auditEvent('four', 4), auditEvent('three', 3)], 4))
      await settle()
      expect(displayedOrder()).toEqual(['two', 'one', 'four', 'three'])
      expect(target.textContent).toContain('已显示 4 / 共 4')
      expect(api.getAggregateTimeline.mock.calls.filter(call => cursorOf(call) === '')).toHaveLength(1)
    },
  )

  it.each(
    (['success', 'failure'] as const).flatMap(stale => (
      (['while retry waits', 'after retry completes'] as const).map(arrival => ({ stale, arrival }))
    )),
  )(
    'does not let a stale next-page $stale or finally clear a same-cursor retry $arrival',
    async ({ stale, arrival }) => {
      const oldNext = deferred<QueryResult>()
      const freshNext = deferred<QueryResult>()
      read.mockReset()
        .mockResolvedValueOnce(page([auditEvent('two', 2), auditEvent('one', 1)], 3, 'cursor-1'))
        .mockReturnValueOnce(oldNext.promise)
        .mockReturnValueOnce(freshNext.promise)
      mountHarness()
      await settle()
      button('加载下一页').click()
      await settle()
      button('取消加载下一页').click()
      await settle()
      button('加载下一页').click()
      await settle()
      expect(signalFor(2).aborted).toBe(false)
      expect(target.textContent).toContain('加载中…')
      expect(button('加载中…').disabled).toBe(true)

      const settleOld = (): void => {
        if (stale === 'success') oldNext.resolve(page([auditEvent('obsolete', 9)], 987654, 'obsolete-cursor'))
        else oldNext.reject(new Error('obsolete page failure'))
      }

      if (arrival === 'while retry waits') {
        settleOld()
        await settle()
        expect(target.textContent).toContain('加载中…')
        expect(button('加载中…').disabled).toBe(true)
        expect(target.textContent).not.toContain('obsolete')
        expect(target.textContent).not.toContain('obsolete page failure')
        expect(loadingLabels()).toEqual([])
      }

      freshNext.resolve(page([auditEvent('four', 4), auditEvent('three', 3)], 4))
      await settle()
      expect(displayedOrder()).toEqual(['two', 'one', 'four', 'three'])
      expect(buttonMaybe('加载下一页')).toBeUndefined()
      expect(button('查询对象历史').disabled).toBe(false)

      if (arrival === 'after retry completes') {
        const before = target.textContent
        settleOld()
        await settle()
        expect(target.textContent).toBe(before)
      }
      expect(target.textContent).not.toContain('obsolete')
      expect(target.textContent).not.toContain('obsolete page failure')
      expect(button('查询对象历史').disabled).toBe(false)
      expect(api.getAggregateTimeline.mock.calls.filter(call => cursorOf(call) === '')).toHaveLength(1)
      expect(api.getAggregateTimeline).toHaveBeenCalledTimes(3)
    },
  )
})

describe('aggregate context changes', () => {
  it.each([{ field: 'type', index: 0, value: 'order' }, { field: 'id', index: 1, value: 'file-8' }] as const)(
    'aborts a pending first page when the edited $field changes and waits for an explicit query',
    async ({ index, value }) => {
      const old = deferred<QueryResult>()
      const fresh = deferred<QueryResult>()
      read.mockReturnValueOnce(old.promise).mockReturnValueOnce(fresh.promise)
      mountHarness()
      await settle()
      const oldSignal = signalFor(0)
      expect(oldSignal.aborted).toBe(false)

      inputAt(index, value)
      await settle()
      expect(oldSignal.aborted).toBe(true)
      expect(calls).toHaveLength(1)
      expect(loadingLabels()).toEqual([])
      expect(target.querySelector('.aggregate-result')).toBeNull()

      enter()
      await settle()
      expect(calls).toHaveLength(2)
      const expectedType = index === 0 ? 'order' : 'file'
      const expectedId = index === 1 ? 'file-8' : 'file-9'
      expect(api.getAggregateTimeline).toHaveBeenLastCalledWith(
        expectedType,
        expectedId,
        aggregateOptions(''),
      )
      expect(signalFor(1).aborted).toBe(false)

      old.resolve(page([auditEvent('obsolete', 9)], 987654))
      await settle()
      expect(target.textContent).not.toContain('obsolete')
      fresh.resolve(page([auditEvent('one', 1)], 1))
      await settle()
      expect(displayedOrder()).toEqual(['one'])
      expect(loadingLabels()).toEqual([])
    },
  )

  it('withdraws pending reads on props A → B → A without starting a new read', async () => {
    const firstA = deferred<QueryResult>()
    const secondB = deferred<QueryResult>()
    const finalA = deferred<QueryResult>()
    read.mockReturnValueOnce(firstA.promise)
      .mockReturnValueOnce(secondB.promise)
      .mockReturnValueOnce(finalA.promise)
    mountHarness()
    await settle()
    const firstSignal = signalFor(0)

    button('切换到租户 B').click()
    await settle()
    expect(firstSignal.aborted).toBe(true)
    expect(calls).toHaveLength(1)

    button('初始类型改为 order').click()
    button('初始 ID 改为 B').click()
    await settle()
    expect(calls).toHaveLength(1)
    expect(loadingLabels()).toEqual([])
    expect(button('查询对象历史').disabled).toBe(false)

    enter()
    await settle()
    expect(calls).toHaveLength(2)
    expect(api.getAggregateTimeline).toHaveBeenLastCalledWith('order', 'file-8', aggregateOptions('', 'tenant-b'))
    const secondSignal = signalFor(1)
    expect(secondSignal.aborted).toBe(false)

    button('切换到租户 A').click()
    await settle()
    expect(secondSignal.aborted).toBe(true)
    expect(calls).toHaveLength(2)
    expect(target.querySelector('.aggregate-result')).toBeNull()

    button('初始类型恢复 file').click()
    button('初始 ID 恢复 A').click()
    await settle()
    expect(calls).toHaveLength(2)

    enter()
    await settle()
    expect(calls).toHaveLength(3)
    expect(api.getAggregateTimeline).toHaveBeenLastCalledWith('file', 'file-9', aggregateOptions('', 'tenant-a'))
    firstA.resolve(page([auditEvent('obsolete', 9)], 987654))
    secondB.resolve(page([auditEvent('obsolete', 8)], 987654))
    await settle()
    expect(target.textContent).not.toContain('obsolete')
    finalA.resolve(page([auditEvent('one', 1)], 1))
    await settle()
    expect(displayedOrder()).toEqual(['one'])
    expect(loadingLabels()).toEqual([])
  })

  it('aborts stale route reads and commits only the current aggregate deep link', async () => {
    const firstA = deferred<QueryResult>()
    const secondB = deferred<QueryResult>()
    const currentA = deferred<QueryResult>()
    read.mockReset()
      .mockReturnValueOnce(firstA.promise)
      .mockReturnValueOnce(secondB.promise)
      .mockReturnValueOnce(currentA.promise)
    mountOperationsAt('#operations/aggregate/file/file-9')
    await settle()
    const routeA = signalFor(0)
    expect(routeA.aborted).toBe(false)

    window.history.replaceState(null, '', '#operations/aggregate/file/file-8')
    window.dispatchEvent(new HashChangeEvent('hashchange'))
    await settle()
    expect(routeA.aborted).toBe(true)
    expect(api.getAggregateTimeline).toHaveBeenLastCalledWith('file', 'file-8', aggregateOptions(''))
    const routeB = signalFor(1)
    expect(routeB.aborted).toBe(false)

    window.history.replaceState(null, '', '#operations/aggregate/file/file-9')
    window.dispatchEvent(new HashChangeEvent('hashchange'))
    await settle()
    expect(routeB.aborted).toBe(true)
    expect(api.getAggregateTimeline).toHaveBeenLastCalledWith('file', 'file-9', aggregateOptions(''))
    const currentSignal = signalFor(2)
    expect(currentSignal.aborted).toBe(false)

    firstA.resolve(page([auditEvent('obsolete', 9)], 987654))
    secondB.resolve(page([auditEvent('obsolete', 8)], 987654))
    await settle()
    expect(target.textContent).not.toContain('obsolete')
    expect(target.textContent).not.toContain('987654')
    currentA.resolve(page([auditEvent('one', 1)], 1))
    await settle()
    expect(displayedOrder()).toEqual(['one'])
    expect(api.getAggregateTimeline).toHaveBeenCalledTimes(3)
    expect(api.getOperation).not.toHaveBeenCalled()
    expect(api.getOperationTimeline).not.toHaveBeenCalled()
    expect(api.replayOperation).not.toHaveBeenCalled()
  })

  it('fences a synchronous auth A → B → original A batch without a tick or automatic request', async () => {
    const original = authenticated(session('token-a'))
    authState.set(original)
    const firstA = deferred<QueryResult>()
    const secondB = deferred<QueryResult>()
    const finalA = deferred<QueryResult>()
    read.mockReturnValueOnce(firstA.promise)
      .mockReturnValueOnce(secondB.promise)
      .mockReturnValueOnce(finalA.promise)
    mountHarness()
    await settle()
    const initialSignal = signalFor(0)

    authState.set(authenticated(session('token-b', 'tenant-b')))
    expect(calls).toHaveLength(1)
    expect(initialSignal.aborted).toBe(true)
    await settle()
    expect(loadingLabels()).toEqual([])
    expect(target.querySelector('.aggregate-result')).toBeNull()

    enter()
    authState.set(original)
    expect(calls).toHaveLength(2)
    const bSignal = signalFor(1)
    expect(bSignal.aborted).toBe(true)

    enter()
    await settle()
    expect(calls).toHaveLength(3)
    const aSignal = signalFor(2)
    expect(aSignal.aborted).toBe(false)
    expect(get(authState)).toBe(original)

    firstA.resolve(page([auditEvent('obsolete', 9)], 987654))
    secondB.resolve(page([auditEvent('obsolete', 8)], 987654))
    await settle()
    expect(target.textContent).not.toContain('obsolete')
    finalA.resolve(page([auditEvent('one', 1)], 1))
    await settle()
    expect(displayedOrder()).toEqual(['one'])
    expect(loadingLabels()).toEqual([])
  })

  it.each(['permissions', 'credential'] as const)(
    'detects an in-place $change update and only withdraws the old read',
    async change => {
      const current = session('token-a')
      authState.set(authenticated(current))
      const old = deferred<QueryResult>()
      const fresh = deferred<QueryResult>()
      read.mockReturnValueOnce(old.promise).mockReturnValueOnce(fresh.promise)
      mountHarness()
      await settle()
      const oldSignal = signalFor(0)

      if (change === 'permissions') current.permissions.delete('audit:operation:read')
      else current.accessToken = 'token-a-renewed'
      authState.set({ status: 'authenticated', session: current, error: null })
      expect(calls).toHaveLength(1)
      expect(oldSignal.aborted).toBe(true)
      await settle()
      expect(loadingLabels()).toEqual([])
      expect(target.querySelector('.aggregate-result')).toBeNull()

      enter()
      await settle()
      expect(calls).toHaveLength(2)
      expect(signalFor(1).aborted).toBe(false)
      old.resolve(page([auditEvent('obsolete', 9)], 987654))
      await settle()
      expect(target.textContent).not.toContain('obsolete')
      fresh.resolve(page([auditEvent('one', 1)], 1))
      await settle()
      expect(displayedOrder()).toEqual(['one'])
      expect(loadingLabels()).toEqual([])
    },
  )

  it('aborts pending reads, ignores late outcomes and unsubscribes auth notifications on unmount', async () => {
    authState.set(authenticated())
    const originalSubscribe = authState.subscribe
    let active = 0
    const subscription = vi.spyOn(authState, 'subscribe').mockImplementation((run, invalidate) => {
      active += 1
      const stop = originalSubscribe(run, invalidate)
      return () => {
        active -= 1
        stop()
      }
    })
    try {
      const held = deferred<QueryResult>()
      read.mockReturnValueOnce(held.promise)
      mountHarness()
      await settle()
      expect(active).toBe(1)
      const signal = signalFor(0)

      const mounted = component
      if (!mounted) throw new Error('missing mounted component')
      component = undefined
      await unmount(mounted)

      expect(signal.aborted).toBe(true)
      expect(active).toBe(0)
      held.resolve(page([auditEvent('obsolete', 9)], 987654))
      await settle()
      expect(target.childElementCount).toBe(0)
      expect(calls).toHaveLength(1)
    } finally {
      subscription.mockRestore()
    }
  })
})

describe('preserved aggregate lookup controls and presentation', () => {
  it('keeps Enter, keydown and repeated clicks to one lookup per pending generation', async () => {
    const held = deferred<QueryResult>()
    read.mockReturnValueOnce(held.promise)
    mountHarness()
    await settle()
    expect(calls).toHaveLength(1)

    enter()
    enter()
    button('读取中…').click()
    await settle()

    expect(calls).toHaveLength(1)
    expect(api.getAggregateTimeline).toHaveBeenLastCalledWith('file', 'file-9', aggregateOptions(''))

    held.resolve(page([auditEvent('one', 1)], 1))
    await settle()
    expect(displayedOrder()).toEqual(['one'])
    expect(loadingLabels()).toEqual([])
  })

  it('shows the empty result and original error notification without fabricating history', async () => {
    read.mockReset().mockResolvedValueOnce(page([], 0))
    mountHarness()
    await settle()
    expect(target.textContent).toContain('本次读取未返回事件')
    expect(target.textContent).toContain('已显示 0 / 共 0')
    expect(loadingLabels()).toEqual([])

    read.mockRejectedValueOnce(new Error('aggregate unavailable'))
    button('查询对象历史').click()
    await settle()
    expect(target.textContent).toContain('aggregate unavailable')
    expect(button('重试').disabled).toBe(false)
    expect(target.textContent).not.toContain('已取消等待')

    read.mockResolvedValueOnce(page([auditEvent('one', 1)], 1))
    button('重试').click()
    await settle()
    expect(target.textContent).not.toContain('aggregate unavailable')
    expect(displayedOrder()).toEqual(['one'])
  })

  it.each([
    { name: 'operation permission only', permissions: ['audit:operation:read'], links: 0 },
    { name: 'event read permission', permissions: ['audit:operation:read', 'audit:event:read'], links: 2 },
  ])('preserves version order, live count and event-link isolation with $name', async ({ permissions, links }) => {
    authState.set(authenticated(session('token-a', 'tenant-a', permissions)))
    read.mockResolvedValueOnce(page([auditEvent('two', 2), auditEvent('one', 1)], 2))
    mountHarness()
    await settle()
    expect(displayedOrder()).toEqual(['two', 'one'])
    expect(target.textContent).toContain('已显示 2 / 共 2')
    const rows = [...target.querySelectorAll('[data-iris-timeline-item]')]
    expect(rows[0].textContent).toContain('v2 ·')
    expect(rows[1].textContent).toContain('v1 ·')
    const anchors = [...target.querySelectorAll<HTMLAnchorElement>('a[href^="#events/event/"]')]
    expect(anchors).toHaveLength(links)
    if (links) {
      expect(anchors.map(anchor => anchor.getAttribute('href'))).toEqual([
        eventHash('two'),
        eventHash('one'),
      ])
    }
    expect(api.getOperation).not.toHaveBeenCalled()
    expect(api.getOperationTimeline).not.toHaveBeenCalled()
    expect(api.replayOperation).not.toHaveBeenCalled()
  })
})
