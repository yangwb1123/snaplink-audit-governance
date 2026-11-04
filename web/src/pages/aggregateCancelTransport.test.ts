// @vitest-environment happy-dom
import { get } from 'svelte/store'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { mount, tick, unmount } from 'svelte'
import { authState, type AuthState } from '../auth/store'
import type { UserSession } from '../auth/types'
import type { AuditEvent, QueryResult } from '../api/types'
import AggregateHistory from './AggregateHistory.svelte'

interface FetchJob {
  url: string
  init: RequestInit
  resolve: (response: Response) => void
  reject: (cause: unknown) => void
}

function session(token = 'token-a', tenantId = 'tenant-a', permissions = ['audit:operation:read', 'audit:event:read']): UserSession {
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

// The controlled transport deliberately ignores AbortSignal. Cancellation has
// to be proven by both the recorded fetch signal and the page generation fence.
function controlledFetch() {
  const jobs: FetchJob[] = []
  const fetcher = vi.fn<typeof fetch>((input, init = {}) => new Promise<Response>((resolve, reject) => {
    const normalized = init ?? {}
    jobs.push({ url: String(input), init: normalized, resolve, reject })
  }))
  vi.stubGlobal('fetch', fetcher)
  return { fetcher, jobs }
}

function json(value: unknown, status = 200): Response {
  return new Response(JSON.stringify(value), {
    status,
    headers: { 'Content-Type': 'application/json' },
  })
}

function auditEvent(id: string, version = 1): AuditEvent {
  return {
    event_id: id,
    tenant_id: 'tenant-a',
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

let target: HTMLDivElement
let component: ReturnType<typeof mount> | undefined

async function settle(): Promise<void> {
  await tick()
  await Promise.resolve()
  await tick()
  await Promise.resolve()
  await tick()
}

function mountAggregate(): void {
  component = mount(AggregateHistory, {
    target,
    props: { tenantId: 'tenant-a', initialType: 'file', initialId: 'file-9' },
  })
}

function jobsFor(jobs: FetchJob[], path: string): FetchJob[] {
  return jobs.filter(job => job.url.includes(path))
}

function jobAt(jobs: FetchJob[], path: string, index = 0): FetchJob {
  const found = jobsFor(jobs, path)[index]
  if (!found) throw new Error(`missing fetch job ${path}[${index}]`)
  return found
}

function button(label: string, scope: ParentNode = target): HTMLButtonElement {
  const found = [...scope.querySelectorAll('button')].find(node => node.textContent?.trim() === label)
  if (!found) throw new Error(`missing button ${label}`)
  return found as HTMLButtonElement
}

function enter(): void {
  target.querySelectorAll('input')[1].dispatchEvent(new KeyboardEvent('keydown', { key: 'Enter', bubbles: true }))
}

function displayedOrder(): string[] {
  const text = target.textContent ?? ''
  return ['one', 'two', 'three', 'four', 'obsolete']
    .filter(id => text.includes(`step-${id}`))
    .sort((a, b) => text.indexOf(`step-${a}`) - text.indexOf(`step-${b}`))
}

function authorization(job: FetchJob): string | null {
  return new Headers(job.init.headers).get('Authorization')
}

function storageSnapshot(): [number, number, string] {
  return [globalThis.localStorage?.length ?? 0, globalThis.sessionStorage?.length ?? 0, window.location.hash]
}

function expectReadOnly(jobs: FetchJob[]): void {
  expect(jobs.every(job => job.init.method === undefined || job.init.method === 'GET')).toBe(true)
  expect(jobs.every(job => !job.url.includes('token') && !job.url.includes('Bearer'))).toBe(true)
}

beforeEach(() => {
  authState.set(authenticated())
  target = document.createElement('div')
  document.body.append(target)
})

afterEach(async () => {
  if (component) await unmount(component)
  component = undefined
  target.remove()
  vi.unstubAllGlobals()
  authState.set({ status: 'anonymous', session: null, error: null })
  window.history.replaceState(null, '', '#')
  vi.restoreAllMocks()
})

describe('real aggregate transport cancellation', () => {
  it('cancels a pending first page, ignores its late 401 and retries with a fresh signal', async () => {
    const storageBefore = storageSnapshot()
    const transport = controlledFetch()
    mountAggregate()
    await settle()
    expect(transport.jobs).toHaveLength(1)
    const firstJob = jobAt(transport.jobs, '/api/v1/aggregates/file/file-9/timeline')
    expect(firstJob.url).toContain('/audit-api/api/v1/aggregates/file/file-9/timeline')
    expect(firstJob.url).not.toContain('cursor=')
    expect(firstJob.url).toContain('page_size=200')
    expect(firstJob.url).toContain('tenant_id=tenant-a')
    expect(firstJob.init.signal).toBeInstanceOf(AbortSignal)
    expect(firstJob.init.signal?.aborted).toBe(false)
    expect(authorization(firstJob)).toBe('Bearer token-a')
    expectReadOnly(transport.jobs)

    button('取消等待').click()
    await settle()
    expect(firstJob.init.signal?.aborted).toBe(true)
    expect(target.textContent).toContain('已取消等待')
    expect(target.textContent).not.toContain('请求失败')

    firstJob.resolve(json({ error: { code: 'unauthorized', message: 'late', request_id: 'late-request' } }, 401))
    await settle()
    expect(get(authState).status).toBe('authenticated')
    expect(get(authState).session?.accessToken).toBe('token-a')
    expect(target.textContent).toContain('已取消等待')
    expect(target.textContent).not.toContain('late-request')

    button('重试').click()
    await settle()
    const retryJob = jobAt(transport.jobs, '/api/v1/aggregates/file/file-9/timeline', 1)
    expect(retryJob.url).not.toContain('cursor=')
    expect(retryJob.init.signal).toBeInstanceOf(AbortSignal)
    expect(retryJob.init.signal).not.toBe(firstJob.init.signal)
    expect(retryJob.init.signal?.aborted).toBe(false)
    expect(authorization(retryJob)).toBe('Bearer token-a')
    retryJob.resolve(json(page([auditEvent('two', 2), auditEvent('one', 1)], 2)))
    await settle()

    expect(displayedOrder()).toEqual(['two', 'one'])
    expect(target.textContent).toContain('已显示 2 / 共 2')
    expect(target.textContent).not.toContain('已取消等待')
    expect(target.textContent).not.toContain('late-request')
    expectReadOnly(transport.jobs)
    expect(storageSnapshot()).toEqual(storageBefore)
  })

  it('cancels a next page without losing loaded order or cursor, then retries the same cursor', async () => {
    const transport = controlledFetch()
    mountAggregate()
    await settle()
    const firstPageJob = jobAt(transport.jobs, '/api/v1/aggregates/file/file-9/timeline')
    firstPageJob.resolve(json(page([auditEvent('two', 2), auditEvent('one', 1)], 3, 'cursor-1')))
    await settle()
    expect(displayedOrder()).toEqual(['two', 'one'])
    expect(target.textContent).toContain('已显示 2 / 共 3')

    button('加载下一页').click()
    await settle()
    const nextJob = jobAt(transport.jobs, '/api/v1/aggregates/file/file-9/timeline', 1)
    expect(nextJob.url).toContain('cursor=cursor-1')
    expect(nextJob.init.signal).toBeInstanceOf(AbortSignal)
    expect(nextJob.init.signal?.aborted).toBe(false)

    button('取消加载下一页').click()
    await settle()
    expect(nextJob.init.signal?.aborted).toBe(true)
    expect(displayedOrder()).toEqual(['two', 'one'])
    expect(target.textContent).toContain('已显示 2 / 共 3')
    expect(target.textContent).toContain('已取消下一次分页读取')
    expect(button('加载下一页').disabled).toBe(false)

    nextJob.resolve(json(page([auditEvent('obsolete', 9)], 987654, 'obsolete-cursor')))
    await settle()
    expect(displayedOrder()).toEqual(['two', 'one'])
    expect(target.textContent).not.toContain('obsolete')
    expect(target.textContent).toContain('已显示 2 / 共 3')

    button('加载下一页').click()
    await settle()
    const retryJob = jobAt(transport.jobs, '/api/v1/aggregates/file/file-9/timeline', 2)
    expect(retryJob.url).toContain('cursor=cursor-1')
    expect(retryJob.init.signal).not.toBe(nextJob.init.signal)
    expect(retryJob.init.signal?.aborted).toBe(false)
    retryJob.resolve(json(page([auditEvent('four', 4), auditEvent('three', 3)], 4)))
    await settle()

    expect(displayedOrder()).toEqual(['two', 'one', 'four', 'three'])
    expect(target.textContent).toContain('已显示 4 / 共 4')
    expect(transport.jobs.filter(job => !job.url.includes('cursor='))).toHaveLength(1)
    expectReadOnly(transport.jobs)
  })

  it('fences a synchronous auth A → B → original A batch without automatic reads or a late 401 logout', async () => {
    const transport = controlledFetch()
    const original = authenticated(session('token-a'))
    authState.set(original)
    mountAggregate()
    await settle()
    expect(transport.jobs).toHaveLength(1)
    const firstA = jobAt(transport.jobs, '/api/v1/aggregates/file/file-9/timeline', 0)
    expect(authorization(firstA)).toBe('Bearer token-a')

    authState.set(authenticated(session('token-b', 'tenant-b')))
    expect(transport.jobs).toHaveLength(1)
    expect(firstA.init.signal?.aborted).toBe(true)

    enter()
    authState.set(original)
    expect(transport.jobs).toHaveLength(2)
    const secondB = jobAt(transport.jobs, '/api/v1/aggregates/file/file-9/timeline', 1)
    expect(secondB.init.signal?.aborted).toBe(true)
    expect(authorization(secondB)).toBe('Bearer token-b')

    enter()
    await settle()
    expect(transport.jobs).toHaveLength(3)
    const finalA = jobAt(transport.jobs, '/api/v1/aggregates/file/file-9/timeline', 2)
    expect(finalA.init.signal).toBeInstanceOf(AbortSignal)
    expect(finalA.init.signal?.aborted).toBe(false)
    expect(authorization(finalA)).toBe('Bearer token-a')
    expect(get(authState)).toBe(original)

    firstA.resolve(json({ error: { code: 'unauthorized', message: 'old', request_id: 'old-request' } }, 401))
    secondB.resolve(json({ error: { code: 'unauthorized', message: 'b', request_id: 'b-request' } }, 401))
    await settle()
    expect(get(authState)).toBe(original)
    expect(get(authState).status).toBe('authenticated')
    expect(target.textContent).not.toContain('old-request')
    expect(target.textContent).not.toContain('b-request')

    finalA.resolve(json(page([auditEvent('one', 1)], 1)))
    await settle()
    expect(displayedOrder()).toEqual(['one'])
    expect(target.textContent).toContain('已显示 1 / 共 1')
    expect(get(authState)).toBe(original)
    expectReadOnly(transport.jobs)
  })

  it('aborts the transport and ignores a late 401 after unmount', async () => {
    const transport = controlledFetch()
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
      mountAggregate()
      await settle()
      expect(transport.jobs).toHaveLength(1)
      expect(active).toBe(1)
      const job = jobAt(transport.jobs, '/api/v1/aggregates/file/file-9/timeline')
      expect(job.init.signal?.aborted).toBe(false)

      const mounted = component
      if (!mounted) throw new Error('missing mounted component')
      component = undefined
      await unmount(mounted)

      expect(job.init.signal?.aborted).toBe(true)
      expect(active).toBe(0)
      job.resolve(json({ error: { code: 'unauthorized', message: 'after-unmount', request_id: 'after-unmount' } }, 401))
      await settle()
      expect(get(authState).status).toBe('authenticated')
      expect(target.childElementCount).toBe(0)
    } finally {
      subscription.mockRestore()
    }
  })
})
