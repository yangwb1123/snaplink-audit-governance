// @vitest-environment happy-dom
import { get } from 'svelte/store'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { mount, tick, unmount } from 'svelte'
import { authState, type AuthState } from '../auth/store'
import type { UserSession } from '../auth/types'
import Page from './CatalogPage.svelte'
import Harness from './CatalogPage.writeReview.testHarness.svelte'

type Job = { path: string; init: RequestInit; resolve: (response: Response) => void; reject: (cause: unknown) => void }
const source = { tenant_id: 'tenant-a', id: 'source-a', name: 'Source A', allowed_client_ids: ['client-z', 'client-a'], active: true, created_at: '' }
const schema = { tenant_id: 'tenant-a', schema_id: 'schema-a', version: 7, event_type: 'audit.changed', classification: 'internal', active: true, required_fields: ['actor.id', 'email'], allowed_fields: ['email', 'resource'], encrypted_fields: ['email'], searchable_fields: ['email'], created_at: '' }
const list = (...items: unknown[]) => ({ items, count: items.length })
const json = (body: unknown, status = 200) => new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } })
const error = (status = 503, code = 'store_timeout') => json({ error: { code, message: 'CONTROLLED FAILURE', request_id: 'request-a' } }, status)
function login(overrides: Partial<UserSession> = {}): AuthState {
  const state: AuthState = { status: 'authenticated', session: { accessToken: 'test-access', idToken: 'test-id', subject: 'operator', displayName: 'Operator', expiresAt: Date.now() + 100000, tenantId: 'tenant-a', platform: false, roles: [], permissions: new Set(['audit:policy:read', 'audit:policy:write']), ...overrides }, error: null }
  authState.set(state)
  return state
}
let target: HTMLDivElement
let page: ReturnType<typeof mount> | undefined
let jobs: Job[]
let calls: Array<{ path: string; init: RequestInit }>
let controlReads = false
async function settle() { await new Promise((resolve) => setTimeout(resolve, 0)); await tick() }
function card(title: string) {
  const heading = [...target.querySelectorAll('h3')].find((node) => node.textContent === title)
  if (!heading?.parentElement) throw new Error(`Missing card: ${title}`)
  return heading.parentElement
}
function button(label: string, root: ParentNode = target) {
  const found = [...root.querySelectorAll('button')].find((node) => node.textContent?.trim() === label)
  if (!found) throw new Error(`Missing button: ${label}`)
  return found
}
function input(root: ParentNode, index: number, value: string) {
  const field = root.querySelectorAll('input')[index]
  if (!field) throw new Error(`Missing input: ${index}`)
  field.value = value; field.dispatchEvent(new Event('input', { bubbles: true }))
}
const sourceCard = () => card('来源系统与 Client 绑定')
const schemaCard = () => card('事件 Schema')
const writes = () => calls.filter(({ init }) => ['POST', 'PUT'].includes(init.method ?? ''))
async function start(kind: 'create' | 'update' | 'schema') {
  if (kind === 'schema') {
    for (const [index, value] of ['schema-a', 'audit.changed', '7'].entries()) input(schemaCard(), index, value)
    for (const [index, value] of ['actor.id, email', 'email, resource', 'email', 'email'].entries()) input(schemaCard(), index + 3, value)
    await tick(); button('注册 Schema').click()
  } else if (kind === 'update') {
    button('编辑', sourceCard()).click(); await tick()
    input(sourceCard(), 3, 'Updated source'); await tick(); button('保存绑定').click()
  } else {
    for (const [index, value] of ['source-a', 'Source A', 'client-z, client-a'].entries()) input(sourceCard(), index, value)
    await tick(); button('添加来源').click()
  }
  await settle()
  expect(writes()).toHaveLength(1)
  expect(jobs).toHaveLength(1)
  return jobs[0]
}
beforeEach(() => {
  login(); jobs = []; calls = []; controlReads = false
  vi.stubGlobal('fetch', vi.fn<typeof fetch>((url, init = {}) => {
    const path = String(url); calls.push({ path, init })
    if (init.method === 'POST' || init.method === 'PUT' || (controlReads && /\/sources\?|\/schemas\?/.test(path))) {
      return new Promise<Response>((resolve, reject) => { jobs.push({ path, init, resolve, reject }) })
    }
    if (path.includes('/sources')) return Promise.resolve(json(list(source)))
    if (path.includes('/schemas')) return Promise.resolve(json(list(schema)))
    if (path.includes('/retention')) return Promise.resolve(json({ tenant_id: 'tenant-a', hot_days: 1, warm_days: 2, archive_days: 3, retention_class: 'standard' }))
    return Promise.resolve(json(list()))
  }))
  target = document.createElement('div'); document.body.append(target)
})
afterEach(async () => {
  if (page) await unmount(page)
  page = undefined; target.remove(); vi.unstubAllGlobals()
  authState.set({ status: 'anonymous', session: null, error: null })
})

describe('real CatalogPage unknown write barrier (seed product regression)', () => {
  for (const kind of ['create', 'update', 'schema'] as const) {
    it.each(['timeout', '503'] as const)(`${kind}: a %s cannot be submitted a second time by click or forced DOM event`, async (failure) => {
      page = mount(Page, { target, props: { tenantId: 'tenant-a' } }); await settle()
      const job = await start(kind)
      if (failure === 'timeout') job.reject(new TypeError('CONTROLLED TIMEOUT'))
      else job.resolve(error())
      await settle()
      const label = kind === 'schema' ? '注册 Schema' : kind === 'update' ? '保存绑定' : '添加来源'
      const submit = button(label)
      submit.click(); await settle()
      expect(writes()).toHaveLength(1)
      submit.disabled = false
      submit.dispatchEvent(new MouseEvent('click', { bubbles: true })); await settle()
      expect(writes()).toHaveLength(1)
      expect(get(authState).status).toBe('authenticated')
    })
  }
})

function region(kind: 'source' | 'schema') {
  const node = target.querySelector<HTMLElement>(`[role="region"][aria-label="${kind === 'source' ? '来源变更结果核对' : 'Schema 变更结果核对'}"]`)
  if (!node) throw new Error(`Missing review region: ${kind}`)
  return node
}
async function unknown(kind: 'create' | 'update' | 'schema' = 'create') {
  page = mount(Page, { target, props: { tenantId: 'tenant-a' } }); await settle()
  const job = await start(kind); job.resolve(error()); await settle()
  return kind === 'schema' ? region('schema') : region('source')
}
function body(job: Job) { return JSON.parse(String(job.init.body)) as Record<string, unknown> }
function ack(job: Job) { return { tenant_id: 'tenant-a', created_at: '', ...body(job), ...(job.init.method === 'PUT' ? { id: 'source-a' } : {}) } }
function force(node: HTMLButtonElement) {
  // Bypass native disabled dispatch only for the event. Leaving the attribute
  // changed would falsify Svelte's same-turn true -> false -> true DOM state.
  const disabled = node.disabled
  node.disabled = false; node.dispatchEvent(new MouseEvent('click', { bubbles: true })); node.disabled = disabled
}
async function fillSource() {
  for (const [index, value] of ['source-a', 'Source A', 'client-z, client-a'].entries()) input(sourceCard(), index, value)
  await tick(); button('添加来源').click(); await settle()
}
async function fillSchema() {
  for (const [index, value] of ['schema-a', 'audit.changed', '7', 'actor.id, email', 'email, resource', 'email', 'email'].entries()) input(schemaCard(), index, value)
  await tick(); button('注册 Schema').click(); await settle()
}

describe('controller independent submitted configuration usability', () => {
  it('blocks a schema version that JavaScript cannot represent exactly, including forced submission', async () => {
    page = mount(Page, { target, props: { tenantId: 'tenant-a' } }); await settle()
    for (const [index, value] of ['schema-a', 'audit.changed', '9007199254740992'].entries()) input(schemaCard(), index, value)
    await tick()
    expect(button('注册 Schema').disabled).toBe(true)
    force(button('注册 Schema')); await settle()
    expect(writes()).toHaveLength(0)
  })
  it.each(['source', 'schema'] as const)('shows the frozen %s fields read-only rather than a drifted form', async (kind) => {
    const view = await unknown(kind === 'source' ? 'create' : 'schema')
    expect(view.textContent).toContain('提交配置快照（只读）')
    const values = kind === 'source' ? ['Source A', 'client-z, client-a'] : ['audit.changed', 'internal', 'actor.id, email', 'email, resource']
    for (const value of values) expect(view.textContent).toContain(value)
    expect(view.querySelector('input, textarea, select')).toBeNull()
    const original = view.textContent
    const draft = kind === 'source' ? sourceCard() : schemaCard()
    input(draft, 0, 'later-draft'); input(draft, 1, 'later-name'); await tick()
    expect(view.textContent).toBe(original)
    expect(view.textContent).not.toContain('later-draft')
    expect(writes()).toHaveLength(1)
  })
})

describe('explicit current-configuration review on the real adapter', () => {
  const observations = [
    ['matching', '当前配置一致'], ['different', '当前配置不同'], ['missing', '当前未发现目标'],
    ['nil empty', '当前未发现目标'], ['bad envelope', '无法核对当前配置'], ['bad row', '无法核对当前配置'],
    ['mixed tenant', '无法核对当前配置'], ['duplicate', '无法核对当前配置'], ['network', '无法核对当前配置'],
    ['other version', '当前未发现目标'],
  ] as const
  for (const kind of ['source', 'schema'] as const) {
    it.each(observations)(`${kind}: %s uses exactly one explicit GET and never changes the current draft`, async (observation, expected) => {
      const view = await unknown(kind === 'source' ? 'create' : 'schema')
      expect(view.textContent).toContain('提交结果未知')
      expect(view.textContent).toContain('tenant-a')
      expect(view.textContent).toContain(kind === 'source' ? 'source-a' : 'schema-a v7')
      expect(view.textContent).toContain('当前观察不是本次提交的执行证明；未发现不证明未执行；不要盲目重发')
      expect(view.textContent).not.toContain('重新编辑（不重发）')
      const draft = kind === 'source' ? sourceCard() : schemaCard()
      input(draft, 0, 'drifted-draft'); input(draft, 1, 'drifted-name'); await tick()
      const originalInputs = [...draft.querySelectorAll('input')].map((node) => node.value)
      expect(view.textContent).not.toContain('drifted')
      controlReads = true
      const before = calls.length
      button('只读核对', view).click(); await settle()
      expect(calls.slice(before).map(({ path, init }) => [path, init.method ?? 'GET'])).toEqual([[`/audit-api/api/v1/${kind === 'source' ? 'sources' : 'schemas'}?tenant_id=tenant-a`, 'GET']])
      expect(jobs).toHaveLength(2)
      expect(jobs[1].init.signal).toBeInstanceOf(AbortSignal)
      expect(button('正在只读核对', view).disabled).toBe(true)
      force(button('正在只读核对', view)); await settle(); expect(jobs).toHaveLength(2)
      let value: unknown = kind === 'source' ? { ...source, allowed_client_ids: [...source.allowed_client_ids].reverse() } : { ...schema, required_fields: [...schema.required_fields].reverse(), allowed_fields: [...schema.allowed_fields].reverse() }
      if (observation === 'different') value = { ...(value as object), active: false }
      let response: unknown = list(value)
      if (observation === 'missing') response = list()
      if (observation === 'nil empty') response = { items: null, count: 0 }
      if (observation === 'bad envelope') response = { items: [value], count: 0, diagnostic: 'PRIVATE MALFORMED DIAGNOSTIC' }
      if (observation === 'bad row') response = list(value, { tenant_id: 'tenant-a', diagnostic: 'PRIVATE MALFORMED DIAGNOSTIC' })
      if (observation === 'mixed tenant') response = list(value, { ...(value as object), tenant_id: 'tenant-b' })
      if (observation === 'duplicate') response = list(value, value)
      if (observation === 'other version') response = kind === 'source' ? list({ ...source, id: 'neighbor' }) : list({ ...schema, version: 1 })
      if (observation === 'network') jobs[1].reject(new Error('PRIVATE MALFORMED DIAGNOSTIC'))
      else jobs[1].resolve(json(response))
      await settle()
      expect(view.querySelector('[role="status"]')?.textContent).toBe(expected)
      expect(target.textContent).not.toContain('PRIVATE MALFORMED DIAGNOSTIC')
      expect([...draft.querySelectorAll('input')].map((node) => node.value)).toEqual(originalInputs)
      expect(writes()).toHaveLength(1)
      const count = calls.length
      if (expected !== '无法核对当前配置') {
        button('重新编辑（不重发）', view).click(); await settle()
        expect(calls).toHaveLength(count)
        expect(target.contains(view)).toBe(false)
        expect(button(kind === 'source' ? '添加来源' : '注册 Schema').disabled).toBe(false)
      } else {
        expect(view.textContent).not.toContain('重新编辑（不重发）')
        expect(button(kind === 'source' ? '添加来源' : '注册 Schema').disabled).toBe(true)
      }
    })
  }
  it('finds the exact Schema version among other versions without declaring a duplicate', async () => {
    const view = await unknown('schema'); controlReads = true
    button('只读核对', view).click(); await settle()
    jobs[1].resolve(json(list({ ...schema, version: 1, active: false }, schema, { ...schema, version: 8 }))); await settle()
    expect(view.querySelector('[role="status"]')?.textContent).toBe('当前配置一致')
    button('只读核对', view).click(); await settle()
    expect(view.textContent).not.toContain('重新编辑（不重发）')
    jobs[2].resolve(json(list(schema, schema))); await settle()
    expect(view.querySelector('[role="status"]')?.textContent).toBe('无法核对当前配置')
    expect(view.textContent).not.toContain('重新编辑（不重发）')
    expect(writes()).toHaveLength(1)
  })
  it('does not let refresh, source selection or form edits clear the shared create/update barrier', async () => {
    await unknown('update')
    expect(sourceCard().querySelectorAll('input')[3].value).toBe('Updated source')
    button('刷新来源').click(); await settle()
    expect(sourceCard().querySelectorAll('input')[3].value).toBe('Updated source')
    button('编辑', sourceCard()).click(); await tick()
    input(sourceCard(), 3, 'another edit'); await tick()
    await fillSource()
    force(button('保存绑定')); force(button('添加来源')); await settle()
    expect(writes()).toHaveLength(1)
    const view = region('source'); controlReads = true
    button('只读核对', view).click(); await settle()
    jobs[1].resolve(json(list({ ...source, name: 'Updated source' })));
    await settle(); expect(view.textContent).toContain('当前配置一致')
    const before = calls.length
    button('重新编辑（不重发）', view).click(); await settle()
    expect(calls).toHaveLength(before)
    expect(sourceCard().querySelectorAll('input')[3].value).toBe('another edit')
  })
  it('keeps Source and Schema partitions independent, including their review observations', async () => {
    await unknown('create'); await fillSchema()
    expect(writes()).toHaveLength(2)
    jobs[1].resolve(error()); await settle()
    expect(region('source')).toBeTruthy(); expect(region('schema')).toBeTruthy()
    controlReads = true
    button('只读核对', region('source')).click(); await settle()
    button('只读核对', region('schema')).click(); await settle()
    expect(jobs).toHaveLength(4)
    jobs[2].resolve(json(list(source))); jobs[3].resolve(json(list())); await settle()
    button('重新编辑（不重发）', region('source')).click(); await settle()
    expect(button('添加来源').disabled).toBe(false)
    expect(button('注册 Schema').disabled).toBe(true)
    expect(region('schema').textContent).toContain('当前未发现目标')
    expect(writes()).toHaveLength(2)
  })
  it('a create unknown also blocks Source update, even after selecting an existing row', async () => {
    const view = await unknown('create')
    button('编辑', sourceCard()).click(); await tick()
    input(sourceCard(), 3, 'changed neighbor draft'); await tick()
    expect(button('保存绑定').disabled).toBe(true)
    force(button('保存绑定')); await settle()
    expect(writes()).toHaveLength(1)
    expect(view.textContent).toContain('source-a')
    button('刷新 Schema').click(); await settle()
    expect(view.textContent).not.toContain('重新编辑（不重发）')
    expect(button('保存绑定').disabled).toBe(true)
    expect(sourceCard().querySelectorAll('input')[3].value).toBe('changed neighbor draft')
  })
  it('a Schema unknown does not block Source create or keyboard Schema selection', async () => {
    await unknown('schema'); await fillSource()
    expect(writes()).toHaveLength(2)
    const row = schemaCard().querySelector<HTMLTableRowElement>('tr[aria-selected]')!
    row.dispatchEvent(new KeyboardEvent('keydown', { key: 'Enter', bubbles: true, cancelable: true })); await tick()
    expect(schemaCard().textContent).toContain('策略详情：schema-a v7')
    expect(region('schema').textContent).toContain('提交结果未知')
    force(button('注册 Schema')); await settle(); expect(writes()).toHaveLength(2)
  })
})

describe('catalog acknowledgements, rejections and unchanged success protocol', () => {
  it.each(['create', 'update', 'schema'] as const)('%s validates the bound ack, clears only the old successful draft and refreshes contracts before actions once', async (kind) => {
    page = mount(Page, { target, props: { tenantId: 'tenant-a' } }); await settle()
    const job = await start(kind)
    const payload = body(job)
    expect(payload).toEqual(kind === 'schema' ? { ...schema, created_at: undefined } : kind === 'update' ? { name: 'Updated source', allowed_client_ids: source.allowed_client_ids, active: true } : { ...source, created_at: undefined })
    const before = calls.length
    job.resolve(json(ack(job), kind === 'update' ? 200 : 201)); await settle()
    expect(calls.slice(before).map(({ path }) => path)).toEqual([
      '/audit-api/api/v1/sources?tenant_id=tenant-a', '/audit-api/api/v1/schemas?tenant_id=tenant-a', '/audit-api/api/v1/admin/actions?tenant_id=tenant-a&limit=100',
    ])
    expect(target.querySelector('[role="region"]')).toBeNull()
    if (kind === 'update') expect(sourceCard().textContent).not.toContain('编辑来源：')
    else {
      const inputs = (kind === 'schema' ? schemaCard() : sourceCard()).querySelectorAll('input')
      expect(inputs[0].value).toBe(''); expect(inputs[1].value).toBe('')
      if (kind === 'schema') { expect(inputs[2].value).toBe('1'); for (const field of [...inputs].slice(3)) expect(field.value).toBe('') }
      else expect(inputs[2].value).toBe('')
    }
    expect(calls.filter(({ path }) => path.includes('/retention'))).toHaveLength(1)
  })
  for (const kind of ['create', 'update', 'schema'] as const) {
    it.each(['null', 'wrong tenant', 'wrong target', 'wrong fields', 'bad shape'] as const)(`${kind}: a %s success cannot clear the draft or become success`, async (fault) => {
      page = mount(Page, { target, props: { tenantId: 'tenant-a' } }); await settle()
      const job = await start(kind), before = calls.length
      let result: unknown = ack(job)
      if (fault === 'null') result = null
      if (fault === 'wrong tenant') result = { ...(result as object), tenant_id: 'tenant-b' }
      if (fault === 'wrong target') result = { ...(result as object), ...(kind === 'schema' ? { version: 8 } : { id: 'neighbor' }) }
      if (fault === 'wrong fields') result = { ...(result as object), ...(kind === 'schema' ? { searchable_fields: ['different'] } : { name: 'different' }) }
      if (fault === 'bad shape') result = { ...(result as object), active: 'PRIVATE MALFORMED DIAGNOSTIC' }
      job.resolve(json(result, 201)); await settle()
      expect(calls).toHaveLength(before)
      expect(region(kind === 'schema' ? 'schema' : 'source').textContent).toContain('提交结果未知')
      expect(target.textContent).not.toContain('PRIVATE MALFORMED DIAGNOSTIC')
      expect((kind === 'schema' ? schemaCard() : sourceCard()).querySelectorAll('input')[kind === 'update' ? 3 : 0].value).toBe(kind === 'schema' ? 'schema-a' : kind === 'update' ? 'Updated source' : 'source-a')
    })
    it.each([[400, 'invalid_request'], [409, 'conflict'], [422, 'tenant_mismatch'], [429, 'quota_exceeded']] as const)(`${kind}: confirmed %s/%s retains draft but permits a human correction`, async (status, code) => {
      page = mount(Page, { target, props: { tenantId: 'tenant-a' } }); await settle()
      const job = await start(kind), before = calls.length
      job.resolve(error(status, code)); await settle()
      expect(calls).toHaveLength(before); expect(target.querySelector('[role="region"]')).toBeNull()
      expect(button(kind === 'schema' ? '注册 Schema' : kind === 'update' ? '保存绑定' : '添加来源').disabled).toBe(false)
    })
  }
  it.each([[400, 'internal_error'], [403, 'unknown'], [499, 'client_cancelled'], [500, 'internal_error'], [503, 'snapshot_conflict']] as const)('unconfirmed %s/%s remains unknown', async (status, code) => {
    page = mount(Page, { target, props: { tenantId: 'tenant-a' } }); await settle()
    const job = await start('create'); job.resolve(error(status, code)); await settle()
    expect(region('source').textContent).toContain('提交结果未知'); expect(button('添加来源').disabled).toBe(true)
  })
  it('retains read-only permission and rejects forced writes at handler time', async () => {
    login({ permissions: new Set(['audit:policy:read']) })
    page = mount(Page, { target, props: { tenantId: 'tenant-a' } }); await settle()
    for (const [index, value] of ['source-a', 'Source A'].entries()) input(sourceCard(), index, value)
    await tick(); expect(button('添加来源').disabled).toBe(true); force(button('添加来源'))
    expect(button('编辑', sourceCard()).disabled).toBe(true); force(button('编辑', sourceCard()))
    for (const [index, value] of ['schema-a', 'audit.changed'].entries()) input(schemaCard(), index, value)
    await tick(); force(button('注册 Schema')); await settle()
    expect(writes()).toHaveLength(0); expect(sourceCard().textContent).not.toContain('编辑来源：')
  })
})

describe('review cancellation and workflow context retirement', () => {
  for (const kind of ['source', 'schema'] as const) {
    it.each(['resolve', 'reject', '401'] as const)(`${kind}: cancel ignores late %s/finally and cannot release a newer busy read`, async (outcome) => {
      const view = await unknown(kind === 'source' ? 'create' : 'schema'); controlReads = true
      button('只读核对', view).click(); await settle()
      const old = jobs[1], signal = old.init.signal as AbortSignal
      button('取消核对', view).click(); await settle()
      expect(signal.aborted).toBe(true)
      expect(view.textContent).not.toContain('重新编辑（不重发）')
      expect(view.querySelector('[role="status"]')).toBeNull()
      const count = calls.length
      expect(button(kind === 'source' ? '添加来源' : '注册 Schema').disabled).toBe(true)
      button('只读核对', view).click(); await settle()
      expect(calls).toHaveLength(count + 1)
      if (outcome === 'resolve') old.resolve(json(list(kind === 'source' ? source : schema)))
      if (outcome === 'reject') old.reject(new Error('PRIVATE LATE FAILURE'))
      if (outcome === '401') old.resolve(error(401, 'unauthorized'))
      await settle()
      expect(get(authState).status).toBe('authenticated')
      expect(button('正在只读核对', view).disabled).toBe(true)
      expect(view.querySelector('[role="status"]')).toBeNull()
      expect(target.textContent).not.toContain('PRIVATE LATE FAILURE')
      jobs[2].resolve(json(list({ ...(kind === 'source' ? source : schema), active: false }))); await settle()
      expect(view.querySelector('[role="status"]')?.textContent).toBe('当前配置不同')
      expect(writes()).toHaveLength(1)
    })
  }
  const changes = ['state replacement', 'session replacement', 'original ABA', 'permissions in place', 'credentials in place', 'roles in place', 'expiry in place'] as const
  it.each(changes)('synchronously retires %s without a tick or extra refresh; old 401/finally cannot clear new write busy', async (change) => {
    page = mount(Page, { target, props: { tenantId: 'tenant-a' } }); await settle()
    const old = await start('create'), original = get(authState), current = original.session!
    const before = calls.length
    if (change === 'state replacement') authState.set({ ...original })
    if (change === 'session replacement') authState.set({ ...original, session: { ...current } })
    if (change === 'original ABA') login({ accessToken: 'other-token', subject: 'other-subject' })
    if (change === 'permissions in place') { current.permissions.delete('audit:policy:write'); authState.set(original); current.permissions.add('audit:policy:write') }
    if (change === 'credentials in place') { current.accessToken = 'other-token'; authState.set(original); current.accessToken = 'test-access' }
    if (change === 'roles in place') { current.roles.push('unrelated-role'); authState.set(original); current.roles.pop() }
    if (change === 'expiry in place') { current.expiresAt += 1000; authState.set(original); current.expiresAt -= 1000 }
    authState.set(original)
    expect((old.init.signal as AbortSignal).aborted).toBe(true)
    expect(calls).toHaveLength(before)
    force(button('添加来源')) // no tick: live auth and retired generation, not cached derived permissions
    expect(writes()).toHaveLength(2)
    const fresh = jobs[1]
    old.resolve(error(401, 'unauthorized')); await settle()
    expect(get(authState)).toBe(original)
    expect((fresh.init.signal as AbortSignal).aborted).toBe(false)
    expect(button('添加来源').disabled).toBe(true)
    expect(target.querySelector('[role="region"]')).toBeNull()
    expect(calls).toHaveLength(before + 1)
    fresh.resolve(error()); await settle(); expect(region('source').textContent).toContain('提交结果未知')
  })
  it.each(['resolve', 'reject'] as const)('permission ABA retires Schema write %s and does not publish or clear a newer busy registration', async (outcome) => {
    page = mount(Page, { target, props: { tenantId: 'tenant-a' } }); await settle()
    const old = await start('schema'), original = get(authState), current = original.session!
    current.permissions.delete('audit:policy:write'); authState.set(original)
    current.permissions.add('audit:policy:write'); authState.set(original)
    force(button('注册中…'))
    expect(writes()).toHaveLength(2)
    if (outcome === 'resolve') old.resolve(json(ack(old), 201))
    else old.reject(new Error('PRIVATE OLD SCHEMA ERROR'))
    await settle()
    expect(button('注册中…').disabled).toBe(true)
    expect(target.textContent).not.toContain('PRIVATE OLD SCHEMA ERROR')
    expect(schemaCard().querySelector('input')?.value).toBe('schema-a')
    jobs[1].resolve(error()); await settle(); expect(region('schema').textContent).toContain('提交结果未知')
  })
  it('checks live mutable permissions even without a store notification before a synthesized write', async () => {
    page = mount(Page, { target, props: { tenantId: 'tenant-a' } }); await settle()
    const original = get(authState)
    original.session!.permissions.delete('audit:policy:write')
    for (const [index, value] of ['source-a', 'Source A'].entries()) input(sourceCard(), index, value)
    force(button('添加来源')); await settle()
    expect(writes()).toHaveLength(0)
  })
  it('auth replacement clears an unknown snapshot and withdraws an in-flight review without auto GETs', async () => {
    const view = await unknown(); controlReads = true
    button('只读核对', view).click(); await settle()
    const old = jobs[1], original = get(authState), count = calls.length
    authState.set({ ...original, session: { ...original.session! } })
    expect((old.init.signal as AbortSignal).aborted).toBe(true)
    expect(calls).toHaveLength(count)
    old.resolve(json(list(source))); await settle()
    expect(target.querySelector('[role="region"]')).toBeNull()
    expect(calls).toHaveLength(count)
  })
  it.each(['resolve', 'reject', '401'] as const)('props A → B → A retires old %s without disturbing a new busy write or the old refresh protocol', async (outcome) => {
    login({ platform: true })
    page = mount(Harness, { target }); await settle()
    const old = await start('create')
    button('选择 B').click(); await settle(); button('选择 A').click(); await settle()
    expect((old.init.signal as AbortSignal).aborted).toBe(true)
    expect(calls.filter(({ path, init }) => path.includes('/sources?') && !init.method)).toHaveLength(3)
    expect(calls.filter(({ path }) => path.includes('/schemas?'))).toHaveLength(3)
    await fillSource(); expect(writes()).toHaveLength(2)
    if (outcome === 'resolve') old.resolve(json(ack(old), 201))
    if (outcome === 'reject') old.reject(new Error('PRIVATE OLD SOURCE ERROR'))
    if (outcome === '401') old.resolve(error(401, 'unauthorized'))
    await settle()
    expect(get(authState).status).toBe('authenticated')
    expect(target.textContent).not.toContain('PRIVATE OLD SOURCE ERROR')
    expect(button('添加来源').disabled).toBe(true)
    expect(target.querySelector('[role="region"]')).toBeNull()
    jobs[1].resolve(error()); await settle(); expect(region('source').textContent).toContain('提交结果未知')
  })
  for (const kind of ['source', 'schema'] as const) {
    it.each(['resolve', 'reject', '401'] as const)(`${kind}: synchronous permission ABA withdraws review %s and only a new explicit read may observe`, async (outcome) => {
      const view = await unknown(kind === 'source' ? 'create' : 'schema'); controlReads = true
      button('只读核对', view).click(); await settle()
      const old = jobs[1], original = get(authState), current = original.session!, count = calls.length
      current.permissions.delete('audit:policy:write'); authState.set(original)
      current.permissions.add('audit:policy:write'); authState.set(original)
      expect((old.init.signal as AbortSignal).aborted).toBe(true)
      expect(calls).toHaveLength(count)
      if (outcome === 'resolve') old.resolve(json(list(kind === 'source' ? source : schema)))
      if (outcome === 'reject') old.reject(new Error('PRIVATE RETIRED REVIEW'))
      if (outcome === '401') old.resolve(error(401, 'unauthorized'))
      await settle()
      expect(get(authState)).toBe(original)
      expect(target.querySelector('[role="region"]')).toBeNull()
      expect(target.textContent).not.toContain('PRIVATE RETIRED REVIEW')
      expect(calls).toHaveLength(count)
    })
    it(`${kind}: props A → B → A discards the old unknown snapshot and review`, async () => {
      login({ platform: true }); page = mount(Harness, { target }); await settle()
      const job = await start(kind === 'source' ? 'create' : 'schema'); job.resolve(error()); await settle()
      controlReads = true; button('只读核对', region(kind)).click(); await settle()
      const old = jobs[1]
      controlReads = false
      button('选择 B').click(); await settle(); button('选择 A').click(); await settle()
      expect((old.init.signal as AbortSignal).aborted).toBe(true)
      old.resolve(json(list(kind === 'source' ? source : schema))); await settle()
      expect(target.querySelector('[role="region"]')).toBeNull()
      expect(writes()).toHaveLength(1)
      expect(calls.filter(({ path, init }) => path.includes(kind === 'source' ? '/sources?' : '/schemas?') && !init.method)).toHaveLength(4)
    })
  }
  it('unsubscribes auth and retires both review and write tickets on unmount, even if Abort is ignored', async () => {
    const originalSubscribe = authState.subscribe
    let active = 0
    const spy = vi.spyOn(authState, 'subscribe').mockImplementation((run, invalidate) => {
      active += 1
      const stop = originalSubscribe(run, invalidate)
      return () => { active -= 1; stop() }
    })
    try {
      const view = await unknown(); await fillSchema(); controlReads = true
      button('只读核对', view).click(); await settle()
      expect(active).toBeGreaterThan(0)
      const schemaWrite = jobs[1], sourceReview = jobs[2]
      await unmount(page!); page = undefined
      expect(active).toBe(0)
      expect((schemaWrite.init.signal as AbortSignal).aborted).toBe(true)
      expect((sourceReview.init.signal as AbortSignal).aborted).toBe(true)
      schemaWrite.resolve(error(401, 'unauthorized')); sourceReview.reject(new Error('PRIVATE DETACHED ERROR')); await settle()
      expect(target.querySelector('[role="region"]')).toBeNull()
      expect(get(authState).status).toBe('authenticated')
    } finally { spy.mockRestore() }
  })
})
