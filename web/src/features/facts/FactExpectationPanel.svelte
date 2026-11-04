<script lang="ts">
  import { onDestroy, untrack } from 'svelte'
  import { get } from 'svelte/store'
  import { can } from '../../auth/claims'
  import { authState, type AuthState } from '../../auth/store'
  import { compareFactExpectation, FACT_EXPECTATION_BOUNDARY, INCOMPLETE_OBSERVATION, parseFactExpectation, type FactComparison } from './factExpectation'
  import { readFactExpectationFile } from './fileRead'

  let { event, receipt, tenantId, eventId, contextKey = null }: {
    event: unknown; receipt: unknown; tenantId: string; eventId: string; contextKey?: unknown
  } = $props()
  type Summary = '尚未核对' | '正在本地核对' | '所选预期字段一致' | '所选预期或回执坐标不一致' | '无法核对' | '已取消本地核对'
  let summary = $state<Summary>('尚未核对')
  let file = $state.raw<File | null>(null)
  let comparison = $state.raw<FactComparison | null>(null)
  let busy = $state(false)
  let expired = $state(false)
  let generation = Symbol()
  let controller: AbortController | null = null
  let disposed = false

  function authBinding(state: AuthState): string {
    const session = state.session
    // Private in-memory binding only, including mutable collections.
    return JSON.stringify([state.status, session?.subject, session?.tenantId, session?.platform,
      session?.accessToken, session?.idToken, session?.expiresAt,
      session ? [...session.roles] : [], session ? [...session.permissions].sort() : []])
  }
  function authorized(state: AuthState): boolean {
    const session = state.session
    return Boolean(state.status === 'authenticated' && session && session.expiresAt > Date.now()
      && can(session, 'audit:event:read') && tenantId && eventId
      && (session.platform || session.tenantId === tenantId))
  }
  const ready = $derived(!expired && authorized($authState) && Boolean(event && receipt))

  function retire(next: Summary = '尚未核对', keepFile = false): void {
    // Revoke publication authority and remove old data BEFORE best-effort abort.
    generation = Symbol()
    const previous = controller
    controller = null
    if (!keepFile) file = null
    comparison = null
    busy = false
    summary = next
    try { previous?.abort() } catch { /* Publication authority is already retired. */ }
  }

  let previousAuth: AuthState | undefined
  let previousSession: AuthState['session'] | undefined
  let previousRoles: unknown
  let previousPermissions: unknown
  let previousBinding = ''
  const unsubscribe = authState.subscribe(state => {
    const binding = authBinding(state)
    const changed = previousAuth !== undefined && (state !== previousAuth || state.session !== previousSession
      || state.session?.roles !== previousRoles || state.session?.permissions !== previousPermissions || binding !== previousBinding)
    previousAuth = state; previousSession = state.session
    previousRoles = state.session?.roles; previousPermissions = state.session?.permissions; previousBinding = binding
    // Skip the initial synchronous delivery. Notifications never read/recompute.
    if (changed) untrack(() => retire())
  })

  $effect.pre(() => {
    void event; void receipt; void tenantId; void eventId; void contextKey
    untrack(() => retire())
  })
  $effect(() => {
    const expiresAt = $authState.session?.expiresAt
    expired = !expiresAt || expiresAt <= Date.now()
    if (!expiresAt || expiresAt <= Date.now()) return
    let timer: number | undefined
    const checkExpiry = () => {
      const remaining = expiresAt - Date.now()
      if (remaining <= 0) { expired = true; retire(); return }
      timer = window.setTimeout(checkExpiry, Math.min(remaining, 2_147_483_647))
    }
    checkExpiry()
    return () => { if (timer !== undefined) window.clearTimeout(timer) }
  })
  onDestroy(() => { disposed = true; unsubscribe(); retire() })

  function choose(change: Event): void {
    const input = change.currentTarget as HTMLInputElement
    const selected = input.files?.[0] ?? null
    input.value = '' // Do not retain or render the UA-managed filename/path.
    retire()
    if (authorized(get(authState)) && event && receipt) file = selected
  }

  async function compare(): Promise<void> {
    const selectedFile = file
    const state = get(authState)
    if (!selectedFile || !authorized(state) || !event || !receipt || disposed) { retire('无法核对'); return }
    retire('正在本地核对', true)
    const key = generation
    const capturedEvent = event, capturedReceipt = receipt, capturedTarget = contextKey
    const capturedTenant = tenantId, capturedId = eventId
    const capturedSession = state.session, capturedRoles = state.session?.roles, capturedPermissions = state.session?.permissions
    const binding = authBinding(state)
    const active = new AbortController()
    controller = active
    busy = true
    const current = () => {
      const live = get(authState)
      return !disposed && key === generation && controller === active && !active.signal.aborted && file === selectedFile
        && event === capturedEvent && receipt === capturedReceipt && contextKey === capturedTarget
        && tenantId === capturedTenant && eventId === capturedId && live === state && live.session === capturedSession
        && live.session?.roles === capturedRoles && live.session?.permissions === capturedPermissions
        && authBinding(live) === binding && authorized(live)
    }
    try {
      const bytes = await readFactExpectationFile(selectedFile, active.signal)
      if (!current()) return
      const expected = parseFactExpectation(bytes)
      const result = compareFactExpectation(expected, capturedEvent, capturedReceipt, { tenantId: capturedTenant, eventId: capturedId })
      if (!current()) return
      comparison = result
      summary = result.status === 'match' ? '所选预期字段一致' : result.status === 'mismatch' ? '所选预期或回执坐标不一致' : '无法核对'
    } catch {
      if (current()) { comparison = null; summary = '无法核对' }
    } finally {
      if (current()) { busy = false; controller = null }
    }
  }
</script>

<div role="region" aria-label="外证字段核对">
  <h3>外证字段核对</h3>
  <p>{FACT_EXPECTATION_BOUNDARY}</p>
  <p>仅在本地读取所选清单，不上传或保存。Blob.arrayBuffer 不能强行停止；取消本地核对不是服务端停止或回滚。</p>
  <p>回执 ledgered_at 仅检查非空字符串标记存在，不核验日期真实性或 HTTP 响应头。</p>
  {#if !ready}<p>{INCOMPLETE_OBSERVATION}</p>{/if}
  <label class="choose-file">
    选择清单
    <input class="private-file" type="file" aria-label="选择外证预期清单" accept=".json,application/json" disabled={!ready} onchange={choose} />
  </label>
  {#if file}<p>已选择清单</p>{/if}
  <div>
    <button type="button" disabled={!ready || !file} onclick={() => void compare()}>核对当前字段</button>
    {#if busy}<button type="button" onclick={() => retire('已取消本地核对')}>取消本地核对</button>{/if}
  </div>
  <p role="status" aria-live="polite" aria-atomic="true">{summary}</p>
  {#if comparison}
    <ul aria-label="固定字段检查项">
      {#each comparison.checks as check (check.label)}<li><span>{check.label}</span>: <span>{check.status}</span></li>{/each}
    </ul>
  {/if}
</div>

<style>
  .private-file { position: absolute; width: 1px; height: 1px; padding: 0; margin: -1px; overflow: hidden; clip-path: inset(50%); white-space: nowrap; border: 0; }
  .choose-file { display: inline-block; cursor: pointer; padding: 0.25rem; }
  .choose-file:focus-within { outline: 2px solid currentColor; }
</style>
