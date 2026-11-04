<script lang="ts">
  import { get } from 'svelte/store'
  import { onDestroy, onMount, untrack } from 'svelte'
  import { IrisButton, IrisCard, IrisDescriptions, IrisFormField, IrisInput } from '@iris-ui-kit/svelte'
  import type { QueryResult } from '../api/types'
  import { useAuditApi } from '../api/useAuditApi'
  import { authState, type AuthState } from '../auth/store'
  import ErrorNotice from '../components/ErrorNotice.svelte'
  import LoadingBlock from '../components/LoadingBlock.svelte'
  import HistoryTimeline from './HistoryTimeline.svelte'
  import { LatestLookup } from './lookupState'

  let { tenantId, initialType = '', initialId = '' }: { tenantId?: string; initialType?: string; initialId?: string } = $props()
  const lookupState = new LatestLookup()
  let aggregateType = $state('')
  let aggregateId = $state('')
  let result = $state<QueryResult | null>(null)
  let loading = $state(false)
  let error = $state<unknown>(null)
  let failedCursor = $state<string | null>(null)
  let firstCancelled = $state(false)
  let moreCancelled = $state(false)
  let activeSearchKey = ''
  let activeKind: 'first' | 'more' | null = null
  let activeController: AbortController | null = null

  // The page owns one synchronous auth observer so an A -> B -> original A
  // notification batch cannot leave an old adapter current between render ticks.
  let lastAuthSession = get(authState).session
  let lastAuthBinding = authBinding(get(authState))
  let authUnsubscribe: (() => void) | undefined
  let lastTenant = untrack(() => tenantId)
  let lastInitialType = untrack(() => initialType.trim())
  let lastInitialId = untrack(() => initialId.trim())

  onMount(() => {
    authUnsubscribe = authState.subscribe(handleAuthChange)
    const type = initialType.trim()
    const id = initialId.trim()
    if (!type || !id) return
    aggregateType = type
    aggregateId = id
    void lookup()
  })

  onDestroy(() => {
    authUnsubscribe?.()
    authUnsubscribe = undefined
    invalidateLookup()
  })

  $effect(() => {
    const currentTenant = tenantId
    const currentType = initialType.trim()
    const currentId = initialId.trim()
    const typeChanged = currentType !== lastInitialType
    const idChanged = currentId !== lastInitialId
    if (currentTenant === lastTenant && !typeChanged && !idChanged) return
    lastTenant = currentTenant
    lastInitialType = currentType
    lastInitialId = currentId
    untrack(() => {
      // Props may describe a new target, but only the original onMount deep link
      // or an explicit query starts a read. A change withdraws the old wait.
      if (typeChanged) aggregateType = currentType
      if (idChanged) aggregateId = currentId
      invalidateLookup()
    })
  })

  function authBinding(state: AuthState): string {
    const session = state.session
    // Snapshot mutable collections as well as credentials. This stays in memory
    // only; it is never exposed through the DOM, URL, storage or logs.
    return JSON.stringify([
      state.status,
      session?.subject,
      session?.tenantId,
      session?.platform,
      session?.accessToken,
      session?.idToken,
      session?.expiresAt,
      session ? [...session.permissions].sort() : [],
      session ? [...session.roles].sort() : [],
    ])
  }

  function handleAuthChange(state: AuthState): void {
    const session = state.session
    const binding = authBinding(state)
    if (session === lastAuthSession && binding === lastAuthBinding) return
    lastAuthSession = session
    lastAuthBinding = binding
    // Auth notifications withdraw the old observation and clear its data. They
    // never authorize a new read here; Shell remounts or an explicit query does.
    invalidateLookup()
  }

  function lookupKey(type = aggregateType.trim(), id = aggregateId.trim()): string {
    return JSON.stringify([tenantId ?? '', type, id])
  }

  function abortActive(): void {
    activeController?.abort()
    activeController = null
  }

  function invalidateLookup(): void {
    // Advance the generation before aborting. A transport that ignores
    // AbortSignal still cannot publish a result for the discarded context.
    lookupState.invalidate()
    activeSearchKey = ''
    activeKind = null
    abortActive()
    result = null
    error = null
    failedCursor = null
    loading = false
    firstCancelled = false
    moreCancelled = false
  }

  function requestIsCurrent(request: ReturnType<LatestLookup['begin']>, key: string): boolean {
    return lookupState.isCurrent(request, lookupKey()) && activeSearchKey === key
  }

  function updateAggregateType(value: string): void {
    aggregateType = value
    invalidateLookup()
  }

  function updateAggregateId(value: string): void {
    aggregateId = value
    invalidateLookup()
  }

  async function lookup(cursor = '', append = false): Promise<void> {
    const type = aggregateType.trim()
    const id = aggregateId.trim()
    if (!type || !id || loading) return
    const key = lookupKey(type, id)
    const previousResult = result
    if (
      append &&
      (!previousResult || activeSearchKey !== key || !cursor || previousResult.next_cursor !== cursor)
    ) return

    lookupState.invalidate()
    abortActive()
    const request = lookupState.begin(key)
    activeSearchKey = key
    const controller = new AbortController()
    activeController = controller
    activeKind = append ? 'more' : 'first'
    if (!append) result = null
    error = null
    failedCursor = null
    firstCancelled = false
    moreCancelled = false
    loading = true
    try {
      // Each read binds a fresh adapter to its own signal and preserves the
      // original aggregate method options object, including cursor: ''.
      const next = await useAuditApi({ signal: controller.signal }).getAggregateTimeline(type, id, {
        pageSize: 200,
        cursor,
        tenantId,
      })
      if (!requestIsCurrent(request, key)) return
      result = append && previousResult
        ? { ...next, items: [...previousResult.items, ...next.items] }
        : next
      failedCursor = null
    } catch (cause) {
      if (!requestIsCurrent(request, key)) return
      error = cause
      failedCursor = append ? cursor : null
    } finally {
      // The token, not a replaced result reference, decides whether this read
      // still owns the busy state.
      if (requestIsCurrent(request, key)) {
        loading = false
        activeKind = null
        if (activeController === controller) activeController = null
      }
    }
  }

  function retryLookup(): void {
    const cursor = failedCursor
    void (cursor ? lookup(cursor, true) : lookup())
  }

  function cancelFirst(): void {
    if (!loading || activeKind !== 'first') return
    // Invalidate this generation/key, then abort the transport and close only
    // the first-page wait as an explicit non-error state.
    lookupState.invalidate()
    activeSearchKey = ''
    abortActive()
    loading = false
    activeKind = null
    error = null
    failedCursor = null
    firstCancelled = true
    moreCancelled = false
  }

  function cancelMore(): void {
    if (!loading || activeKind !== 'more') return
    // Keep the loaded timeline, its service order, count and next_cursor. Only
    // the pending next-page generation is withdrawn.
    lookupState.invalidate()
    abortActive()
    loading = false
    activeKind = null
    error = null
    failedCursor = null
    firstCancelled = false
    moreCancelled = true
  }
</script>

<IrisCard variant="outline" class="aggregate-lookup-card" style="" header={undefined} footer={undefined}>
  <IrisFormField label="Aggregate Type">
    <IrisInput value={aggregateType} placeholder="例如 file" oninput={(event) => updateAggregateType(event.currentTarget.value)} />
  </IrisFormField>
  <IrisFormField label="Aggregate ID">
    <IrisInput
      value={aggregateId}
      placeholder="输入业务对象 ID"
      oninput={(event) => updateAggregateId(event.currentTarget.value)}
      onkeydown={(event) => event.key === 'Enter' && void lookup()}
    />
  </IrisFormField>
  <IrisButton variant="solid" disabled={!aggregateType.trim() || !aggregateId.trim() || loading} onclick={() => void lookup()}>
    {loading ? '读取中…' : '查询对象历史'}
  </IrisButton>
</IrisCard>
<ErrorNotice {error} onRetry={retryLookup} />
{#if loading && !result}
  <LoadingBlock label="正在读取聚合历史…" />
  <IrisButton type="button" size="sm" variant="outline" onclick={cancelFirst}>取消等待</IrisButton>
{:else if firstCancelled && !result}
  <p class="muted-copy" role="status">已取消等待；聚合历史未读取，可显式重试。</p>
  <IrisButton type="button" size="sm" variant="outline" onclick={() => void lookup()}>重试</IrisButton>
{/if}
{#if result}
  <div class="aggregate-result">
    <IrisCard variant="outline" style="" header={undefined} footer={undefined}>
      <IrisDescriptions
        style=""
        columns={3}
        items={[
          { label: '对象类型', value: aggregateType.trim() },
          { label: '对象 ID', value: aggregateId.trim() },
          { label: '事件总数', value: result.count },
        ]}
      />
    </IrisCard>
    <HistoryTimeline result={result} {tenantId} title="聚合版本历史" showVersion />
    {#if result.next_cursor}
      <div class="table-footer">
        <IrisButton variant="outline" disabled={loading} onclick={() => void lookup(result?.next_cursor ?? '', true)}>
          {loading ? '加载中…' : '加载下一页'}
        </IrisButton>
      </div>
    {/if}
    {#if loading}
      <div class="timeline-more-cancel">
        <IrisButton type="button" size="sm" variant="outline" onclick={cancelMore}>取消加载下一页</IrisButton>
      </div>
    {:else if moreCancelled}
      <p class="muted-copy" role="status">
        已取消下一次分页读取；已加载事件、原顺序和原 cursor 保持不变，可在上方使用同一 cursor 重试。
      </p>
    {/if}
  </div>
{/if}
