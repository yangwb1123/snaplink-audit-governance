<script lang="ts">
  import { IrisButton } from '@iris-ui-kit/svelte'
  import { validObservation, type CatalogReviewState, type SourceSubmission, type SchemaSubmission } from '../pages/catalogWrite'

  let { kind, tenant, target, operation, configuration, state = 'idle', enabled = true, onRead, onCancel, onEdit }: {
    kind: 'source' | 'schema'
    tenant: string
    target: string
    operation: string
    configuration?: SourceSubmission['value'] | SchemaSubmission['value']
    state?: CatalogReviewState
    enabled?: boolean
    onRead: () => void
    onCancel: () => void
    onEdit: () => void
  } = $props()
  const configurationLabels: Record<string, string> = {
    tenant_id: '租户', id: 'Source ID', name: '名称', allowed_client_ids: '允许的 client_id',
    active: '允许写入', schema_id: 'Schema ID', version: '版本', event_type: '事件类型',
    classification: '数据分级', required_fields: '必填字段', allowed_fields: '允许的 payload 字段',
    encrypted_fields: '加密字段', searchable_fields: '可搜索字段',
  }
  const loading = $derived(state === 'loading')
  const results = {
    matching: '当前配置一致', different: '当前配置不同',
    missing: '当前未发现目标', unavailable: '无法核对当前配置',
  }
</script>

<div role="region" aria-label={kind === 'source' ? '来源变更结果核对' : 'Schema 变更结果核对'} class="result-panel">
  <h4>提交结果未知</h4>
  <p>本次提交：租户 {tenant} · {operation} · {target}</p>
  {#if configuration}
    <h5>提交配置快照（只读）</h5>
    <dl>{#each Object.entries(configuration) as [field, value] (field)}
      <dt>{configurationLabels[field] ?? field}</dt>
      <dd>{Array.isArray(value) ? (value.length ? value.join(', ') : '（空列表）') : typeof value === 'boolean' ? (value ? '是' : '否') : String(value)}</dd>
    {/each}</dl>
  {/if}
  <p>当前观察不是本次提交的执行证明；未发现不证明未执行；不要盲目重发</p>
  <p class="muted-copy">核对状态仅在本页内存；离开或更换会话不会撤销写入，也不证明回滚。</p>
  <div class="button-row">
    <IrisButton variant="outline" disabled={!enabled || loading} onclick={() => { if (enabled && !loading) onRead() }}>{loading ? '正在只读核对' : '只读核对'}</IrisButton>
    {#if loading}<IrisButton variant="outline" onclick={() => { if (loading) onCancel() }}>取消核对</IrisButton>{/if}
    {#if validObservation(state)}<IrisButton variant="outline" disabled={!enabled} onclick={() => { if (enabled && validObservation(state)) onEdit() }}>重新编辑（不重发）</IrisButton>{/if}
  </div>
  {#if state !== 'idle' && state !== 'loading'}<p role="status">{results[state]}</p>{/if}
</div>
