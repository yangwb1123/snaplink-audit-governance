<script lang="ts">
  import { untrack } from 'svelte'
  import AggregateHistory from './AggregateHistory.svelte'

  let {
    tenantId = 'tenant-a',
    initialType = 'file',
    initialId = 'file-9',
  }: { tenantId?: string; initialType?: string; initialId?: string } = $props()
  let currentTenant = $state(untrack(() => tenantId))
  let currentType = $state(untrack(() => initialType))
  let currentId = $state(untrack(() => initialId))
</script>

<div class="harness-controls">
  <button type="button" onclick={() => (currentTenant = 'tenant-b')}>切换到租户 B</button>
  <button type="button" onclick={() => (currentTenant = 'tenant-a')}>切换到租户 A</button>
  <button type="button" onclick={() => (currentType = 'order')}>初始类型改为 order</button>
  <button type="button" onclick={() => (currentType = 'file')}>初始类型恢复 file</button>
  <button type="button" onclick={() => (currentId = 'file-8')}>初始 ID 改为 B</button>
  <button type="button" onclick={() => (currentId = 'file-9')}>初始 ID 恢复 A</button>
</div>
<AggregateHistory tenantId={currentTenant} initialType={currentType} initialId={currentId} />
