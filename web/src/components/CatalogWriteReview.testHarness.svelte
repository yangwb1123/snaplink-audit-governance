<script lang="ts">
  import CatalogWriteReview from './CatalogWriteReview.svelte'
  import type { CatalogReviewState } from '../pages/catalogWrite'
  let { kind = 'source' }: { kind?: 'source' | 'schema' } = $props()
  let reviewState = $state<CatalogReviewState>('idle')
  let enabled = $state(true)
  let reads = $state(0), cancels = $state(0), edits = $state(0)
</script>
<button onclick={() => (reviewState = 'matching')}>匹配夹具</button>
<button onclick={() => (reviewState = 'different')}>不同夹具</button>
<button onclick={() => (reviewState = 'missing')}>缺失夹具</button>
<button onclick={() => (reviewState = 'unavailable')}>失败夹具</button>
<button onclick={() => (enabled = false)}>撤回权限夹具</button>
<output>reads:{reads} cancels:{cancels} edits:{edits}</output>
<CatalogWriteReview {kind} tenant="tenant-a" target="exact-target v7" operation="明确提交" state={reviewState} {enabled}
  onRead={() => { reads += 1; reviewState = 'loading' }}
  onCancel={() => { cancels += 1; reviewState = 'idle' }}
  onEdit={() => { edits += 1 }} />
