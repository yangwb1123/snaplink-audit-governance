<script lang="ts">
  import { onDestroy } from 'svelte'
  import { IrisProvider, SkinProvider } from '@iris-ui-kit/svelte'
  import { skinEngine } from '../../skin'
  import { holdCreateSession } from './createOwner.svelte'
  import HoldsPanel from './HoldsPanel.svelte'

  let { tenantId }: { tenantId?: string } = $props()
  const creates = holdCreateSession()
  onDestroy(() => creates.dispose())
</script>

<SkinProvider engine={skinEngine}>
  <IrisProvider locale="zh-CN">
    <HoldsPanel {tenantId} createOwner={creates.owner} />
  </IrisProvider>
</SkinProvider>
