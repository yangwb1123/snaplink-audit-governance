<script lang="ts">
  import { IrisProvider, SkinProvider } from '@iris-ui-kit/svelte'
  import { skinEngine } from '../../skin'
  import ExportsPanel from './ExportsPanel.svelte'

  let { tenantId, initialId = '' }: { tenantId?: string; initialId?: string } = $props()
</script>

<SkinProvider engine={skinEngine}>
  <IrisProvider locale="zh-CN">
    <ExportsPanel {tenantId} {initialId} />
  </IrisProvider>
</SkinProvider>
