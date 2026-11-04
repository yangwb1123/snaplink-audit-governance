<script lang="ts">
  import EventDetail from './EventDetail.svelte'
  let tenantId = $state('tenant-a')
  let eventId = $state('event-a')
  let open = $state(true)
  export function replaceTenant(value: string): void { tenantId = value }
  export function replaceEventId(value: string): void { eventId = value }
  export function close(): void { open = false }
  export function reopen(): void { open = true }
</script>
{#if open}<EventDetail {eventId} {tenantId} onClose={() => (open = false)} />{/if}
