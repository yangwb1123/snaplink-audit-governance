<script lang="ts">
  import { untrack } from 'svelte'
  import FactExpectationPanel from './FactExpectationPanel.svelte'
  let { initialEvent, initialReceipt }: { initialEvent: unknown; initialReceipt: unknown } = $props()
  let event = $state.raw(untrack(() => initialEvent))
  let receipt = $state.raw(untrack(() => initialReceipt))
  let tenantId = $state('platform-local')
  let eventId = $state('fixture-external-fact-1')
  let contextKey = $state.raw<object>({})
  let open = $state(true)
  export function replaceEvent(value: unknown): void { event = value }
  export function replaceReceipt(value: unknown): void { receipt = value }
  export function replaceTarget(): void { contextKey = {} }
  export function replaceTenant(value: string): void { tenantId = value }
  export function replaceEventId(value: string): void { eventId = value }
  export function close(): void { open = false }
  export function reopen(): void { open = true }
</script>
{#if open}<FactExpectationPanel {event} {receipt} {tenantId} {eventId} {contextKey} />{/if}
