<script lang="ts">
  import { untrack } from 'svelte'
  import { IrisProvider, SkinProvider } from '@iris-ui-kit/svelte'
  import { skinEngine } from '../skin'
  import EvidenceScopeFields, { type DateRange } from './EvidenceScopeFields.svelte'
  import { buildEvidenceScopeQuery, emptyEvidenceScope, evidenceScopeSummary, type EvidenceScopeDraft } from './evidenceScope'

  let {
    initialScope = { ...emptyEvidenceScope },
    initialRange = { start: new Date(2026, 7, 1), end: new Date(2026, 7, 23) },
    initiallyDisabled = false,
    onScopeChange = () => {},
    onRangeChange = () => {},
    onSubmit = () => {},
  }: {
    initialScope?: EvidenceScopeDraft
    initialRange?: DateRange
    initiallyDisabled?: boolean
    onScopeChange?: (field: keyof EvidenceScopeDraft, value: string) => void
    onRangeChange?: (range: DateRange) => void
    onSubmit?: () => void
  } = $props()
  let scope = $state<EvidenceScopeDraft>(untrack(() => ({ ...initialScope })))
  let range = $state<DateRange>(untrack(() => initialRange))
  let disabled = $state(untrack(() => initiallyDisabled))
  const query = $derived(buildEvidenceScopeQuery(range, scope))
</script>

<SkinProvider engine={skinEngine}>
  <IrisProvider locale="zh-CN">
    <button type="button" onclick={() => (disabled = !disabled)}>切换禁用</button>
    <form onsubmit={(event) => { event.preventDefault(); onSubmit() }}>
      <EvidenceScopeFields {range} {scope} {disabled}
        onRangeChange={(next) => { range = next; onRangeChange(next) }}
        onScopeChange={(field, value) => { scope = { ...scope, [field]: value }; onScopeChange(field, value) }} />
    </form>
    <output data-scope-summary>{query ? evidenceScopeSummary(query) : '范围无效'}</output>
    <output data-range>{range.start?.toISOString()} / {range.end?.toISOString()}</output>
  </IrisProvider>
</SkinProvider>
