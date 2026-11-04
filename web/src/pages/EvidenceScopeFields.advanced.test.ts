// @vitest-environment happy-dom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { mount, tick, unmount } from 'svelte'
import Harness from './EvidenceScopeFields.advanced.testHarness.svelte'
import { emptyEvidenceScope, type EvidenceScopeDraft } from './evidenceScope'

const advancedFields = [
  ['targetId', 'Target ID'], ['causationId', 'Causation ID'], ['traceId', 'Trace ID'],
  ['aggregateType', 'Aggregate Type'], ['aggregateId', 'Aggregate ID'], ['streamId', 'Stream ID'],
  ['payloadField', 'Payload Field'], ['payloadDigest', 'Payload Digest'],
] as const
const pairError = 'Payload Field 与 Payload Digest 必须同时填写'
let target: HTMLDivElement
let component: ReturnType<typeof mount> | undefined
async function settle(): Promise<void> { await tick(); await tick() }
function input(label: string): HTMLInputElement {
  const node = [...target.querySelectorAll<HTMLLabelElement>('label[for]')].find((candidate) => candidate.textContent?.trim() === label)
  expect(node, `accessible label ${label}`).toBeDefined()
  const control = document.getElementById(node!.htmlFor)
  expect(control).toBeInstanceOf(HTMLInputElement)
  return control as HTMLInputElement
}
async function fill(label: string, value: string): Promise<void> {
  const control = input(label)
  control.value = value; control.dispatchEvent(new Event('input', { bubbles: true })); await settle()
}
async function toggle(): Promise<void> {
  target.querySelector('summary')!.click(); await settle()
}
function summary(): string { return target.querySelector('[data-scope-summary]')!.textContent! }

beforeEach(() => { target = document.createElement('div'); document.body.append(target) })
afterEach(async () => {
  if (component) await unmount(component)
  component = undefined; target.remove(); vi.restoreAllMocks()
})

describe('real evidence scope editor advanced disclosure', () => {
  it('starts with a native closed disclosure, exact accessible labels and safe optional defaults', async () => {
    component = mount(Harness, { target }); await settle()
    const details = target.querySelector('details')!
    expect(details).toBeInstanceOf(HTMLDetailsElement)
    expect(details.open).toBe(false)
    expect(details.querySelector('summary')!.textContent).toBe('高级范围条件')
    expect(details.querySelectorAll('input')).toHaveLength(8)
    for (const [, label] of advancedFields) {
      expect(input(label).value).toBe('')
      expect(input(label).disabled).toBe(false)
      expect(details.contains(input(label))).toBe(true)
    }
    for (const label of ['来源系统', '事件类型', 'Operation ID', 'Actor ID', 'Correlation ID', '结果']) {
      expect(details.contains(input(label))).toBe(false)
    }
    expect(input('Payload Digest').type).toBe('password')
    expect(details.querySelector('button')).toBeNull()
    expect(details.querySelector('input[type="checkbox"]')).toBeNull()
    expect(target.textContent).toContain('不自动补全或计算摘要')
    expect(target.querySelector('[role="alert"]')).toBeNull()
  })

  it('preserves all raw input callbacks and the safe query summary across close/reopen without submit or I/O', async () => {
    const onScopeChange = vi.fn(), onRangeChange = vi.fn(), onSubmit = vi.fn()
    const fetch = vi.spyOn(globalThis, 'fetch')
    const storage = [vi.spyOn(Storage.prototype, 'setItem'), vi.spyOn(Storage.prototype, 'getItem')]
    const logs = [vi.spyOn(console, 'log'), vi.spyOn(console, 'info'), vi.spyOn(console, 'warn'), vi.spyOn(console, 'error'), vi.spyOn(console, 'debug')]
    const originalUrl = window.location.href
    component = mount(Harness, { target, props: { onScopeChange, onRangeChange, onSubmit } }); await settle()
    const originalDates = target.querySelector('[data-range]')!.textContent
    await toggle(); expect(target.querySelector('details')!.open).toBe(true)
    await fill('来源系统', ' source.example ')
    for (const [key, label] of advancedFields) {
      const value = key === 'payloadDigest' ? ' synthetic-editor-digest-canary ' : ` ${key}/value `
      await fill(label, value)
      expect(onScopeChange).toHaveBeenLastCalledWith(key, value)
    }
    const before = summary()
    expect(before).toContain('目标 targetId/value')
    expect(before).toContain('字段 payloadField/value')
    expect(before).toContain('字段摘要已设置（不展示值）')
    expect(before).not.toContain('synthetic-editor-digest-canary')
    await toggle(); expect(target.querySelector('details')!.open).toBe(false)
    expect(summary()).toBe(before)
    await toggle(); expect(target.querySelector('details')!.open).toBe(true)
    for (const [key, label] of advancedFields) {
      expect(input(label).value).toBe(key === 'payloadDigest' ? ' synthetic-editor-digest-canary ' : ` ${key}/value `)
    }
    expect(onScopeChange).toHaveBeenCalledTimes(9)
    expect(onRangeChange).not.toHaveBeenCalled()
    expect(onSubmit).not.toHaveBeenCalled()
    expect(fetch).not.toHaveBeenCalled()
    for (const spy of [...storage, ...logs]) expect(spy).not.toHaveBeenCalled()
    expect(target.querySelector('[data-range]')!.textContent).toBe(originalDates)
    expect(window.location.href).toBe(originalUrl)
    expect(target.textContent).not.toContain('synthetic-editor-digest-canary')
  })

  it.each([
    ['field', ''], ['', 'synthetic-editor-orphan-canary'], ['field', ' \t'], [' \t', 'synthetic-editor-orphan-canary'],
  ])('exposes the fixed pair alert even while collapsed and does not autofill case %#', async (payloadField, payloadDigest) => {
    component = mount(Harness, { target, props: { initialScope: { ...emptyEvidenceScope, payloadField, payloadDigest } } }); await settle()
    const alert = target.querySelector('[role="alert"]')!
    expect(alert.textContent).toBe(pairError)
    expect(alert.closest('details')).toBeNull()
    expect(summary()).toBe('范围无效')
    expect(input('Payload Field').value).toBe(payloadField)
    expect(input('Payload Digest').value).toBe(payloadDigest)
    expect(target.textContent).not.toContain('synthetic-editor-orphan-canary')
    await toggle()
    await fill('Payload Field', ' field ')
    await fill('Payload Digest', ' synthetic-editor-corrected-canary ')
    expect(target.querySelector('[role="alert"]')).toBeNull()
    expect(summary()).toContain('字段摘要已设置（不展示值）')
    await fill('Payload Field', ' \t')
    expect(target.querySelector('[role="alert"]')!.textContent).toBe(pairError)
    await fill('Payload Digest', ' \t')
    expect(target.querySelector('[role="alert"]')).toBeNull()
  })

  it('inherits disabled on every new control without clearing values or changing disclosure semantics', async () => {
    const initialScope: EvidenceScopeDraft = { ...emptyEvidenceScope, targetId: 'target/value', payloadField: 'field', payloadDigest: 'synthetic-disabled-canary' }
    component = mount(Harness, { target, props: { initialScope, initiallyDisabled: true } }); await settle()
    expect([...target.querySelectorAll<HTMLInputElement>('.evidence-scope-form input')].every((control) => control.disabled)).toBe(true)
    expect([...target.querySelectorAll<HTMLButtonElement>('[data-iris-date-range-picker] button')].every((control) => control.disabled)).toBe(true)
    await toggle(); expect(target.querySelector('details')!.open).toBe(true)
    for (const [, label] of advancedFields) expect(input(label).disabled).toBe(true)
    expect(input('Payload Digest').value).toBe('synthetic-disabled-canary')
    ;[...target.querySelectorAll('button')].find((control) => control.textContent === '切换禁用')!.click(); await settle()
    for (const [, label] of advancedFields) expect(input(label).disabled).toBe(false)
    expect(input('Target ID').value).toBe('target/value')
    expect(input('Payload Digest').type).toBe('password')
  })

  it('retains the real calendar controls and delivers range changes without touching scope callbacks', async () => {
    const onRangeChange = vi.fn(), onScopeChange = vi.fn(), onSubmit = vi.fn()
    component = mount(Harness, { target, props: { onRangeChange, onScopeChange, onSubmit } }); await settle()
    const picker = target.querySelector('[data-iris-date-range-picker]')!
    for (const control of picker.querySelectorAll('input')) expect(control.readOnly).toBe(true)
    const start = picker.querySelector<HTMLButtonElement>('[data-iris-date-range-picker-start]')!
    expect(start.type).toBe('button')
    start.click(); await settle()
    const day = target.querySelector<HTMLButtonElement>('[data-iris-calendar-day-iso="2026-08-05"]')!
    expect(day).not.toBeNull(); day.click(); await settle()
    expect(onRangeChange).toHaveBeenLastCalledWith({ start: new Date(2026, 7, 5), end: new Date(2026, 7, 23) })
    target.querySelector<HTMLButtonElement>('[data-iris-calendar-day-iso="2026-08-20"]')!.click(); await settle()
    expect(onRangeChange).toHaveBeenLastCalledWith({ start: new Date(2026, 7, 5), end: new Date(2026, 7, 20) })
    expect(summary()).toBe('2026-08-05 — 2026-08-20')
    expect(onScopeChange).not.toHaveBeenCalled()
    expect(onSubmit).not.toHaveBeenCalled()
  })

  it('renders known predicate values as text, not HTML', async () => {
    component = mount(Harness, { target, props: { initialScope: { ...emptyEvidenceScope, targetId: '<img src=x onerror="synthetic">', payloadField: '<script>synthetic</script>', payloadDigest: 'synthetic-markup-canary' } } }); await settle()
    expect(summary()).toContain('目标 <img src=x onerror="synthetic">')
    expect(summary()).toContain('字段 <script>synthetic</script>')
    expect(target.querySelector('[data-scope-summary] img, [data-scope-summary] script')).toBeNull()
    expect(summary()).not.toContain('synthetic-markup-canary')
  })
})
