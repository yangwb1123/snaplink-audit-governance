import { describe, expect, it } from 'vitest'
import type { EventQuery } from '../api/types'
import {
  buildEvidenceScopeQuery,
  defaultEvidenceRange,
  emptyEvidenceScope,
  evidenceScopeSummary,
  evidenceScopeValidationError,
  type EvidenceScopeDraft,
} from './evidenceScope'

const mappings = [
  ['targetId', 'target_id'],
  ['causationId', 'causation_id'],
  ['traceId', 'trace_id'],
  ['aggregateType', 'aggregate_type'],
  ['aggregateId', 'aggregate_id'],
  ['streamId', 'stream_id'],
  ['payloadField', 'payload_field'],
  ['payloadDigest', 'payload_digest'],
] as const
const baseScope = {
  sourceSystem: ' source.example ', eventType: ' event.example ', operationId: ' operation/example ',
  actorId: ' actor/example ', correlationId: ' correlation/example ', outcome: ' custom outcome ',
}
// An ordinary, structurally compatible object, not an excess-property check or a new helper API.
const advancedScope = {
  ...baseScope,
  targetId: ' target/example ', causationId: ' cause/example ', traceId: ' trace/example ',
  aggregateType: ' aggregate type ', aggregateId: ' aggregate/example ', streamId: ' stream/example ',
  payloadField: ' customer.email ', payloadDigest: ' synthetic-digest-canary/not-a-format ',
}
const range = { start: new Date(2026, 7, 1), end: new Date(2026, 7, 23) }
const baseQuery: EventQuery = {
  from: range.start.toISOString(), to: new Date(2026, 7, 24).toISOString(), page_size: 1000,
  source_system: 'source.example', event_type: 'event.example', operation_id: 'operation/example',
  actor_id: 'actor/example', correlation_id: 'correlation/example', outcome: 'custom outcome',
}
const advancedQuery: EventQuery = {
  ...baseQuery,
  target_id: 'target/example', causation_id: 'cause/example', trace_id: 'trace/example',
  aggregate_type: 'aggregate type', aggregate_id: 'aggregate/example', stream_id: 'stream/example',
  payload_field: 'customer.email', payload_digest: 'synthetic-digest-canary/not-a-format',
}
const baseSummary = '2026-08-01 — 2026-08-23 · 来源 source.example · 类型 event.example · 操作 operation/example · 主体 actor/example · 关联 correlation/example · 结果 custom outcome'

describe('shared evidence scope payload-pair validation', () => {
  const message = 'Payload Field 与 Payload Digest 必须同时填写'
  it.each([
    [{}, null],
    [{ payloadField: '', payloadDigest: '' }, null],
    [{ payloadField: ' \t\n', payloadDigest: '  ' }, null],
    [{ payloadField: ' field ', payloadDigest: ' arbitrary digest ' }, null],
    [{ payloadField: 'field' }, message],
    [{ payloadDigest: 'synthetic-canary' }, message],
    [{ payloadField: 'field', payloadDigest: ' \t' }, message],
    [{ payloadField: ' \n', payloadDigest: 'synthetic-canary' }, message],
  ] as const)('returns the fixed pair reason or null for case %# without mutation', (pair, expected) => {
    const scope: EvidenceScopeDraft = Object.freeze({ ...emptyEvidenceScope, ...pair })
    const before = { ...scope }
    expect(evidenceScopeValidationError(scope)).toBe(expected)
    expect(scope).toEqual(before)
  })
})

describe('advanced evidence scope: existing helper regressions', () => {
  it.each(mappings)('preserves and trims %s as %s instead of silently dropping it', (draftKey, queryKey) => {
    const query = buildEvidenceScopeQuery(range, advancedScope)
    expect(query?.[queryKey]).toBe(advancedScope[draftKey].trim())
  })

  it('keeps the original six-key empty draft and original default query shape', () => {
    expect(emptyEvidenceScope).toEqual({ sourceSystem: '', eventType: '', operationId: '', actorId: '', correlationId: '', outcome: '' })
    expect(buildEvidenceScopeQuery(range, emptyEvidenceScope)).toEqual({
      from: range.start.toISOString(), to: new Date(2026, 7, 24).toISOString(), page_size: 1000,
      source_system: '', event_type: '', operation_id: '', actor_id: '', correlation_id: '', outcome: '',
      target_id: '', causation_id: '', trace_id: '', aggregate_type: '', aggregate_id: '', stream_id: '',
      payload_field: '', payload_digest: '',
    })
    expect(buildEvidenceScopeQuery(range, baseScope)).toMatchObject(baseQuery)
  })

  it('does not mutate the scope, range or Dates and returns independent query objects', () => {
    const scope = Object.freeze({ ...advancedScope })
    const selection = Object.freeze({ start: new Date(range.start), end: new Date(range.end) })
    const before = [selection.start.getTime(), selection.end.getTime()]
    const first = buildEvidenceScopeQuery(selection, scope)!
    const second = buildEvidenceScopeQuery(selection, scope)!
    expect(first).toEqual(advancedQuery)
    expect(first).not.toBe(second)
    first.target_id = 'changed-return-only'
    first.payload_digest = 'changed-return-only'
    expect(second).toEqual(advancedQuery)
    expect(scope).toEqual(advancedScope)
    expect([selection.start.getTime(), selection.end.getTime()]).toEqual(before)
  })

  it('keeps calendar-exclusive ends, including a same-day selection', () => {
    const start = new Date(2026, 9, 25)
    const end = new Date(start)
    expect(buildEvidenceScopeQuery({ start, end }, advancedScope)).toEqual({
      ...advancedQuery, from: start.toISOString(), to: new Date(2026, 9, 26).toISOString(),
    })
    expect(end.getTime()).toBe(start.getTime())
  })

  it('preserves precise non-midnight times and imposes no year or window limit', () => {
    const start = new Date('1800-01-01T01:02:03.004Z')
    const end = new Date('2500-12-31T12:34:56.789Z')
    expect(buildEvidenceScopeQuery({ start, end }, advancedScope)).toEqual({
      ...advancedQuery, from: start.toISOString(), to: end.toISOString(),
    })
    expect(end.toISOString()).toBe('2500-12-31T12:34:56.789Z')
  })

  it('keeps default ranges detached from now and from each other', () => {
    const now = new Date('2026-10-01T01:02:03.004Z')
    const first = defaultEvidenceRange(30, now)
    const second = defaultEvidenceRange(30, now)
    expect(first.start.toISOString()).toBe('2026-09-01T01:02:03.004Z')
    expect(first.end.toISOString()).toBe(now.toISOString())
    expect(first.start).not.toBe(first.end)
    expect(first.end).not.toBe(now)
    first.end.setFullYear(2000)
    first.start.setFullYear(2000)
    expect(now.toISOString()).toBe('2026-10-01T01:02:03.004Z')
    expect(second.end.toISOString()).toBe(now.toISOString())
    expect(second.start.toISOString()).toBe('2026-09-01T01:02:03.004Z')
  })

  it.each([
    { start: null, end: range.end }, { start: range.start, end: null },
    { start: new Date(NaN), end: range.end }, { start: range.start, end: new Date(NaN) },
    { start: range.end, end: range.start },
    { start: new Date('2026-08-01T12:00:00Z'), end: new Date('2026-08-01T12:00:00Z') },
  ])('retains null for invalid time selection %#', (selection) => {
    expect(buildEvidenceScopeQuery(selection, advancedScope)).toBeNull()
  })

  it.each([
    ['customer.email', ''], ['', 'synthetic-digest-canary'],
    ['customer.email', ' \t\n'], [' \t\n', 'synthetic-digest-canary'],
  ])('rejects an incomplete trimmed payload pair %# before building a query', (payloadField, payloadDigest) => {
    const scope = { ...emptyEvidenceScope, payloadField, payloadDigest }
    expect(buildEvidenceScopeQuery(range, scope)).toBeNull()
    expect(scope).toEqual({ ...emptyEvidenceScope, payloadField, payloadDigest })
  })

  it.each([['', ''], [' \t\n', '  '], [' customer.email ', ' arbitrary/digest ']])(
    'accepts both empty or both supplied after trim %#', (payloadField, payloadDigest) => {
      const scope = { ...emptyEvidenceScope, payloadField, payloadDigest }
      expect(buildEvidenceScopeQuery(range, scope)).toMatchObject({ payload_field: payloadField.trim(), payload_digest: payloadDigest.trim(), page_size: 1000 })
    },
  )

  it('adds no character, length or digest format validation', () => {
    const unusual = ` /<synthetic> 空格 ${'x'.repeat(9000)} `
    const scope = { ...advancedScope, targetId: unusual, payloadField: unusual, payloadDigest: unusual }
    expect(buildEvidenceScopeQuery(range, scope)).toMatchObject({ target_id: unusual.trim(), payload_field: unusual.trim(), payload_digest: unusual.trim() })
  })

  it('retains the complete original summary string and unbounded-time wording', () => {
    expect(evidenceScopeSummary(baseQuery)).toBe(baseSummary)
    expect(evidenceScopeSummary({ ...baseQuery, from: '0001-01-01T00:00:00Z' })).toBe(baseSummary.replace('2026-08-01 — 2026-08-23', '全部时间'))
    expect(evidenceScopeSummary({ ...baseQuery, to: '0001-01-01T00:00:00Z' })).toBe(baseSummary.replace('2026-08-01 — 2026-08-23', '全部时间'))
    expect(evidenceScopeSummary({ from: baseQuery.from, to: baseQuery.to })).toBe('2026-08-01 — 2026-08-23')
    expect(evidenceScopeSummary({ from: '0001-01-01T00:00:00Z', to: '0001-01-01T00:00:00Z' })).toBe('全部时间')
  })

  it.each([
    ['target_id', '目标 target/example'], ['causation_id', '因果 cause/example'],
    ['trace_id', 'Trace trace/example'], ['aggregate_type', '聚合类型 aggregate type'],
    ['aggregate_id', '聚合ID aggregate/example'], ['stream_id', '流 stream/example'],
    ['payload_field', '字段 customer.email'],
  ] as const)('makes persisted %s visible in summaries', (_key, text) => {
    expect(evidenceScopeSummary(advancedQuery)).toContain(text)
  })

  it('shows the full known scope but never the raw payload digest or unknown fields', () => {
    const persisted = { ...advancedQuery, unknown_predicate: 'unknown-secret-canary' }
    const before = { ...persisted }
    expect(evidenceScopeSummary(persisted)).toBe(`${baseSummary} · 目标 target/example · 因果 cause/example · Trace trace/example · 聚合类型 aggregate type · 聚合ID aggregate/example · 流 stream/example · 字段 customer.email · 字段摘要已设置（不展示值）`)
    expect(evidenceScopeSummary(persisted)).not.toContain('synthetic-digest-canary')
    expect(evidenceScopeSummary(persisted)).not.toContain('unknown-secret-canary')
    expect(persisted).toEqual(before)
  })

  it.each([
    { payload_field: 'customer.email', payload_digest: '' },
    { payload_field: '', payload_digest: 'synthetic-orphan-digest-canary' },
    { payload_field: undefined, payload_digest: 'synthetic-orphan-digest-canary' },
    { payload_field: 'customer.email', payload_digest: undefined },
  ])('marks incomplete historical payload conditions without exposing orphan digests %#', (pair) => {
    const summary = evidenceScopeSummary({ ...baseQuery, ...pair })
    expect(summary).toContain('字段条件不完整')
    if (pair.payload_field) expect(summary).toContain('字段 customer.email')
    if (pair.payload_digest) expect(summary).toContain('字段摘要已设置（不展示值）')
    expect(summary).not.toContain('synthetic-orphan-digest-canary')
  })

  it('does not discard persisted whitespace-only payload conditions', () => {
    const summary = evidenceScopeSummary({ ...baseQuery, payload_field: ' \t', payload_digest: ' \n' })
    expect(summary).toContain('字段  \t')
    expect(summary).toContain('字段摘要已设置（不展示值）')
    expect(summary).not.toContain('字段条件不完整')
    expect(summary).not.toContain('\n')
  })
})

describe('controller persisted-predicate exactness', () => {
  it('does not rename the persisted field by trimming its original bytes', () => {
    const query = Object.freeze({ ...baseQuery, payload_field: ' field-with-spaces ', payload_digest: 'synthetic-private-digest' })
    const summary = evidenceScopeSummary(query)
    expect(summary).toContain('字段  field-with-spaces ')
    expect(summary).toContain('字段摘要已设置（不展示值）')
    expect(summary).not.toContain('synthetic-private-digest')
    expect(query.payload_field).toBe(' field-with-spaces ')
  })
  it('does not call an existing whitespace digest absent or incomplete', () => {
    const summary = evidenceScopeSummary({ ...baseQuery, payload_field: 'field', payload_digest: ' \t' })
    expect(summary).toContain('字段摘要已设置（不展示值）')
    expect(summary).not.toContain('字段条件不完整')
    expect(summary).not.toContain('\t')
  })
  it('does not silently drop a historical whitespace-only pair', () => {
    const summary = evidenceScopeSummary({ ...baseQuery, payload_field: ' ', payload_digest: ' ' })
    expect(summary).toContain('字段 ')
    expect(summary).toContain('字段摘要已设置（不展示值）')
    expect(summary).not.toContain('字段条件不完整')
    expect(summary).not.toBe(baseSummary)
  })
})
