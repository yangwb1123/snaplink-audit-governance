import type { EventQuery } from '../api/types'
import { buildCalendarEventQuery, emptyEventFilters } from './eventQuery'

export interface EvidenceScopeDraft {
  sourceSystem: string
  eventType: string
  operationId: string
  actorId: string
  correlationId: string
  outcome: string
  targetId?: string
  causationId?: string
  traceId?: string
  aggregateType?: string
  aggregateId?: string
  streamId?: string
  payloadField?: string
  payloadDigest?: string
}

export const emptyEvidenceScope: EvidenceScopeDraft = {
  sourceSystem: '',
  eventType: '',
  operationId: '',
  actorId: '',
  correlationId: '',
  outcome: '',
}

export function defaultEvidenceRange(days: number, now = new Date()) {
  return {
    start: new Date(now.getTime() - days * 86_400_000),
    end: new Date(now.getTime()),
  }
}

export function evidenceScopeValidationError(scope: EvidenceScopeDraft): string | null {
  const fieldSet = Boolean((scope.payloadField ?? '').trim())
  const digestSet = Boolean((scope.payloadDigest ?? '').trim())
  return fieldSet !== digestSet ? 'Payload Field 与 Payload Digest 必须同时填写' : null
}

export function buildEvidenceScopeQuery(
  range: { start: Date | null; end: Date | null },
  scope: EvidenceScopeDraft,
): EventQuery | null {
  if (evidenceScopeValidationError(scope)) return null
  return buildCalendarEventQuery(
    range,
    {
      ...emptyEventFilters,
      sourceSystem: scope.sourceSystem,
      eventType: scope.eventType,
      operationId: scope.operationId,
      actorId: scope.actorId,
      correlationId: scope.correlationId,
      outcome: scope.outcome,
      targetId: scope.targetId ?? '',
      causationId: scope.causationId ?? '',
      traceId: scope.traceId ?? '',
      aggregateType: scope.aggregateType ?? '',
      aggregateId: scope.aggregateId ?? '',
      streamId: scope.streamId ?? '',
      payloadField: scope.payloadField ?? '',
      payloadDigest: scope.payloadDigest ?? '',
    },
    1000,
  )
}

function localDateLabel(value: Date): string {
  const year = String(value.getFullYear()).padStart(4, '0')
  const month = String(value.getMonth() + 1).padStart(2, '0')
  const day = String(value.getDate()).padStart(2, '0')
  return `${year}-${month}-${day}`
}

function isStartOfLocalDay(value: Date): boolean {
  return value.getHours() === 0 && value.getMinutes() === 0 && value.getSeconds() === 0 && value.getMilliseconds() === 0
}

export function evidenceScopeSummary(query: EventQuery): string {
  const unbounded = query.from.startsWith('0001-') || query.to.startsWith('0001-')
  const from = new Date(query.from)
  const to = new Date(query.to)
  if (!unbounded && isStartOfLocalDay(to)) to.setDate(to.getDate() - 1)
  // Persisted predicates are observations, not editable drafts. Do not rename
  // or drop historical conditions by applying the writer's trim here.
  const payloadField = query.payload_field ?? ''
  const digestSet = Boolean(query.payload_digest)
  const values = [
    unbounded ? '全部时间' : `${localDateLabel(from)} — ${localDateLabel(to)}`,
    query.source_system && `来源 ${query.source_system}`,
    query.event_type && `类型 ${query.event_type}`,
    query.operation_id && `操作 ${query.operation_id}`,
    query.actor_id && `主体 ${query.actor_id}`,
    query.correlation_id && `关联 ${query.correlation_id}`,
    query.outcome && `结果 ${query.outcome}`,
    query.target_id && `目标 ${query.target_id}`,
    query.causation_id && `因果 ${query.causation_id}`,
    query.trace_id && `Trace ${query.trace_id}`,
    query.aggregate_type && `聚合类型 ${query.aggregate_type}`,
    query.aggregate_id && `聚合ID ${query.aggregate_id}`,
    query.stream_id && `流 ${query.stream_id}`,
    payloadField && `字段 ${payloadField}`,
    digestSet && '字段摘要已设置（不展示值）',
    Boolean(payloadField) !== digestSet && '字段条件不完整',
  ]
  return values.filter(Boolean).join(' · ')
}
