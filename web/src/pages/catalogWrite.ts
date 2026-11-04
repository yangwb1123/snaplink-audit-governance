import { ApiError } from '../api/client'
import type { EventSchema, SourceSystem } from '../api/types'

export type CatalogReviewResult = 'matching' | 'different' | 'missing' | 'unavailable'
export type CatalogReviewState = 'idle' | 'loading' | CatalogReviewResult

type SourceConfiguration = Readonly<Pick<SourceSystem, 'tenant_id' | 'id' | 'name' | 'active'>> & {
  readonly allowed_client_ids: readonly string[]
}
type SchemaConfiguration = Readonly<Pick<EventSchema, 'tenant_id' | 'schema_id' | 'version' | 'event_type' | 'classification' | 'active'>> & {
  readonly required_fields: readonly string[]
  readonly allowed_fields: readonly string[]
  readonly encrypted_fields: readonly string[]
  readonly searchable_fields: readonly string[]
}
export interface SourceSubmission {
  readonly operation: 'create' | 'update'
  readonly value: SourceConfiguration
}
export interface SchemaSubmission {
  readonly operation: 'register'
  readonly value: SchemaConfiguration
}

// Only submitted configuration is retained. Never keep a mutable form/row,
// response, credential, diagnostic or claimed execution receipt here.
export function snapshotSource(operation: SourceSubmission['operation'], source: Pick<SourceSystem, 'tenant_id' | 'id' | 'name' | 'active' | 'allowed_client_ids'>): SourceSubmission {
  return Object.freeze({ operation, value: Object.freeze({
    tenant_id: source.tenant_id, id: source.id, name: source.name, active: source.active,
    allowed_client_ids: Object.freeze([...(source.allowed_client_ids ?? [])]),
  }) })
}
export function snapshotSchema(schema: Pick<EventSchema, 'tenant_id' | 'schema_id' | 'version' | 'event_type' | 'classification' | 'active' | 'required_fields' | 'allowed_fields' | 'encrypted_fields' | 'searchable_fields'>): SchemaSubmission {
  return Object.freeze({ operation: 'register', value: Object.freeze({
    tenant_id: schema.tenant_id, schema_id: schema.schema_id, version: schema.version,
    event_type: schema.event_type, classification: schema.classification, active: schema.active,
    required_fields: Object.freeze([...(schema.required_fields ?? [])]),
    allowed_fields: Object.freeze([...(schema.allowed_fields ?? [])]),
    encrypted_fields: Object.freeze([...(schema.encrypted_fields ?? [])]),
    searchable_fields: Object.freeze([...(schema.searchable_fields ?? [])]),
  }) })
}

function record(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}
function nonempty(value: unknown): value is string { return typeof value === 'string' && value.length > 0 }
function key(value: unknown): value is string {
  // Match Go unicode.IsControl / unicode.IsSpace exactly: C1 controls are
  // invalid, while an embedded BOM is not Go whitespace. No new read caps.
  return nonempty(value) && !/[\p{Cc}\p{White_Space}/\\]/u.test(value)
}
function tenant(value: unknown): value is string { return key(value) && !value.includes(':') }
function strings(value: unknown, unique = false): boolean {
  // Go's omitempty slices and an explicit empty array share the empty default.
  // Nonempty values are exact strings, never trimmed/filtered/coerced.
  if (value === undefined) return true
  if (!Array.isArray(value)) return false
  const seen = new Set<string>()
  for (const item of value) {
    if (!nonempty(item)) return false
    if (unique && (item.trim() !== item || item.trim().length === 0 || seen.has(item))) return false
    seen.add(item)
  }
  return true
}
function metadata(row: Record<string, unknown>): boolean {
  // No historical date horizon or write-time resource caps on directory reads.
  return row.created_at === undefined || typeof row.created_at === 'string'
}
export function validSource(value: unknown): value is SourceSystem {
  return record(value) && tenant(value.tenant_id) && key(value.id) && nonempty(value.name) &&
    typeof value.active === 'boolean' && strings(value.allowed_client_ids, true) && metadata(value)
}
export function validSchema(value: unknown): value is EventSchema {
  return record(value) && tenant(value.tenant_id) && key(value.schema_id) && Number.isSafeInteger(value.version) &&
    Number(value.version) > 0 && nonempty(value.event_type) && typeof value.active === 'boolean' &&
    (value.classification === undefined || typeof value.classification === 'string') &&
    strings(value.required_fields) && strings(value.allowed_fields) && strings(value.encrypted_fields) &&
    strings(value.searchable_fields) && metadata(value)
}
function sameStrings(left: readonly string[] | undefined, right: readonly string[] | undefined): boolean {
  const a = [...(left ?? [])].sort(), b = [...(right ?? [])].sort()
  return a.length === b.length && a.every((value, index) => value === b[index])
}
function sameSource(expected: SourceConfiguration, row: SourceSystem): boolean {
  return expected.tenant_id === row.tenant_id && expected.id === row.id && expected.name === row.name &&
    expected.active === row.active && sameStrings(expected.allowed_client_ids, row.allowed_client_ids)
}
function sameSchema(expected: SchemaConfiguration, row: EventSchema): boolean {
  return expected.tenant_id === row.tenant_id && expected.schema_id === row.schema_id && expected.version === row.version &&
    expected.event_type === row.event_type && (expected.classification ?? '') === (row.classification ?? '') &&
    expected.active === row.active && sameStrings(expected.required_fields, row.required_fields) &&
    sameStrings(expected.allowed_fields, row.allowed_fields) && sameStrings(expected.encrypted_fields, row.encrypted_fields) &&
    sameStrings(expected.searchable_fields, row.searchable_fields)
}
export function acknowledgesSource(submission: SourceSubmission, value: unknown): boolean {
  return validSource(value) && sameSource(submission.value, value)
}
export function acknowledgesSchema(submission: SchemaSubmission, value: unknown): boolean {
  return validSchema(value) && sameSchema(submission.value, value)
}
function directory<T extends { tenant_id: string }>(value: unknown, expectedTenant: string,
  valid: (row: unknown) => row is T, identity: (row: T) => string): T[] | null {
  if (!record(value) || !Number.isInteger(value.count) || Number(value.count) < 0) return null
  // The existing non-paginated Go list handlers serialize a nil empty list as
  // items:null/count:0. Omitted items or a partial/miscounted list are not empty.
  const items: unknown = value.items === null && value.count === 0 ? [] : value.items
  if (!Array.isArray(items) || value.count !== items.length) return null
  const rows: T[] = []
  const seen = new Set<string>()
  for (const row of items) {
    if (!valid(row) || row.tenant_id !== expectedTenant) return null
    const id = identity(row)
    if (seen.has(id)) return null
    seen.add(id); rows.push(row)
  }
  return rows
}
export function reviewSources(submission: SourceSubmission, value: unknown): CatalogReviewResult {
  const rows = directory(value, submission.value.tenant_id, validSource, (row) => row.id)
  if (!rows) return 'unavailable'
  const target = rows.find((row) => row.id === submission.value.id)
  return !target ? 'missing' : sameSource(submission.value, target) ? 'matching' : 'different'
}
export function reviewSchemas(submission: SchemaSubmission, value: unknown): CatalogReviewResult {
  const rows = directory(value, submission.value.tenant_id, validSchema, (row) => JSON.stringify([row.schema_id, row.version]))
  if (!rows) return 'unavailable'
  const target = rows.find((row) => row.schema_id === submission.value.schema_id && row.version === submission.value.version)
  return !target ? 'missing' : sameSchema(submission.value, target) ? 'matching' : 'different'
}
export function validObservation(state: CatalogReviewState): boolean {
  return state === 'matching' || state === 'different' || state === 'missing'
}

/** OpenAPI sources POST/PUT and schemas POST x-error-mappings, backed by
 * handlers_governance/authz and ADR-0040/41/42's pre-commit rejections. A status
 * alone (including 400 internal_error from raw decoding) is NOT confirmation.
 * Network, caller withdrawal, store/unknown errors and malformed acks stay unknown. */
export function definiteCatalogRejection(cause: unknown): boolean {
  if (!(cause instanceof ApiError)) return false
  const pairs: Readonly<Record<number, readonly string[]>> = {
    400: ['invalid_request'], 401: ['unauthorized'], 403: ['forbidden'],
    404: ['not_found'], 409: ['conflict'],
    422: ['occurred_at_out_of_range', 'schema_not_found', 'tenant_mismatch'],
    429: ['quota_exceeded'],
  }
  return pairs[cause.status]?.includes(cause.code) === true
}
