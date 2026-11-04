import { createEvidenceReporter } from './reporter'

export const EXPECTED_GOVERNANCE_SCOPE_EVIDENCE_TOTAL = 2

// Fixed at two top-level journeys. The count is not a reporter option, CLI
// value, environment override or child-report field.
const GovernanceScopeEvidenceReporter = createEvidenceReporter(2)

export default GovernanceScopeEvidenceReporter
