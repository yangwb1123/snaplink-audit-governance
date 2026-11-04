import { createEvidenceReporter } from './reporter'

export const EXPECTED_FACT_EXPECTATION_EVIDENCE_TOTAL = 2

// Fixed at two top-level tests. The count is not a reporter option, CLI value,
// environment override or child-report field.
const FactExpectationEvidenceReporter = createEvidenceReporter(EXPECTED_FACT_EXPECTATION_EVIDENCE_TOTAL)

export default FactExpectationEvidenceReporter
