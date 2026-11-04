import { createEvidenceReporter } from './reporter'

export const EXPECTED_CATALOG_EVIDENCE_TOTAL = 2

// Fixed at two top-level tests. The count is not a reporter option, CLI value,
// environment override or child-report field.
const CatalogEvidenceReporter = createEvidenceReporter(EXPECTED_CATALOG_EVIDENCE_TOTAL)

export default CatalogEvidenceReporter
