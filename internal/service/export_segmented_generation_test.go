package service

import (
	"errors"
	"reflect"
	"testing"

	"github.com/snaplink/audit-governance/internal/domain"
)

func TestSegmentedExportSealedCheckpointRejectsChangedHoldSet(t *testing.T) {
	svc, _, _ := newGenerationService(t)
	claim := leaveGeneratedPage(t, svc)
	claim, _, _, err := svc.generateExportPageWithSeal(exportClaimContext(testCtx, claim), claim)
	if err != nil || claim.HoldBinding == "" {
		t.Fatalf("generate the last authenticated page: %v", err)
	}
	if _, err := svc.CreateLegalHold(testCtx, domain.LegalHold{
		TenantID: claim.TenantID, Name: "new hold", Reason: "preserve evidence", CreatedBy: "reviewer",
	}); err != nil {
		t.Fatal(err)
	}
	if err := svc.checkExportGenerationAccess(testCtx, claim); !errors.Is(err, errExportPlanInvalid) {
		t.Fatalf("changed Hold set did not block the pre-upload check: %v", err)
	}
	before := leaseSnapshot(t, svc)
	digest := domain.HashBytes([]byte("valid digest shape"))
	if _, err := svc.saveExportCheckpointDigests(testCtx, claim, 3, digest, digest, len(claim.Plan.Members)); !errors.Is(err, errExportPlanInvalid) {
		t.Fatalf("changed Hold set did not block the sealed checkpoint: %v", err)
	}
	if after := leaseSnapshot(t, svc); !reflect.DeepEqual(before, after) {
		t.Fatal("rejected seal consumed the running plan or wrote an audit fact")
	}
}
