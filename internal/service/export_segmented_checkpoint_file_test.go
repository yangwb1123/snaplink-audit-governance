package service

import (
	"bytes"
	"context"
	"io"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/snaplink/audit-governance/internal/archive"
	"github.com/snaplink/audit-governance/internal/domain"
	"github.com/snaplink/audit-governance/internal/security"
	"github.com/snaplink/audit-governance/internal/store"
)

func TestExportSegmentedCheckpointSurvivesFileRestart(t *testing.T) {
	const jobID, tenantID = "checkpoint-job", "tenant-a"
	path := filepath.Join(t.TempDir(), "state.json")
	st, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := st.Close(); err != nil {
			t.Error(err)
		}
	})
	fileArchive := &archive.FileStore{Dir: filepath.Join(t.TempDir(), "archive")}
	objects := &segmentedCheckpointArchive{checkpointArchive: &checkpointArchive{Store: fileArchive}, fileArchive: fileArchive}
	svc := newServiceOn(t, st)
	svc.Config.Archive = objects
	seedTestDomain(t, svc)
	seedGenerationEvents(t, svc, 0, 1)
	seedLeaseExport(t, svc, jobID, tenantID)
	claim, won, err := svc.claimPendingExport(t.Context(), jobID)
	if err != nil || !won {
		t.Fatalf("could not claim original export: %v", err)
	}
	// Build just the post-Put boundary using a real committed source record.
	// The generation restart fixture separately exercises the multi-page writer.
	event, err := svc.GetEvent(t.Context(), tenantID, "", "generation-0000")
	if err != nil {
		t.Fatal(err)
	}
	plain, err := encodeExportEvents(t.Context(), []domain.Event{event})
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := security.EncryptSegmentedExport(plain, svc.Config.EncryptionKey, security.ExportBinding(tenantID, jobID))
	if err != nil {
		t.Fatal(err)
	}
	cp := store.ExportCheckpoint{
		Version: 1, SealVersion: 3, JobID: jobID, TenantID: tenantID,
		ObjectPath: "exports/" + safeName(jobID) + "-" + domain.HashBytes([]byte(claim.Owner))[:32] + ".segmented.jsonl",
		Binding:    svc.exportCheckpointBinding(claim.ExportJob), SealedDigest: domain.HashBytes(sealed),
		Digest: domain.HashBytes(plain), EventCount: 1, CreatedAt: svc.Now(),
	}
	cp.Signature = svc.signExportCheckpoint(cp)
	if !svc.validExportCheckpoint(claim.ExportJob, cp, svc.Now()) {
		t.Fatal("fixture did not create a properly bound v3 checkpoint")
	}
	if err := objects.Put(t.Context(), cp.ObjectPath, sealed); err != nil {
		t.Fatal(err)
	}
	if err := st.UpdateControl(t.Context(), func(data *store.Snapshot) error {
		data.ExportCheckpoints[jobID] = cp
		svc.appendAdminAction(data, svc.adminAction(tenantID, "governance-worker", domain.AdminActionExportCheckpointed, "export", jobID, "stage=sealed version=1"))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := reopened.Close(); err != nil {
			t.Error(err)
		}
	})
	restarted := newServiceOn(t, reopened)
	restarted.Config.Archive = objects
	restarted.Config.Now = func() time.Time { return pinnedNow.Add(time.Hour) }
	if loaded := leaseSnapshot(t, restarted).ExportCheckpoints[jobID]; loaded != cp {
		t.Fatal("reopened file lost the exact sealed checkpoint")
	}
	if _, err := restarted.Ingest(t.Context(), tenantID, crmPrincipal, testEvent("segmented-late", "generation-operation", pinnedNow.Add(30*time.Second)), domain.StatusArchived); err != nil {
		t.Fatal(err)
	}
	objects.armed.Store(true)
	puts, gets, opens := objects.puts.Load(), objects.gets.Load(), objects.opens.Load()
	restarted.runExport(t.Context(), jobID)
	data := leaseSnapshot(t, restarted)
	completed := data.Exports[jobID]
	if completed.Status != "completed" || completed.ObjectPath != cp.ObjectPath || completed.Digest != cp.Digest ||
		completed.EventCount != 1 || completed.StartedAt == nil || !completed.StartedAt.Equal(*claim.StartedAt) ||
		len(data.ExportLeases) != 0 || len(data.ExportCheckpoints) != 0 || len(data.ExportPlans) != 0 {
		t.Fatal("restart did not publish the exact original output and clear active metadata")
	}
	if objects.puts.Load() != puts || objects.gets.Load() != gets || objects.opens.Load() != opens+1 {
		t.Fatal("sealed checkpoint restart did more than stream its original object once")
	}
	if checkpointFactCount(t, restarted, domain.AdminActionExportCheckpointed) != 1 ||
		checkpointFactCount(t, restarted, domain.AdminActionExportResumed) != 1 ||
		checkpointFactCount(t, restarted, domain.AdminActionExportCompleted) != 1 {
		t.Fatal("restart lost or duplicated stage and terminal facts")
	}
	if !strings.HasSuffix(completed.ObjectPath, ".segmented.jsonl") {
		t.Fatal("restart changed the segmented format suffix")
	}
	sealedAfter, err := fileArchive.Get(t.Context(), completed.ObjectPath)
	if err != nil || !bytes.Equal(sealedAfter, sealed) {
		t.Fatalf("restart changed the archived object: %v", err)
	}
	decoded, err := restarted.VerifyExportDownload(t.Context(), tenantID, jobID, sealedAfter)
	if err != nil || !bytes.Equal(decoded, plain) {
		t.Fatalf("reopened job did not verify the exact original JSONL: %v", err)
	}
}

type segmentedCheckpointArchive struct {
	*checkpointArchive
	fileArchive *archive.FileStore
	opens       atomic.Int64
}

func (a *segmentedCheckpointArchive) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	a.opens.Add(1)
	return a.fileArchive.Open(ctx, key)
}
