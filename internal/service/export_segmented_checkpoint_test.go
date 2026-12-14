package service

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/snaplink/audit-governance/internal/archive"
	"github.com/snaplink/audit-governance/internal/domain"
	"github.com/snaplink/audit-governance/internal/security"
	"github.com/snaplink/audit-governance/internal/store"
)

const segmentedCheckpointRecord = `{"event_id":"event-1","stream_id":"operation-1","sequence":1,"hash":"chain-hash","tenant_id":"tenant-a","schema_id":"audit.event","schema_version":1}`

func sealedCheckpointFixture(t *testing.T, svc *Service, plain string, count int) (exportClaim, []byte) {
	t.Helper()
	job := domain.ExportJob{ID: "export-checkpoint", TenantID: "tenant-a"}
	sealed, err := security.EncryptSegmentedExport([]byte(plain), svc.Config.EncryptionKey, security.ExportBinding(job.TenantID, job.ID))
	if err != nil {
		t.Fatal(err)
	}
	cp := store.ExportCheckpoint{SealVersion: 3, ObjectPath: "exports/job.segmented.jsonl", EventCount: count, Digest: domain.HashBytes([]byte(plain)), SealedDigest: domain.HashBytes(sealed)}
	return exportClaim{ExportJob: job, Checkpoint: cp}, sealed
}

func TestAuthenticateSegmentedExportCheckpointAcrossFrameBoundary(t *testing.T) {
	svc := &Service{Config: Config{EncryptionKey: "test encryption key"}}
	largeRecord := strings.TrimSuffix(segmentedCheckpointRecord, "}") + `,"reason":"` + strings.Repeat("a", security.SegmentedExportFrameBytes+1) + `"}`
	secondRecord := strings.Replace(segmentedCheckpointRecord, "event-1", "event-2", 1)
	claim, sealed := sealedCheckpointFixture(t, svc, largeRecord+"\n"+secondRecord+"\n", 2)
	refs, err := svc.authenticateSegmentedExportCheckpoint(context.Background(), claim, sealed)
	if err != nil || len(refs) != 2 || refs[0].EventID != "event-1" || refs[1].EventID != "event-2" ||
		refs[0].StreamID != "operation-1" || refs[0].Sequence != 1 || refs[0].Hash != "chain-hash" {
		t.Fatalf("segmented checkpoint stable coordinates = %+v, %v", refs, err)
	}
}

func TestAuthenticateSegmentedExportCheckpointRejectsInvalidRecordsAndHashes(t *testing.T) {
	svc := &Service{Config: Config{EncryptionKey: "test encryption key"}}
	for _, tc := range []struct {
		name  string
		plain string
		count int
		alter func(*store.ExportCheckpoint)
	}{
		{name: "missing newline", plain: segmentedCheckpointRecord, count: 1},
		{name: "trailing blank line", plain: segmentedCheckpointRecord + "\n\n", count: 1},
		{name: "wrong tenant", plain: strings.Replace(segmentedCheckpointRecord, "tenant-a", "tenant-b", 1) + "\n", count: 1},
		{name: "wrong schema version", plain: strings.Replace(segmentedCheckpointRecord, `"schema_version":1`, `"schema_version":0`, 1) + "\n", count: 1},
		{name: "too few rows", plain: segmentedCheckpointRecord + "\n", count: 2},
		{name: "sealed digest", plain: segmentedCheckpointRecord + "\n", count: 1, alter: func(cp *store.ExportCheckpoint) { cp.SealedDigest = domain.HashBytes(nil) }},
		{name: "plain digest", plain: segmentedCheckpointRecord + "\n", count: 1, alter: func(cp *store.ExportCheckpoint) { cp.Digest = domain.HashBytes(nil) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			claim, sealed := sealedCheckpointFixture(t, svc, tc.plain, tc.count)
			if tc.alter != nil {
				tc.alter(&claim.Checkpoint)
			}
			refs, err := svc.authenticateSegmentedExportCheckpoint(context.Background(), claim, sealed)
			if refs != nil || !errors.Is(err, errExportCheckpointEvidence) {
				t.Fatalf("invalid checkpoint references = %+v, %v", refs, err)
			}
		})
	}
}

type segmentedCheckpointTestArchive struct {
	archive.Store // An unexpected Get or Put fails this test.
	open          func(context.Context, string) (io.ReadCloser, error)
}

func (a segmentedCheckpointTestArchive) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	return a.open(ctx, key)
}

type segmentedCheckpointTestStream struct {
	io.Reader
	close func() error
}

func (s segmentedCheckpointTestStream) Close() error { return s.close() }

type checkpointReadError struct{ error }

func (e checkpointReadError) Read([]byte) (int, error) { return 0, e.error }

func TestAuthenticateSegmentedExportCheckpointReopensAndDistinguishesArchiveErrors(t *testing.T) {
	svc := &Service{Config: Config{EncryptionKey: "test encryption key"}}
	claim, sealed := sealedCheckpointFixture(t, svc, segmentedCheckpointRecord+"\n", 1)
	tampered := bytes.Clone(sealed)
	tampered[len(tampered)-1] ^= 1
	for _, tc := range []struct {
		name     string
		reader   io.Reader
		closeErr error
		wantErr  error
	}{
		{name: "valid", reader: bytes.NewReader(sealed)},
		{name: "read conflict", reader: io.MultiReader(bytes.NewReader(sealed), checkpointReadError{domain.ErrConflict}), wantErr: domain.ErrConflict},
		{name: "close conflict", reader: bytes.NewReader(sealed), closeErr: domain.ErrConflict, wantErr: domain.ErrConflict},
		{name: "close conflict after tamper", reader: bytes.NewReader(tampered), closeErr: domain.ErrConflict, wantErr: domain.ErrConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var opens, closes int
			svc.Config.Archive = segmentedCheckpointTestArchive{open: func(readCtx context.Context, key string) (io.ReadCloser, error) {
				opens++
				if _, ok := readCtx.Deadline(); !ok || key != claim.Checkpoint.ObjectPath {
					t.Fatalf("invalid archive Open boundary %v, %q", readCtx, key)
				}
				return segmentedCheckpointTestStream{Reader: tc.reader, close: func() error { closes++; return tc.closeErr }}, nil
			}}
			refs, err := svc.authenticateSegmentedExportCheckpoint(ctx, claim, nil)
			if !errors.Is(err, tc.wantErr) || errors.Is(err, errExportCheckpointEvidence) || opens != 1 || closes != 1 {
				t.Fatalf("checkpoint result %+v, %v, opens=%d closes=%d", refs, err, opens, closes)
			}
			if (tc.wantErr == nil && len(refs) != 1) || (tc.wantErr != nil && refs != nil) {
				t.Fatalf("checkpoint references = %+v, %v", refs, err)
			}
		})
	}
}
