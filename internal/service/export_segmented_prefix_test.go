package service

import (
	"bytes"
	"context"
	"errors"
	"io"
	"reflect"
	"testing"

	"github.com/snaplink/audit-governance/internal/domain"
)

type segmentedPrefixProbe struct {
	*generationArchive
	key          string
	reader       io.Reader
	opens        int
	closes       int
	wholeGets    int
	streamedPuts int
}

func (a *segmentedPrefixProbe) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	a.opens++
	if key != a.key {
		return nil, errors.New("unexpected streamed object in committed prefix fixture")
	}
	return segmentedCheckpointTestStream{Reader: a.reader, close: func() error { a.closes++; return nil }}, nil
}

func (a *segmentedPrefixProbe) Get(ctx context.Context, key string) ([]byte, error) {
	if key == a.key {
		a.wholeGets++
		return nil, errors.New("committed prefix must not use whole-object Get")
	}
	return a.generationArchive.Get(ctx, key)
}

func (a *segmentedPrefixProbe) PutStream(context.Context, string, io.ReaderAt, int64) error {
	a.streamedPuts++
	return errors.New("invalid prefix must stop before final streamed Put")
}

func TestSegmentedExportResumePreservesCommittedPrefixAfterArchiveStreamFailure(t *testing.T) {
	svc, _, objects := newGenerationService(t)
	old := leaveGeneratedPage(t, svc)
	key := old.Plan.Chunks[0].ObjectPath
	sealed, err := objects.Get(testCtx, key)
	if err != nil {
		t.Fatal(err)
	}
	if domain.HashBytes(sealed) != old.Plan.Chunks[0].SealedDigest {
		t.Fatal("fixture did not retrieve the authenticated committed page")
	}
	wrongDigest := bytes.Clone(sealed)
	wrongDigest[len(wrongDigest)-1] ^= 1
	for _, tc := range []struct {
		name   string
		reader io.Reader
	}{
		{name: "wrong ciphertext digest", reader: bytes.NewReader(wrongDigest)},
		{name: "late read error after exact bytes", reader: io.MultiReader(bytes.NewReader(sealed), checkpointReadError{errors.New("injected archive read failure")})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			expireCheckpoint(svc)
			base := &generationArchive{Store: objects, forbiddenSources: generatedSourceKeys(old.Plan)}
			probe := &segmentedPrefixProbe{generationArchive: base, key: key, reader: tc.reader}
			svc.Config.Archive = probe
			svc.runExport(testCtx, old.ID)

			if probe.opens != 1 || probe.closes != 1 || probe.wholeGets != 0 || probe.streamedPuts != 0 ||
				base.sourceGets.Load() != 0 || base.chunkPuts.Load() != 0 || base.finalPuts.Load() != 0 {
				t.Fatalf("invalid archive I/O: streamed opens=%d closes=%d, whole reads=%d, final stream puts=%d",
					probe.opens, probe.closes, probe.wholeGets, probe.streamedPuts)
			}
			after := leaseSnapshot(t, svc)
			job := after.Exports[old.ID]
			if job.Status != "running" || job.FinishedAt != nil || job.ObjectPath != "" || job.Digest != "" ||
				!reflect.DeepEqual(after.ExportPlans[old.ID], old.Plan) || len(after.ExportCheckpoints) != 0 {
				t.Fatal("faulty streamed prefix was regenerated, discarded, sealed, or terminally published")
			}
			if checkpointFactCount(t, svc, domain.AdminActionExportProgressed) != 1 ||
				checkpointFactCount(t, svc, domain.AdminActionExportCheckpointed) != 0 ||
				checkpointFactCount(t, svc, domain.AdminActionExportCompleted) != 0 {
				t.Fatal("faulty streamed prefix wrote an extra progress or terminal fact")
			}
		})
	}
}
