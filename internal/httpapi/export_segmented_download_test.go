package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/snaplink/audit-governance/internal/auth"
	"github.com/snaplink/audit-governance/internal/domain"
	"github.com/snaplink/audit-governance/internal/security"
	"github.com/snaplink/audit-governance/internal/service"
	"github.com/snaplink/audit-governance/internal/store"
)

type segmentedDownloadArchive struct {
	exportReadPort
	path    string
	sealed  []byte
	onClose func(context.Context) error
	opens   atomic.Int32
	gets    atomic.Int32
	closes  atomic.Int32
}

func (a *segmentedDownloadArchive) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	if key != a.path {
		return nil, fmt.Errorf("unexpected archive stream %q", key)
	}
	a.opens.Add(1)
	return &segmentedDownloadObject{Reader: bytes.NewReader(a.sealed), close: func() error {
		a.closes.Add(1)
		if a.onClose != nil {
			return a.onClose(ctx)
		}
		return nil
	}}, nil
}

func (a *segmentedDownloadArchive) Get(ctx context.Context, key string) ([]byte, error) {
	if key == a.path {
		a.gets.Add(1)
		return nil, errors.New("segmented download must use archive.Open")
	}
	return a.exportReadPort.Get(ctx, key)
}

type segmentedDownloadObject struct {
	io.Reader
	close func() error
}

func (r *segmentedDownloadObject) Close() error { return r.close() }

func newSegmentedDownloadFixture(t *testing.T) *exportReadFixture {
	t.Helper()
	st, err := store.Open("")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	svc, err := service.New(st, service.Config{
		Now: func() time.Time { return time.Unix(1_700_000_000, 0).UTC() }, AllowDevSecrets: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	api := NewServer(svc, auth.Authenticator{AllowDev: true, JWTSecret: testJWTSecret, AllowLocalHS256: true}, log.New(io.Discard, "", 0))
	server := httptest.NewServer(api.Handler())
	t.Cleanup(server.Close)
	return &exportReadFixture{svc: svc, st: st, server: server}
}

func seedSegmentedDownload(t *testing.T, f *exportReadFixture, plain []byte) domain.ExportJob {
	t.Helper()
	job := domain.ExportJob{
		ID: "export-segmented", TenantID: "tenant-a", Status: "completed",
		ObjectPath: "exports/export-segmented.segmented.jsonl", Digest: domain.HashBytes(plain),
		Query:      domain.Query{From: time.Unix(1_700_000_000, 0).UTC(), To: time.Unix(1_700_000_020, 0).UTC()},
		EventCount: bytes.Count(plain, []byte{'\n'}),
	}
	if err := f.st.UpdateControl(testCtx, func(data *store.Snapshot) error {
		data.Exports[job.ID] = job
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return job
}

func sealSegmentedDownload(t *testing.T, f *exportReadFixture, job domain.ExportJob, plain []byte) []byte {
	t.Helper()
	sealed, err := security.EncryptSegmentedExport(plain, f.svc.Config.EncryptionKey, security.ExportBinding(job.TenantID, job.ID))
	if err != nil {
		t.Fatal(err)
	}
	return sealed
}

func assertSegmentedArchiveReads(t *testing.T, a *segmentedDownloadArchive) {
	t.Helper()
	if opens, gets, closes := a.opens.Load(), a.gets.Load(), a.closes.Load(); opens != 1 || gets != 0 || closes != 1 {
		t.Fatalf("archive opens=%d gets=%d closes=%d, want one open/close and no whole-object Get", opens, gets, closes)
	}
}

func countSegmentedExportRejections(t *testing.T, f *exportReadFixture, job domain.ExportJob) int {
	t.Helper()
	actions, err := f.svc.ListAdminActions(testCtx, job.TenantID, false, 100)
	if err != nil {
		t.Fatal(err)
	}
	rejected := 0
	for _, action := range actions {
		if action.Action == domain.AdminActionExportRejected && action.TargetID == job.ID {
			rejected++
		}
	}
	return rejected
}

func TestHTTPSegmentedExportDownloadVerifiesBeforeServing(t *testing.T) {
	line := []byte(`{"event_id":"segmented-legit-event","payload":{"note":"` + strings.Repeat("x", 512) + "\"}}\n")
	plain := bytes.Repeat(line, (2*security.SegmentedExportFrameBytes)/len(line))
	for _, name := range []string{"valid", "corrupt_suffix", "truncated_suffix", "wrong_job_same_digest", "wrong_digest", "close_failure"} {
		t.Run(name, func(t *testing.T) {
			f := newSegmentedDownloadFixture(t)
			job := seedSegmentedDownload(t, f, plain)
			a := &segmentedDownloadArchive{exportReadPort: f.svc.Config.Archive, path: job.ObjectPath}
			sealJob, sealPlain := job, plain
			switch name {
			case "wrong_job_same_digest":
				sealJob.ID = "other-job"
			case "wrong_digest":
				sealPlain = bytes.Replace(plain, []byte("legit"), []byte("other"), 1)
			case "close_failure":
				a.onClose = func(context.Context) error { return errors.New("private archive close failure") }
			}
			a.sealed = sealSegmentedDownload(t, f, sealJob, sealPlain)
			switch name {
			case "corrupt_suffix":
				a.sealed[len(a.sealed)-1] ^= 1
			case "truncated_suffix":
				a.sealed = a.sealed[:len(a.sealed)-1]
			}
			f.svc.Config.Archive = a
			response, body, _ := f.download(t, job.ID)
			assertSegmentedArchiveReads(t, a)
			if response.Header.Get("Cache-Control") != "no-store" {
				t.Fatal("download response must be no-store")
			}
			facts := exportFacts(t, f)
			rejected := countSegmentedExportRejections(t, f, job)
			if name == "valid" {
				if response.StatusCode != http.StatusOK || response.Header.Get("Content-Type") != "application/x-ndjson" ||
					response.Header.Get("Content-Length") != strconv.Itoa(len(plain)) ||
					response.Header.Get("Content-Disposition") != `attachment; filename="export-segmented.jsonl"` ||
					!bytes.Equal(body, plain) || facts[domain.AdminActionEventExport] != 1 || rejected != 0 {
					t.Fatalf("unexpected successful download: status=%d, headers=%v, bytes=%d, facts=%v, rejected=%d", response.StatusCode, response.Header, len(body), facts, rejected)
				}
				return
			}
			assertRejectedDownload(t, response.StatusCode, response.Header.Get("Content-Type"), body)
			if response.Header.Get("Content-Disposition") != "" || facts[domain.AdminActionEventExport] != 0 {
				t.Fatalf("rejected segmented download offered an attachment or recorded a successful download: headers=%v facts=%v", response.Header, facts)
			}
			if name != "close_failure" && rejected != 1 {
				t.Fatalf("failed verification must record one rejection fact, got %d", rejected)
			}
		})
	}
}

func TestHTTPSegmentedExportDownloadRechecksHoldAfterArchiveRead(t *testing.T) {
	f := newSegmentedDownloadFixture(t)
	if err := f.svc.CreateTenant(testCtx, "test", domain.Tenant{ID: "tenant-a", Name: "Tenant A", Active: true}); err != nil {
		t.Fatal(err)
	}
	if err := f.svc.AddSource(testCtx, "test", domain.SourceSystem{TenantID: "tenant-a", ID: "crm", Name: "CRM", Active: true}); err != nil {
		t.Fatal(err)
	}
	if err := f.svc.RegisterSchema(testCtx, "test", domain.EventSchema{
		TenantID: "tenant-a", SchemaID: "audit.event", Version: 1, EventType: "audit.event", Active: true,
	}); err != nil {
		t.Fatal(err)
	}
	_, err := f.svc.Ingest(testCtx, "tenant-a", domain.IngestPrincipal{ClientID: "crm"}, domain.Event{
		EventID: "segmented-hold-event", SourceSystem: "crm", EventType: "audit.event", SchemaID: "audit.event", SchemaVersion: 1,
		OccurredAt: time.Unix(1_700_000_010, 0).UTC(), Actor: domain.Actor{ID: "user-1"}, Action: "update", Outcome: "success",
		DataClassification: "internal", RetentionClass: "standard", IdempotencyKey: "segmented-hold-event",
		Payload: map[string]any{"resource": "invoice"},
	}, domain.StatusIndexed)
	if err != nil {
		t.Fatal(err)
	}
	plain := []byte("{\"event_id\":\"segmented-hold-event\"}\n")
	job := seedSegmentedDownload(t, f, plain)
	a := &segmentedDownloadArchive{exportReadPort: f.svc.Config.Archive, path: job.ObjectPath, sealed: sealSegmentedDownload(t, f, job, plain)}
	a.onClose = func(ctx context.Context) error {
		_, err := f.svc.CreateLegalHold(ctx, domain.LegalHold{
			ID: "hold-during-segmented-download", TenantID: job.TenantID, Name: "active case", Reason: "preserve evidence", CreatedBy: "hold-manager",
		})
		return err
	}
	f.svc.Config.Archive = a

	response, body, _ := f.download(t, job.ID)
	assertSegmentedArchiveReads(t, a)
	if response.StatusCode != http.StatusForbidden {
		t.Fatalf("newly committed Hold must prevent the download: status=%d, body=%s", response.StatusCode, body)
	}
	if response.Header.Get("Content-Disposition") != "" || strings.Contains(response.Header.Get("Content-Type"), "x-ndjson") || bytes.Contains(body, plain[:len(plain)-1]) {
		t.Fatalf("denied response exposed download content: headers=%v body=%s", response.Header, body)
	}
	var denied errorEnvelope
	if err := json.Unmarshal(body, &denied); err != nil || denied.Error.Code != "forbidden" || denied.Error.Reason != "legal_hold" || denied.Error.HoldID != "hold-during-segmented-download" {
		t.Fatalf("expected structured Hold denial: body=%s err=%v", body, err)
	}
	if facts := exportFacts(t, f); facts[domain.AdminActionEventExport] != 0 || facts[domain.AdminActionExportBlocked] != 1 {
		t.Fatalf("new Hold must record one blocked fact and no download fact: %v", facts)
	}
}
