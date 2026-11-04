package service

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/snaplink/audit-governance/internal/domain"
	"github.com/snaplink/audit-governance/internal/store"
)

// Keep the real file backend, archive Put/eviction, management/read facts and
// both tenant hot/cold documents. This is not the scripted Load oracle below.
func TestJobListOperationRealV2FileWithdrawalAndRestart(t *testing.T) {
	svc, path := catalogControlFileFixture(t)
	sourceArchive := svc.Config.Archive
	svc.Config.Archive = nil // only the new neighbor event deliberately stays hot
	event := testEvent("job-list-hot", "job-list-neighbor", pinnedNow.Add(2*time.Second))
	event.TenantID = "tenant-b"
	event.Payload["value"] = json.Number("10")
	if _, err := svc.Ingest(testCtx, "tenant-b", crmPrincipal, event, domain.StatusLedgered); err != nil {
		t.Fatal(err)
	}
	seedWorkLists(t, svc)
	control := catalogControlFileImage(t, path)
	var disk store.Snapshot
	if err := json.Unmarshal(control.raw, &disk); err != nil || disk.LayoutVersion != 2 || len(disk.Events) != 0 || len(disk.Receipts) != 0 || !svc.Store.HotCold(testCtx) {
		t.Fatal("job list oracle requires a real control-only v2 file")
	}
	before, err := svc.Store.Snapshot(testCtx)
	if err != nil || len(before.Events) != 1 || len(before.Receipts) != 2 || len(before.AdminActions) != 7 {
		t.Fatal("job list fixture lost real hot/archived evidence or management facts")
	}
	reads, err := svc.Store.ReadAdminTrail(testCtx)
	if err != nil || len(reads) != 1 || reads[0].Action != domain.AdminActionEventRead {
		t.Fatal("job list fixture lost its independent original read fact")
	}
	images := admissionEvidenceFiles(t, filepath.Dir(path))
	if len(images) != 4 {
		t.Fatal("job list oracle needs both tenant hot documents and cold ledgers")
	}
	images[path] = control
	images[path+".admin-trail.jsonl"] = catalogControlFileImage(t, path+".admin-trail.jsonl")
	archiveFiles := 0
	if err := filepath.WalkDir(filepath.Join(filepath.Dir(path), "archive"), func(ownedPath string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !entry.IsDir() {
			images[ownedPath] = catalogControlFileImage(t, ownedPath)
			archiveFiles++
		}
		return nil
	}); err != nil || archiveFiles == 0 {
		t.Fatal("job list fixture needs real archived object bytes")
	}
	ledger := func(current *Service) map[string][]store.LedgerRecord {
		t.Helper()
		records := map[string][]store.LedgerRecord{}
		versions := map[string]int{}
		for _, tenant := range []string{"tenant-a", "tenant-b"} {
			if err := current.Store.LedgerScan(testCtx, tenant, func(record store.LedgerRecord) error {
				records[tenant] = append(records[tenant], record)
				if record.RecordType == store.LedgerReceipt {
					if record.Receipt == nil || record.Receipt.TenantID != tenant {
						t.Error("job list observation lost committed receipt tenant binding")
					}
					if record.Version > versions[record.Key] {
						versions[record.Key] = record.Version
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
		if len(versions) != 2 || versions[store.EventKey("tenant-a", "catalog-archived")] != 2 || versions[store.EventKey("tenant-b", "job-list-hot")] != 2 {
			t.Error("job list observation/restart lost exact receipt versions")
		}
		return records
	}
	originalLedger := ledger(svc)
	objects := &checkpointArchive{Store: sourceArchive}
	check := func(current *Service, phase string) {
		t.Helper()
		current.Config.Archive = objects
		ctx, cancel := context.WithCancel(testCtx)
		cancel()
		exports, exportErr := current.ListExports(ctx, "tenant-a", "alice", domain.JobQuery{})
		restores, restoreErr := current.ListRestores(ctx, "tenant-a", "alice", domain.JobQuery{})
		t.Logf("real_v2_pre_cancel phase=%s method=ListExports layout=%d err=%v items=%d count=%d cursor=%q nil=%t control_bytes=%d", phase, disk.LayoutVersion, exportErr, len(exports.Items), exports.Count, exports.NextCursor, exports.Items == nil, len(control.raw))
		t.Logf("real_v2_pre_cancel phase=%s method=ListRestores layout=%d err=%v items=%d count=%d cursor=%q nil=%t control_bytes=%d", phase, disk.LayoutVersion, restoreErr, len(restores.Items), restores.Count, restores.NextCursor, restores.Items == nil, len(control.raw))
		if !errors.Is(exportErr, context.Canceled) || !reflect.DeepEqual(exports, domain.JobPage[domain.ExportSummary]{}) {
			t.Error("real v2 pre-cancel ListExports must return cancellation and a zero page")
		}
		if !errors.Is(restoreErr, context.Canceled) || !reflect.DeepEqual(restores, domain.JobPage[domain.RestoreRun]{}) {
			t.Error("real v2 pre-cancel ListRestores must return cancellation and a zero page")
		}
		exports, exportErr = current.ListExports(testCtx, "tenant-a", "alice", domain.JobQuery{PageSize: 1})
		restores, restoreErr = current.ListRestores(testCtx, "tenant-a", "alice", domain.JobQuery{View: "actionable"})
		if exportErr != nil || exports.Count != 3 || len(exports.Items) != 1 || exports.Items[0].ID != "export-c" || exports.NextCursor == "" || restoreErr != nil || restores.Count != 1 || len(restores.Items) != 1 || restores.Items[0].CreatedBy != "bob" {
			t.Fatal("real v2 normal lists lost original paging or actionable selection")
		}
		exports.Items[0].ID, restores.Items[0].Reason = "caller", "caller"
		other, err := current.ListExports(testCtx, "tenant-b", "alice", domain.JobQuery{})
		if err != nil || other.Count != 1 || len(other.Items) != 1 || other.Items[0].ID != "foreign" {
			t.Error("real v2 work list widened exact tenant selection")
		}
		after, snapshotErr := current.Store.Snapshot(testCtx)
		trail, trailErr := current.Store.ReadAdminTrail(testCtx)
		if snapshotErr != nil || trailErr != nil || !reflect.DeepEqual(after, before) || !reflect.DeepEqual(trail, reads) || !reflect.DeepEqual(ledger(current), originalLedger) {
			t.Error("job list observation/restart changed control, evidence, receipt versions or facts")
		}
		assertAdmissionEvidenceFilesUnchanged(t, images)
		if objects.gets.Load() != 0 || objects.puts.Load() != 0 || current.Store.OperationDeadlineExhaustions() != 0 {
			t.Error("job list observation touched WORM or counted cancellation as a deadline")
		}
	}
	check(svc, "before-close")
	if err := svc.Store.Close(); err != nil {
		t.Fatal(err)
	}
	check(reopenHoldControlFile(t, path), "after-restart")
}

// Script the actual Load boundary independently of the real v2 fixture. A
// valid captured snapshot must not hide a Load error or a withdrawn request.
type jobListOperationBackend struct {
	*catalogControlBackend
	loadCtx       context.Context
	cancelOnError bool
}

func (b *jobListOperationBackend) Load(ctx context.Context) (*store.Snapshot, error) {
	b.loadCtx = ctx
	data, err := b.catalogControlBackend.Load(ctx)
	if b.cancelOnError {
		b.cancel()
	}
	return data, err
}

func jobListOperationSnapshot() *store.Snapshot {
	data := store.NewSnapshot()
	data.Tenants["tenant-a"] = domain.Tenant{ID: "tenant-a"}
	data.Tenants["tenant-b"] = domain.Tenant{ID: "tenant-b"}
	rows := []struct {
		id, owner, operation, exportStatus, restoreStatus string
		offset                                            time.Duration
	}{
		{"a", "alice", "op-a", "completed", "rejected", -2 * time.Minute},
		{"b", "alice", "op-b", "pending", "pending_approval", -time.Minute},
		{"c", "bob", "op-a", "running", "pending_approval", 0},
		{"d", "alice", "op-a", "completed", "approved", 0},
		{"e", "Alice", "op-b", "failed", "rejected", 0},
		{"f", "", "op-b", "cancelled", "pending_approval", time.Minute},
		{"g", "bob", "op-a", "historical-unknown", "historical-unknown", 2 * time.Minute},
		{"field", "alice", "op-a", "completed", "approved", -3 * time.Minute},
	}
	for _, row := range rows {
		at := pinnedNow.Add(row.offset)
		started, finished := at.Add(time.Second), at.Add(2*time.Second)
		approved, rejected := at.Add(3*time.Second), at.Add(4*time.Second)
		code := domain.ExportFailureExecution
		if row.id == "g" {
			code = "private-unrecognized-diagnostic"
		}
		key := row.id
		if key == "field" {
			key = "foreign-looking-map-key"
		}
		data.Exports[key] = domain.ExportJob{ID: "e-" + row.id, TenantID: "tenant-a", RequestedBy: row.owner, Query: domain.Query{OperationID: row.operation, PayloadDigest: "private-filter"}, Status: row.exportStatus, RetryOf: "predecessor-" + row.id, FailureCode: code, CreatedAt: at, StartedAt: &started, FinishedAt: &finished, ObjectPath: "private-object", Digest: "private-digest", EventCount: 42, Error: "private-error"}
		data.RestoreRuns[key] = domain.RestoreRun{ID: "r-" + row.id, TenantID: "tenant-a", OperationID: row.operation, Status: row.restoreStatus, Reason: "review-" + row.id, CreatedBy: row.owner, CreatedAt: at, ApprovedBy: "approver-" + row.id, ApprovedAt: &approved, RejectedBy: "rejecter-" + row.id, RejectedAt: &rejected}
	}
	for _, tenant := range []string{"tenant-b", "tenant-ab", "unregistered", "组织.1-_"} {
		data.Exports[tenant] = domain.ExportJob{ID: "e-" + tenant, TenantID: tenant, RequestedBy: "alice", Status: "completed", CreatedAt: pinnedNow.Add(time.Hour)}
		data.RestoreRuns[tenant] = domain.RestoreRun{ID: "r-" + tenant, TenantID: tenant, CreatedBy: "bob", Status: "pending_approval", CreatedAt: pinnedNow.Add(time.Hour)}
	}
	// The row's tenant is authoritative, not a map-key prefix.
	data.Exports["tenant-a-miskeyed"] = domain.ExportJob{ID: "e-miskeyed", TenantID: "tenant-ab", Status: "completed", CreatedAt: pinnedNow}
	data.RestoreRuns["tenant-a-miskeyed"] = domain.RestoreRun{ID: "r-miskeyed", TenantID: "tenant-ab", Status: "pending_approval", CreatedAt: pinnedNow}
	return data
}

func jobListOperationNoEffects(t *testing.T, backend *catalogControlBackend, objects *checkpointArchive) {
	t.Helper()
	if backend.loadsForUpdate != 0 || backend.saves != 0 || backend.appends != 0 || objects.gets.Load() != 0 || objects.puts.Load() != 0 {
		t.Errorf("work list wrote state/facts or touched WORM: LoadForUpdate=%d Save=%d append=%d Get=%d Put=%d", backend.loadsForUpdate, backend.saves, backend.appends, objects.gets.Load(), objects.puts.Load())
	}
}

func jobListOperationZero[T any](page domain.JobPage[T]) bool {
	return page.Items == nil && page.Count == 0 && page.NextCursor == ""
}

type jobListOperationRead[T any] func(*Service, context.Context, string, string, domain.JobQuery) (domain.JobPage[T], error)

func jobListOperationLoadCases[T any](t *testing.T, read jobListOperationRead[T]) {
	t.Helper()
	type callerValueKey struct{}
	for _, tc := range []struct {
		name, mode, cursor string
		cancelOnError      bool
	}{
		{name: "success", mode: "success"},
		{name: "load-error", mode: "load-error"},
		{name: "load-error-valid-snapshot", mode: "load-error-with-snapshot"},
		{name: "load-error-before-cursor", mode: "load-error-with-snapshot", cursor: "invalid-cursor"},
		{name: "load-error-before-withdrawal", mode: "load-error-with-snapshot", cursor: "invalid-cursor", cancelOnError: true},
		{name: "pre-cancel-basic-query", mode: "cancel-before"},
		{name: "pre-cancel-before-cursor", mode: "cancel-before", cursor: "invalid-cursor"},
		{name: "pre-expired", mode: "expired-before"},
		{name: "captured-then-cancelled", mode: "cancel-with-snapshot"},
		{name: "withdrawal-before-cursor", mode: "cancel-with-snapshot", cursor: "invalid-cursor"},
		{name: "real-operation-deadline", mode: "deadline-with-snapshot"},
		{name: "deadline-before-cursor", mode: "deadline-with-snapshot", cursor: "invalid-cursor"},
		{name: "earlier-caller-deadline", mode: "caller-deadline-with-snapshot"},
		{name: "normal-cursor-error", mode: "success", cursor: "invalid-cursor"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := &catalogControlBackend{data: jobListOperationSnapshot(), mode: tc.mode}
			backend := &jobListOperationBackend{catalogControlBackend: base, cancelOnError: tc.cancelOnError}
			svc := newServiceOn(t, store.NewWithBackendOptions(backend, store.Options{OperationTimeout: 200 * time.Millisecond}))
			t.Cleanup(func() { _ = svc.Store.Close() })
			objects := &checkpointArchive{Store: &recordingArchive{}}
			svc.Config.Archive = objects
			value := new(int)
			ctx, cancel := context.WithCancel(context.WithValue(testCtx, callerValueKey{}, value))
			defer cancel()
			base.cancel = cancel
			var callerDeadline time.Time
			if tc.mode == "caller-deadline-with-snapshot" || tc.mode == "expired-before" {
				duration := 80 * time.Millisecond
				if tc.mode == "expired-before" {
					duration = -time.Second
				}
				var stop context.CancelFunc
				ctx, stop = context.WithTimeout(ctx, duration)
				defer stop()
				callerDeadline, _ = ctx.Deadline()
			}
			if tc.mode == "cancel-before" {
				cancel()
			}
			query := domain.JobQuery{Cursor: tc.cursor}
			if tc.mode == "success" {
				query.PageSize = 1
			}
			started := time.Now()
			page, err := read(svc, ctx, "tenant-a", "alice", query)
			t.Logf("job_load_oracle case=%s err=%v items=%d count=%d nil=%t loads=%d deadlines=%d", tc.name, err, len(page.Items), page.Count, page.Items == nil, base.loads, svc.Store.OperationDeadlineExhaustions())
			if tc.mode == "success" && tc.cursor == "" {
				if err != nil || len(page.Items) != 1 || page.Count != 8 || page.NextCursor == "" {
					t.Error("normal work list lost full-match count or pagination")
				}
			} else if err == nil || !jobListOperationZero(page) {
				t.Error("failed/withdrawn work list returned success or a partial page")
			}
			if strings.HasPrefix(tc.mode, "load-error") && err != errCatalogControlLoad {
				t.Error("work list replaced the original Load error with cancellation/cursor handling")
			}
			deadline := tc.mode == "deadline-with-snapshot" || tc.mode == "caller-deadline-with-snapshot" || tc.mode == "expired-before"
			if deadline {
				if !errors.Is(err, store.ErrOperationDeadline) || !errors.Is(err, context.DeadlineExceeded) || svc.Store.OperationDeadlineExhaustions() != 1 {
					t.Error("real deadline was not classified and counted exactly once")
				}
			} else if svc.Store.OperationDeadlineExhaustions() != 0 || errors.Is(err, store.ErrOperationDeadline) {
				t.Error("work list invented a deadline classification")
			}
			if (tc.mode == "cancel-before" || tc.mode == "cancel-with-snapshot") && !errors.Is(err, context.Canceled) {
				t.Error("work list lost caller withdrawal")
			}
			if tc.mode == "success" && tc.cursor != "" && !errors.Is(err, domain.ErrInvalid) {
				t.Error("active request lost its normal cursor refusal")
			}
			wantLoads := 1
			if tc.mode == "cancel-before" || tc.mode == "expired-before" {
				wantLoads = 0
			}
			if base.loads != wantLoads {
				t.Errorf("Load calls=%d, want %d (no pre-withdrawal Load or retry)", base.loads, wantLoads)
			}
			if wantLoads == 1 {
				if backend.loadCtx == nil || backend.loadCtx.Value(callerValueKey{}) != value || base.deadline.IsZero() || base.deadline.After(base.loadedAt.Add(200*time.Millisecond)) {
					t.Error("Load lost caller values or the shared operation bound")
				}
				if !callerDeadline.IsZero() && !base.deadline.Equal(callerDeadline) {
					t.Error("Load replaced the earlier caller deadline")
				}
				if callerDeadline.IsZero() && base.deadline.Before(started.Add(200*time.Millisecond)) {
					t.Error("Load received a shortened/replaced operation budget")
				}
			}
			jobListOperationNoEffects(t, base, objects)
			if !reflect.DeepEqual(base.data, jobListOperationSnapshot()) {
				t.Error("work list mutated the backend snapshot")
			}
		})
	}
}

func TestJobListOperationLoadWithdrawalAndSingleBudget(t *testing.T) {
	t.Run("exports", func(t *testing.T) { jobListOperationLoadCases(t, (*Service).ListExports) })
	t.Run("restores", func(t *testing.T) { jobListOperationLoadCases(t, (*Service).ListRestores) })
}

func jobListOperationInheritedCases[T any](t *testing.T, read jobListOperationRead[T]) {
	t.Helper()
	type callerValueKey struct{}
	for _, mode := range []string{"success", "cancel-with-snapshot", "deadline-with-snapshot"} {
		t.Run(mode, func(t *testing.T) {
			base := &catalogControlBackend{data: jobListOperationSnapshot(), mode: mode}
			backend := &jobListOperationBackend{catalogControlBackend: base}
			svc := newServiceOn(t, store.NewWithBackendOptions(backend, store.Options{OperationTimeout: 200 * time.Millisecond}))
			t.Cleanup(func() { _ = svc.Store.Close() })
			objects := &checkpointArchive{Store: &recordingArchive{}}
			svc.Config.Archive = objects
			value := new(int)
			ctx, cancel := context.WithCancel(context.WithValue(testCtx, callerValueKey{}, value))
			defer cancel()
			base.cancel = cancel
			var page domain.JobPage[T]
			err := svc.Store.WithOperation(ctx, func(opCtx context.Context) error {
				originalDeadline, _ := opCtx.Deadline()
				timer := time.NewTimer(30 * time.Millisecond)
				defer timer.Stop()
				select {
				case <-timer.C:
				case <-opCtx.Done():
					return opCtx.Err()
				}
				var readErr error
				page, readErr = read(svc, opCtx, "tenant-a", "alice", domain.JobQuery{PageSize: 1})
				if backend.loadCtx != opCtx || backend.loadCtx.Value(callerValueKey{}) != value || !base.deadline.Equal(originalDeadline) {
					t.Error("nested work list replaced the original context, value or deadline")
				}
				if errors.Is(readErr, store.ErrOperationDeadline) || svc.Store.OperationDeadlineExhaustions() != 0 {
					t.Error("nested work list classified before the outer operation ended")
				}
				return readErr
			})
			if mode == "success" {
				if err != nil || len(page.Items) != 1 || page.Count != 8 || page.NextCursor == "" || svc.Store.OperationDeadlineExhaustions() != 0 {
					t.Error("work list failed inside an active outer operation")
				}
			} else if mode == "deadline-with-snapshot" {
				if !errors.Is(err, store.ErrOperationDeadline) || !errors.Is(err, context.DeadlineExceeded) || !jobListOperationZero(page) || svc.Store.OperationDeadlineExhaustions() != 1 {
					t.Error("outer deadline must discard the page and classify exactly once")
				}
			} else if !errors.Is(err, context.Canceled) || !jobListOperationZero(page) || svc.Store.OperationDeadlineExhaustions() != 0 {
				t.Error("nested cancellation must discard the entire page without a timeout count")
			}
			if base.loads != 1 {
				t.Errorf("nested Load calls=%d, want one", base.loads)
			}
			jobListOperationNoEffects(t, base, objects)
		})
	}
}

func TestJobListOperationInheritsExistingOperation(t *testing.T) {
	t.Run("exports", func(t *testing.T) { jobListOperationInheritedCases(t, (*Service).ListExports) })
	t.Run("restores", func(t *testing.T) { jobListOperationInheritedCases(t, (*Service).ListRestores) })
}

// Cancel through a real CancelFunc on the final Err poll of an inherited
// context: entry and post-capture polls are active; the page has then been
// sorted/paginated before the third poll withdraws its items/count/cursor.
type jobListOperationFinalWithdrawalContext struct {
	context.Context
	cancel context.CancelFunc
	polls  int
}

func (c *jobListOperationFinalWithdrawalContext) Err() error {
	c.polls++
	if c.polls == 3 {
		c.cancel()
	}
	return c.Context.Err()
}

func jobListOperationFinalWithdrawal[T any](t *testing.T, read jobListOperationRead[T]) {
	t.Helper()
	base := &catalogControlBackend{data: jobListOperationSnapshot()}
	backend := &jobListOperationBackend{catalogControlBackend: base}
	svc := newServiceOn(t, store.NewWithBackend(backend))
	t.Cleanup(func() { _ = svc.Store.Close() })
	objects := &checkpointArchive{Store: &recordingArchive{}}
	svc.Config.Archive = objects
	ctx, cancel := context.WithCancel(testCtx)
	defer cancel()
	var page domain.JobPage[T]
	err := svc.Store.WithOperation(ctx, func(opCtx context.Context) error {
		withdraw := &jobListOperationFinalWithdrawalContext{Context: opCtx, cancel: cancel}
		var readErr error
		page, readErr = read(svc, withdraw, "tenant-a", "alice", domain.JobQuery{PageSize: 1})
		if withdraw.polls != 3 || backend.loadCtx != withdraw {
			t.Error("work list did not retain one context through its final cancellation check")
		}
		return readErr
	})
	if !errors.Is(err, context.Canceled) || !jobListOperationZero(page) || base.loads != 1 || svc.Store.OperationDeadlineExhaustions() != 0 {
		t.Error("final withdrawal leaked a populated page or changed classification/Load count")
	}
	jobListOperationNoEffects(t, base, objects)
}

func TestJobListOperationFinalWithdrawalDiscardsPage(t *testing.T) {
	t.Run("exports", func(t *testing.T) { jobListOperationFinalWithdrawal(t, (*Service).ListExports) })
	t.Run("restores", func(t *testing.T) { jobListOperationFinalWithdrawal(t, (*Service).ListRestores) })
}

func jobListOperationValidationCases[T any](t *testing.T, kind string, read jobListOperationRead[T]) {
	t.Helper()
	type invalidCase struct {
		tenant, actor string
		query         domain.JobQuery
	}
	cases := []invalidCase{
		{"tenant-a", "", domain.JobQuery{}},
		{"tenant-a", "alice", domain.JobQuery{PageSize: -1}},
		{"tenant-a", "alice", domain.JobQuery{PageSize: domain.MaxPageSize + 1}},
		{"tenant-a", "alice", domain.JobQuery{View: "unknown"}},
		{"tenant-a", "alice", domain.JobQuery{Status: "pending|running"}},
		{"tenant-a", "alice", domain.JobQuery{From: pinnedNow, To: pinnedNow}},
		{"tenant-a", "alice", domain.JobQuery{From: pinnedNow.Add(time.Second), To: pinnedNow}},
	}
	for _, tenant := range []string{"", "tenant/a", "tenant\\a", "tenant a", "tenant:a", "tenant" + store.KeySeparator + "a", "tenant\x00a", "tenant\x7fa", "tenant\na"} {
		cases = append(cases, invalidCase{tenant, "alice", domain.JobQuery{Cursor: "invalid-cursor"}})
	}
	if kind == "exports" {
		cases = append(cases, invalidCase{"tenant-a", "alice", domain.JobQuery{View: "actionable", Status: "approved"}})
	} else {
		cases = append(cases, invalidCase{"tenant-a", "alice", domain.JobQuery{Status: "completed"}})
	}
	for _, signal := range []string{"active", "cancelled", "expired"} {
		t.Run(signal, func(t *testing.T) {
			base := &catalogControlBackend{data: jobListOperationSnapshot(), mode: "load-error-with-snapshot"}
			svc := newServiceOn(t, store.NewWithBackend(base))
			t.Cleanup(func() { _ = svc.Store.Close() })
			objects := &checkpointArchive{Store: &recordingArchive{}}
			svc.Config.Archive = objects
			ctx, cancel := context.WithCancel(testCtx)
			defer cancel()
			if signal == "cancelled" {
				cancel()
			} else if signal == "expired" {
				var stop context.CancelFunc
				ctx, stop = context.WithDeadline(ctx, time.Now().Add(-time.Second))
				defer stop()
			}
			for _, tc := range cases {
				_, wantErr := normalizeJobQuery(tc.tenant, tc.actor, kind, tc.query)
				page, err := read(svc, ctx, tc.tenant, tc.actor, tc.query)
				if wantErr == nil || !errors.Is(err, domain.ErrInvalid) || err.Error() != wantErr.Error() || !jobListOperationZero(page) {
					t.Errorf("original normalization priority changed for tenant=%q actor=%q query=%+v: err=%v", tc.tenant, tc.actor, tc.query, err)
				}
			}
			if base.loads != 0 || svc.Store.OperationDeadlineExhaustions() != 0 {
				t.Error("invalid query entered Load or a deadline operation before normalization")
			}
			jobListOperationNoEffects(t, base, objects)
		})
	}
}

func TestJobListOperationNormalizationStillFirst(t *testing.T) {
	t.Run("exports", func(t *testing.T) { jobListOperationValidationCases(t, "exports", (*Service).ListExports) })
	t.Run("restores", func(t *testing.T) { jobListOperationValidationCases(t, "restores", (*Service).ListRestores) })
}

func jobListOperationCatalog(t *testing.T, layout string) (*Service, *catalogControlBackend, func(func(*store.Snapshot))) {
	t.Helper()
	base := &catalogControlBackend{data: jobListOperationSnapshot()}
	st := store.NewWithBackend(base)
	change := func(fn func(*store.Snapshot)) { fn(base.data) }
	if layout == "v2-control" {
		var err error
		st, err = store.Open("")
		if err != nil {
			t.Fatal(err)
		}
		change = func(fn func(*store.Snapshot)) {
			if err := st.UpdateControl(testCtx, func(data *store.Snapshot) error { fn(data); return nil }); err != nil {
				t.Fatal(err)
			}
		}
		change(func(data *store.Snapshot) {
			data.Tenants, data.Exports, data.RestoreRuns = base.data.Tenants, base.data.Exports, base.data.RestoreRuns
		})
	}
	t.Cleanup(func() { _ = st.Close() })
	return newServiceOn(t, st), base, change
}

func jobListOperationWantExports(data *store.Snapshot) map[string]domain.ExportSummary {
	want := map[string]domain.ExportSummary{}
	for _, job := range data.Exports {
		code := job.FailureCode
		if code == "private-unrecognized-diagnostic" {
			code = "unknown"
		}
		want[strings.TrimPrefix(job.ID, "e-")] = domain.ExportSummary{ID: job.ID, TenantID: job.TenantID, RequestedBy: job.RequestedBy, Status: job.Status, RetryOf: job.RetryOf, FailureCode: code, CreatedAt: job.CreatedAt, StartedAt: job.StartedAt, FinishedAt: job.FinishedAt}
	}
	return want
}

func jobListOperationWantRestores(data *store.Snapshot) map[string]domain.RestoreRun {
	want := map[string]domain.RestoreRun{}
	for _, run := range data.RestoreRuns {
		want[strings.TrimPrefix(run.ID, "r-")] = run
	}
	return want
}

func jobListOperationFilterCases[T any](t *testing.T, kind string, read jobListOperationRead[T], want map[string]T) {
	t.Helper()
	all := []string{"g", "f", "e", "d", "c", "b", "a", "field"}
	type filterCase struct {
		name, tenant, actor string
		query               domain.JobQuery
		ids                 []string
	}
	cases := []filterCase{
		{name: "default-all", ids: all},
		{name: "explicit-all", query: domain.JobQuery{View: "all"}, ids: all},
		{name: "mine-exact", query: domain.JobQuery{View: "mine"}, ids: []string{"d", "b", "a", "field"}},
		{name: "actor-case-sensitive", actor: "Alice", query: domain.JobQuery{View: "mine"}, ids: []string{"e"}},
		{name: "requester-exact", query: domain.JobQuery{RequestedBy: "bob"}, ids: []string{"g", "c"}},
		{name: "mine-and-requester", query: domain.JobQuery{View: "mine", RequestedBy: "bob"}},
		{name: "operation", query: domain.JobQuery{OperationID: "op-a"}, ids: []string{"g", "d", "c", "a", "field"}},
		{name: "operation-exact-empty", query: domain.JobQuery{OperationID: "op"}},
		{name: "half-open", query: domain.JobQuery{From: pinnedNow, To: pinnedNow.Add(time.Minute)}, ids: []string{"e", "d", "c"}},
		{name: "half-open-from-inclusive", query: domain.JobQuery{From: pinnedNow.Add(-time.Minute), To: pinnedNow}, ids: []string{"b"}},
		{name: "from-only", query: domain.JobQuery{From: pinnedNow.Add(time.Minute)}, ids: []string{"g", "f"}},
		{name: "to-only", query: domain.JobQuery{To: pinnedNow}, ids: []string{"b", "a", "field"}},
		{name: "timezone-normalized", query: domain.JobQuery{From: pinnedNow.In(time.FixedZone("query", 3600)), To: pinnedNow.Add(time.Minute).In(time.FixedZone("query", 3600))}, ids: []string{"e", "d", "c"}},
		{name: "neighbor", tenant: "tenant-b", ids: []string{"tenant-b"}},
		{name: "prefix-neighbor", tenant: "tenant-ab", ids: []string{"tenant-ab", "miskeyed"}},
		{name: "no-tenant-registration", tenant: "unregistered", ids: []string{"unregistered"}},
		{name: "unicode-tenant", tenant: "组织.1-_", ids: []string{"组织.1-_"}},
		{name: "empty-success", tenant: "absent"},
		{name: "unknown-requester-empty", query: domain.JobQuery{RequestedBy: "nobody"}},
	}
	statuses := map[string][]string{"pending": {"b"}, "running": {"c"}, "completed": {"d", "a", "field"}, "failed": {"e"}, "cancelled": {"f"}}
	if kind == "restores" {
		statuses = map[string][]string{"pending_approval": {"f", "c", "b"}, "approved": {"d", "field"}, "rejected": {"e", "a"}}
		cases = append(cases,
			filterCase{name: "actionable-excludes-applicant-and-empty", query: domain.JobQuery{View: "actionable"}, ids: []string{"c"}},
			filterCase{name: "actionable-other-actor", actor: "bob", query: domain.JobQuery{View: "actionable"}, ids: []string{"b"}},
			filterCase{name: "actionable-cannot-select-self", query: domain.JobQuery{View: "actionable", RequestedBy: "alice"}},
			filterCase{name: "combined", query: domain.JobQuery{Status: "rejected", RequestedBy: "alice", OperationID: "op-a", From: pinnedNow.Add(-2 * time.Minute), To: pinnedNow}, ids: []string{"a"}})
	} else {
		cases = append(cases, filterCase{name: "combined", query: domain.JobQuery{View: "mine", Status: "completed", RequestedBy: "alice", OperationID: "op-a", From: pinnedNow.Add(-2 * time.Minute), To: pinnedNow.Add(time.Minute)}, ids: []string{"d", "a"}})
	}
	for status, ids := range statuses {
		cases = append(cases, filterCase{name: "status-" + status, query: domain.JobQuery{Status: status}, ids: ids})
	}
	for _, layout := range []string{"v1-load", "v2-control"} {
		t.Run(layout, func(t *testing.T) {
			svc, backend, _ := jobListOperationCatalog(t, layout)
			objects := &checkpointArchive{Store: &recordingArchive{}}
			svc.Config.Archive = objects
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					tenant, actor := tc.tenant, tc.actor
					if tenant == "" {
						tenant = "tenant-a"
					}
					if actor == "" {
						actor = "alice"
					}
					items := make([]T, 0, len(tc.ids))
					for _, id := range tc.ids {
						items = append(items, want[id])
					}
					page, err := read(svc, testCtx, tenant, actor, tc.query)
					if err != nil || page.Items == nil || !reflect.DeepEqual(page.Items, items) || page.Count != len(items) || page.NextCursor != "" {
						t.Errorf("work list fields/filter/order changed: err=%v page=%+v want=%+v", err, page, items)
					}
					if kind == "exports" {
						raw, err := json.Marshal(page)
						if err != nil || strings.Contains(string(raw), "private-") {
							t.Error("operational summary leaked evidence/filter/diagnostic fields")
						}
					}
				})
			}
			jobListOperationNoEffects(t, backend, objects)
			if !reflect.DeepEqual(backend.data, jobListOperationSnapshot()) {
				t.Error("filtering changed persisted metadata")
			}
		})
	}
}

func TestJobListOperationFieldsFiltersAndOrdering(t *testing.T) {
	data := jobListOperationSnapshot()
	t.Run("exports", func(t *testing.T) {
		jobListOperationFilterCases(t, "exports", (*Service).ListExports, jobListOperationWantExports(data))
	})
	t.Run("restores", func(t *testing.T) {
		jobListOperationFilterCases(t, "restores", (*Service).ListRestores, jobListOperationWantRestores(data))
	})
}

func jobListOperationCursorCases[T any](t *testing.T, kind string, read jobListOperationRead[T], want map[string]T) {
	t.Helper()
	for _, layout := range []string{"v1-load", "v2-control"} {
		t.Run(layout, func(t *testing.T) {
			svc, backend, _ := jobListOperationCatalog(t, layout)
			objects := &checkpointArchive{Store: &recordingArchive{}}
			svc.Config.Archive = objects
			first, err := read(svc, testCtx, "tenant-a", "alice", domain.JobQuery{PageSize: 1})
			if err != nil || first.Count != 8 || !reflect.DeepEqual(first.Items, []T{want["g"]}) || first.NextCursor == "" {
				t.Fatal("first page lost CreatedAt/ID descending order or full-match count")
			}
			second, err := read(svc, testCtx, "tenant-a", "alice", domain.JobQuery{View: "all", PageSize: 2, Cursor: first.NextCursor})
			if err != nil || second.Count != 8 || !reflect.DeepEqual(second.Items, []T{want["f"], want["e"]}) || second.NextCursor == "" {
				t.Fatal("PageSize became cursor-bound, default/all binding changed, or count became remaining rows")
			}
			last, err := read(svc, testCtx, "tenant-a", "alice", domain.JobQuery{PageSize: 100, Cursor: second.NextCursor})
			if err != nil || last.Count != 8 || !reflect.DeepEqual(last.Items, []T{want["d"], want["c"], want["b"], want["a"], want["field"]}) || last.NextCursor != "" {
				t.Fatal("continuation lost tie-ID ordering, original full count or final cursor semantics")
			}
			status := "completed"
			if kind == "restores" {
				status = "approved"
			}
			for _, tc := range []struct {
				tenant, actor string
				query         domain.JobQuery
			}{
				{"tenant-b", "alice", domain.JobQuery{Cursor: first.NextCursor}},
				{"tenant-a", "Alice", domain.JobQuery{Cursor: first.NextCursor}},
				{"tenant-a", "bob", domain.JobQuery{Cursor: first.NextCursor}},
				{"tenant-a", "alice", domain.JobQuery{Cursor: first.NextCursor, View: "mine"}},
				{"tenant-a", "alice", domain.JobQuery{Cursor: first.NextCursor, RequestedBy: "bob"}},
				{"tenant-a", "alice", domain.JobQuery{Cursor: first.NextCursor, Status: status}},
				{"tenant-a", "alice", domain.JobQuery{Cursor: first.NextCursor, OperationID: "op-a"}},
				{"tenant-a", "alice", domain.JobQuery{Cursor: first.NextCursor, From: pinnedNow}},
				{"tenant-a", "alice", domain.JobQuery{Cursor: first.NextCursor, To: pinnedNow}},
				{"tenant-a", "alice", domain.JobQuery{Cursor: first.NextCursor + "tampered"}},
				{"tenant-a", "alice", domain.JobQuery{Cursor: strings.Repeat("x", 4097)}},
			} {
				page, err := read(svc, testCtx, tc.tenant, tc.actor, tc.query)
				if !errors.Is(err, domain.ErrInvalid) || !jobListOperationZero(page) {
					t.Error("HMAC cursor scope/filter/tamper rejection returned success or a partial page")
				}
			}
			svc.Config.SigningSecret = "different-test-secret"
			if page, err := read(svc, testCtx, "tenant-a", "alice", domain.JobQuery{Cursor: first.NextCursor}); !errors.Is(err, domain.ErrInvalid) || !jobListOperationZero(page) {
				t.Error("job cursor accepted a different signing key")
			}
			jobListOperationNoEffects(t, backend, objects)
		})
	}
}

func TestJobListOperationCursorBindingAndPageSizeCompatibility(t *testing.T) {
	data := jobListOperationSnapshot()
	t.Run("exports", func(t *testing.T) {
		jobListOperationCursorCases(t, "exports", (*Service).ListExports, jobListOperationWantExports(data))
	})
	t.Run("restores", func(t *testing.T) {
		jobListOperationCursorCases(t, "restores", (*Service).ListRestores, jobListOperationWantRestores(data))
	})
	svc, backend, _ := jobListOperationCatalog(t, "v2-control")
	objects := &checkpointArchive{Store: &recordingArchive{}}
	svc.Config.Archive = objects
	exports, exportErr := svc.ListExports(testCtx, "tenant-a", "alice", domain.JobQuery{PageSize: 1})
	restores, restoreErr := svc.ListRestores(testCtx, "tenant-a", "alice", domain.JobQuery{PageSize: 1})
	if exportErr != nil || restoreErr != nil || exports.NextCursor == "" || restores.NextCursor == "" {
		t.Fatal("could not capture both list-kind cursors")
	}
	if page, err := svc.ListExports(testCtx, "tenant-a", "alice", domain.JobQuery{Cursor: restores.NextCursor}); !errors.Is(err, domain.ErrInvalid) || !jobListOperationZero(page) {
		t.Error("restore cursor crossed into export work list")
	}
	if page, err := svc.ListRestores(testCtx, "tenant-a", "alice", domain.JobQuery{Cursor: exports.NextCursor}); !errors.Is(err, domain.ErrInvalid) || !jobListOperationZero(page) {
		t.Error("export cursor crossed into restore work list")
	}
	jobListOperationNoEffects(t, backend, objects)
}

func TestJobListOperationEmptyCatalogStillReturnsNonNilItems(t *testing.T) {
	for _, layout := range []string{"v1-load", "v2-control"} {
		t.Run(layout, func(t *testing.T) {
			svc, backend, change := jobListOperationCatalog(t, layout)
			change(func(data *store.Snapshot) { data.Tenants, data.Exports, data.RestoreRuns = nil, nil, nil })
			objects := &checkpointArchive{Store: &recordingArchive{}}
			svc.Config.Archive = objects
			exports, exportErr := svc.ListExports(testCtx, "absent", "alice", domain.JobQuery{})
			restores, restoreErr := svc.ListRestores(testCtx, "absent", "alice", domain.JobQuery{View: "actionable"})
			if exportErr != nil || restoreErr != nil || exports.Items == nil || restores.Items == nil || len(exports.Items) != 0 || len(restores.Items) != 0 || exports.Count != 0 || restores.Count != 0 || exports.NextCursor != "" || restores.NextCursor != "" {
				t.Error("empty catalog introduced tenant existence checks, nil success items or nonzero pagination")
			}
			jobListOperationNoEffects(t, backend, objects)
		})
	}
}

func TestJobListOperationOwnedSlicesTimesAndFreshReads(t *testing.T) {
	for _, layout := range []string{"v1-load", "v2-control"} {
		t.Run(layout, func(t *testing.T) {
			svc, backend, change := jobListOperationCatalog(t, layout)
			objects := &checkpointArchive{Store: &recordingArchive{}}
			svc.Config.Archive = objects
			firstExports, err := svc.ListExports(testCtx, "tenant-a", "alice", domain.JobQuery{})
			if err != nil {
				t.Fatal(err)
			}
			secondExports, err := svc.ListExports(testCtx, "tenant-a", "alice", domain.JobQuery{})
			if err != nil || !reflect.DeepEqual(firstExports, secondExports) {
				t.Fatal("independent export read changed metadata")
			}
			firstRestores, err := svc.ListRestores(testCtx, "tenant-a", "alice", domain.JobQuery{})
			if err != nil {
				t.Fatal(err)
			}
			secondRestores, err := svc.ListRestores(testCtx, "tenant-a", "alice", domain.JobQuery{})
			if err != nil || !reflect.DeepEqual(firstRestores, secondRestores) {
				t.Fatal("independent restore read changed metadata")
			}
			original, err := cloneTestSnapshot(jobListOperationSnapshot())
			if err != nil {
				t.Fatal(err)
			}
			for i := range firstExports.Items {
				left, right := &firstExports.Items[i], &secondExports.Items[i]
				if left.StartedAt == right.StartedAt || left.FinishedAt == right.FinishedAt {
					t.Error("repeated export pages share timestamp pointers")
				}
				*left.StartedAt, *left.FinishedAt = pinnedNow.Add(-time.Hour), pinnedNow.Add(-time.Hour)
				left.RequestedBy = "caller"
			}
			for i := range firstRestores.Items {
				left, right := &firstRestores.Items[i], &secondRestores.Items[i]
				if left.ApprovedAt == right.ApprovedAt || left.RejectedAt == right.RejectedAt {
					t.Error("repeated restore pages share decision timestamp pointers")
				}
				*left.ApprovedAt, *left.RejectedAt = pinnedNow.Add(-time.Hour), pinnedNow.Add(-time.Hour)
				left.Reason = "caller"
			}
			firstExports.Items[0], firstRestores.Items[0] = domain.ExportSummary{}, domain.RestoreRun{}
			thirdExports, err := svc.ListExports(testCtx, "tenant-a", "alice", domain.JobQuery{})
			if err != nil || !reflect.DeepEqual(thirdExports, secondExports) {
				t.Error("caller mutation escaped export slice/time ownership")
			}
			thirdRestores, err := svc.ListRestores(testCtx, "tenant-a", "alice", domain.JobQuery{})
			if err != nil || !reflect.DeepEqual(thirdRestores, secondRestores) || !reflect.DeepEqual(backend.data, original) {
				t.Error("caller mutation escaped restore slice/time ownership or changed backend metadata")
			}
			change(func(data *store.Snapshot) {
				job := data.Exports["g"]
				job.RequestedBy = "new-owner"
				*job.StartedAt, *job.FinishedAt = pinnedNow.Add(time.Hour), pinnedNow.Add(2*time.Hour)
				data.Exports["g"] = job
				run := data.RestoreRuns["g"]
				run.Reason = "new-control"
				*run.ApprovedAt, *run.RejectedAt = pinnedNow.Add(time.Hour), pinnedNow.Add(2*time.Hour)
				data.RestoreRuns["g"] = run
			})
			if secondExports.Items[0].RequestedBy != "bob" || !secondExports.Items[0].StartedAt.Equal(original.Exports["g"].StartedAt.UTC()) || !secondExports.Items[0].FinishedAt.Equal(original.Exports["g"].FinishedAt.UTC()) || secondRestores.Items[0].Reason != "review-g" || !secondRestores.Items[0].ApprovedAt.Equal(original.RestoreRuns["g"].ApprovedAt.UTC()) || !secondRestores.Items[0].RejectedAt.Equal(original.RestoreRuns["g"].RejectedAt.UTC()) {
				t.Error("new stored metadata mutated already returned pages")
			}
			freshExports, err := svc.ListExports(testCtx, "tenant-a", "alice", domain.JobQuery{})
			if err != nil || freshExports.Items[0].RequestedBy != "new-owner" || !freshExports.Items[0].StartedAt.Equal(pinnedNow.Add(time.Hour)) || !freshExports.Items[0].FinishedAt.Equal(pinnedNow.Add(2*time.Hour)) {
				t.Error("new export call reused stale captured metadata")
			}
			freshRestores, err := svc.ListRestores(testCtx, "tenant-a", "alice", domain.JobQuery{})
			if err != nil || freshRestores.Items[0].Reason != "new-control" || !freshRestores.Items[0].ApprovedAt.Equal(pinnedNow.Add(time.Hour)) || !freshRestores.Items[0].RejectedAt.Equal(pinnedNow.Add(2*time.Hour)) {
				t.Error("new restore call reused stale captured metadata")
			}
			jobListOperationNoEffects(t, backend, objects)
		})
	}
}
