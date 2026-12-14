package httpapi

// Finite HTTP journeys, not another exhaustive scope matrix. All credentials
// are locally signed, explicitly scoped JWTs; no dev authentication is enabled.
// The file ledger, archive, read trail and their durability boundaries are real.
import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/snaplink/audit-governance/internal/archive"
	"github.com/snaplink/audit-governance/internal/auth"
	"github.com/snaplink/audit-governance/internal/domain"
	"github.com/snaplink/audit-governance/internal/service"
	"github.com/snaplink/audit-governance/internal/store"
)

var coreAcceptanceNow = time.Unix(1_700_000_000, 0).UTC()

type coreAcceptanceFixture struct {
	store      *store.Store
	svc        *service.Service
	server     *httptest.Server
	stateDir   string
	archiveDir string
}

type coreAcceptanceResponse struct {
	status int
	header http.Header
	body   []byte
}

type coreAcceptanceState struct {
	snapshot []byte
	trail    []byte
	files    map[string][]byte
	objects  map[string][]byte
}

func newCoreAcceptanceFixture(t *testing.T) *coreAcceptanceFixture {
	t.Helper()
	root := t.TempDir()
	f := &coreAcceptanceFixture{stateDir: filepath.Join(root, "state"), archiveDir: filepath.Join(root, "archive")}
	st, err := store.Open(filepath.Join(f.stateDir, "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	f.store = st
	// Registered before any server/IO cleanup: listeners and owned requests
	// must stop and join before the real trail/flock descriptors are closed.
	t.Cleanup(func() {
		if err := st.Close(); err != nil {
			t.Errorf("close core acceptance store: %v", err)
		}
	})
	f.svc, err = service.New(st, service.Config{
		ArchiveDir:    f.archiveDir,
		SigningSecret: "core-acceptance-signing-0123456789abcdef",
		EncryptionKey: "core-acceptance-encryption-0123456789ab",
		Now:           func() time.Time { return coreAcceptanceNow },
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, tenant := range []string{"tenant-a", "tenant-b"} {
		if err := f.svc.CreateTenant(testCtx, "fixture", domain.Tenant{ID: tenant, Name: tenant, Active: true}); err != nil {
			t.Fatal(err)
		}
		if err := f.svc.AddSource(testCtx, "fixture", domain.SourceSystem{TenantID: tenant, ID: "crm", Name: "CRM", Active: true}); err != nil {
			t.Fatal(err)
		}
		if err := f.svc.RegisterSchema(testCtx, "fixture", domain.EventSchema{TenantID: tenant, SchemaID: "audit.event", Version: 1, EventType: "audit.event", Active: true}); err != nil {
			t.Fatal(err)
		}
	}
	f.server = coreAcceptanceServe(t, f.svc, nil)
	return f
}

func coreAcceptanceHandler(svc *service.Service) http.Handler {
	return NewServer(svc, auth.Authenticator{
		JWTSecret: testJWTSecret, AllowLocalHS256: true,
		Issuer: "https://core-acceptance.invalid", Audience: "audit-core-acceptance",
		Now: func() time.Time { return coreAcceptanceNow },
	}, log.New(io.Discard, "", 0)).Handler()
}

func coreAcceptanceServe(t *testing.T, svc *service.Service, wrap func(http.Handler) http.Handler) *httptest.Server {
	t.Helper()
	handler := coreAcceptanceHandler(svc)
	if wrap != nil {
		handler = wrap(handler)
	}
	server := httptest.NewServer(handler)
	t.Cleanup(func() {
		server.Client().CloseIdleConnections()
		server.Close()
	})
	return server
}

func coreAcceptanceJWT(t *testing.T, subject, tenant, client string, scopes ...string) string {
	t.Helper()
	payload := map[string]any{
		"sub": subject, "tenant_id": tenant, "client_id": client, "scope": strings.Join(scopes, " "),
		"iss": "https://core-acceptance.invalid", "aud": "audit-core-acceptance",
		"iat": coreAcceptanceNow.Unix(), "exp": coreAcceptanceNow.Add(time.Hour).Unix(),
	}
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	unsigned := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"HS256","typ":"at+jwt"}`)) + "." + base64.RawURLEncoding.EncodeToString(body)
	mac := hmac.New(sha256.New, []byte(testJWTSecret))
	_, _ = mac.Write([]byte(unsigned))
	return unsigned + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func coreAcceptanceDo(t *testing.T, server *httptest.Server, method, path, token string, value any) coreAcceptanceResponse {
	t.Helper()
	var body io.Reader
	if value != nil {
		encoded, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		body = bytes.NewReader(encoded)
	}
	request, err := http.NewRequest(method, server.URL+path, body)
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := server.Client().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	return coreAcceptanceResponse{response.StatusCode, response.Header.Clone(), raw}
}

func coreAcceptanceDecode[T any](t *testing.T, response coreAcceptanceResponse, status int) T {
	t.Helper()
	var value T
	if response.status != status {
		t.Fatalf("HTTP status=%d want=%d body=%s", response.status, status, response.body)
	}
	if err := json.Unmarshal(response.body, &value); err != nil {
		t.Fatal(err)
	}
	return value
}

func coreAcceptanceError(t *testing.T, response coreAcceptanceResponse, status int, code string, noStore bool) {
	t.Helper()
	denied := coreAcceptanceDecode[errorEnvelope](t, response, status)
	if denied.Error.Code != code {
		t.Fatalf("error.code=%q want=%q", denied.Error.Code, code)
	}
	if noStore && response.header.Get("Cache-Control") != "no-store" {
		t.Fatal("denial is cacheable")
	}
	for _, field := range []string{`"receipt"`, `"event_id"`, `"stream_id"`, `"sequence"`, `"hash"`, `"items"`, `"status"`, `"proposed_state"`, `"approved_by"`, `"external_calls"`} {
		if bytes.Contains(response.body, []byte(field)) {
			t.Fatalf("denial exposed success field %s", field)
		}
	}
	if status == statusClientClosedRequest && denied.Error.Message != "client cancelled the request" {
		t.Fatal("withdrawal did not retain its fixed safe message")
	}
	if status == http.StatusInternalServerError && denied.Error.Message != "internal server error" {
		t.Fatal("self-audit failure did not retain its fixed safe message")
	}
}

func coreAcceptanceEvent(id, operation string) domain.Event {
	event := httpReadSeedEvent()
	event.EventID, event.IdempotencyKey, event.OperationID = id, id+"-idem", operation
	event.TenantID = "tenant-a"
	event.OccurredAt = coreAcceptanceNow.Add(-72 * time.Hour)
	event.ChangedFields = map[string]domain.FieldChange{"status": {Before: "draft", After: "recorded"}}
	return event
}

func (f *coreAcceptanceFixture) ingest(t *testing.T, event domain.Event, wait string) domain.EventReceipt {
	t.Helper()
	token := coreAcceptanceJWT(t, "writer", "tenant-a", "crm", "audit:event:write")
	response := coreAcceptanceDo(t, f.server, http.MethodPost, "/api/v1/events?wait_for="+wait, token, event)
	accepted := coreAcceptanceDecode[struct {
		Receipt domain.EventReceipt `json:"receipt"`
		URL     string              `json:"receipt_url"`
	}](t, response, http.StatusAccepted)
	if accepted.Receipt.Status != wait || accepted.URL != "/api/v1/events/"+event.EventID+"/receipt" {
		t.Fatalf("wrong acceptance receipt: %+v", accepted)
	}
	return accepted.Receipt
}

func coreAcceptanceFiles(t *testing.T, root string) map[string][]byte {
	t.Helper()
	files := map[string][]byte{}
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if errors.Is(err, os.ErrNotExist) && path == root {
			return nil
		}
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		if !entry.Type().IsRegular() {
			return errors.New("unexpected non-regular owned evidence file")
		}
		key, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		files[key], err = os.ReadFile(path)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func (f *coreAcceptanceFixture) capture(t *testing.T, st *store.Store) coreAcceptanceState {
	t.Helper()
	return coreAcceptanceState{snapshotBytes(t, st), trailBytes(t, st), coreAcceptanceFiles(t, f.stateDir), coreAcceptanceFiles(t, f.archiveDir)}
}

func coreAcceptanceSame(t *testing.T, before, after coreAcceptanceState) {
	t.Helper()
	if !reflect.DeepEqual(before, after) {
		t.Fatal("refusal/silent observation changed snapshot, facts, receipts, ledger or archive bytes")
	}
}

func coreAcceptanceWithout(files map[string][]byte, excluded string) map[string][]byte {
	result := map[string][]byte{}
	for name, data := range files {
		if name != excluded {
			result[name] = data
		}
	}
	return result
}

func coreAcceptanceReadDelta(t *testing.T, before, after coreAcceptanceState, actor, action, targetType, targetID, detail string) {
	t.Helper()
	if !bytes.Equal(before.snapshot, after.snapshot) || !reflect.DeepEqual(before.objects, after.objects) ||
		!reflect.DeepEqual(coreAcceptanceWithout(before.files, "state.json.admin-trail.jsonl"), coreAcceptanceWithout(after.files, "state.json.admin-trail.jsonl")) {
		t.Fatal("read changed control, ledger, receipts or source archive")
	}
	var oldFacts, facts []domain.AdminAction
	if json.Unmarshal(before.trail, &oldFacts) != nil || json.Unmarshal(after.trail, &facts) != nil || len(facts) != len(oldFacts)+1 {
		t.Fatal("read did not append exactly one fact")
	}
	fact := facts[0]
	if fact.ID == "" || fact.TenantID != "tenant-a" || fact.Actor != actor || fact.Action != action || fact.TargetType != targetType || fact.TargetID != targetID || fact.Detail != detail || !fact.CreatedAt.Equal(coreAcceptanceNow) {
		t.Fatalf("incorrect read/attempt fact: %+v", fact)
	}
	for i := range oldFacts {
		if !reflect.DeepEqual(oldFacts[i], facts[i+1]) {
			t.Fatal("read rewrote an earlier fact")
		}
	}
	line, err := json.Marshal(fact)
	if err != nil {
		t.Fatal(err)
	}
	want := append(append([]byte(nil), before.files["state.json.admin-trail.jsonl"]...), append(line, '\n')...)
	if !bytes.Equal(want, after.files["state.json.admin-trail.jsonl"]) {
		t.Fatal("real trail bytes are not exactly the one appended fact")
	}
}

func coreAcceptanceControlDelta(t *testing.T, before, after coreAcceptanceState, actor, action, targetType, targetID, detail string, change func(*store.Snapshot)) {
	t.Helper()
	var expected, actual store.Snapshot
	if json.Unmarshal(before.snapshot, &expected) != nil || json.Unmarshal(after.snapshot, &actual) != nil || len(actual.AdminActions) != len(expected.AdminActions)+1 {
		t.Fatal("control write lost or duplicated facts")
	}
	fact := actual.AdminActions[len(actual.AdminActions)-1]
	if fact.ID == "" || fact.TenantID != "tenant-a" || fact.Actor != actor || fact.Action != action || fact.TargetType != targetType || fact.TargetID != targetID || fact.Detail != detail || !fact.CreatedAt.Equal(coreAcceptanceNow) {
		t.Fatalf("incorrect control fact: %+v", fact)
	}
	change(&expected)
	expected.AdminActions = append(expected.AdminActions, fact)
	if !reflect.DeepEqual(expected, actual) || !bytes.Equal(before.trail, after.trail) || !reflect.DeepEqual(before.objects, after.objects) ||
		!reflect.DeepEqual(coreAcceptanceWithout(before.files, "state.json"), coreAcceptanceWithout(after.files, "state.json")) {
		t.Fatal("control command changed more than its exact decision/configuration and one fact")
	}
}

func TestHTTPCoreAcceptanceAuthorizationAndReceipt(t *testing.T) {
	f := newCoreAcceptanceFixture(t)
	event := coreAcceptanceEvent("core-receipt", "core-receipt-op")
	accepted := f.ingest(t, event, domain.StatusArchived)
	baseline := f.capture(t, f.store)
	if len(baseline.objects) == 0 {
		t.Fatal("fixture did not create a real archived source")
	}
	reader := coreAcceptanceJWT(t, "reader", "tenant-a", "reader-client", "audit:event:read")
	platform := coreAcceptanceJWT(t, "platform-reader", "", "platform-client", "audit:platform:cross_tenant")
	// A fresh signed credential for the same subject now has no write scope.
	// This tests current claims, not online revocation of an older valid JWT.
	withdrawnWriter := coreAcceptanceJWT(t, "writer", "tenant-a", "crm", "audit:event:read")
	candidate := coreAcceptanceEvent("core-denied", "core-denied-op")
	misbound := candidate
	misbound.TenantID = "tenant-b"
	for _, tc := range []struct {
		name, method, path, token string
		body                      any
		status                    int
		code                      string
		noStore                   bool
	}{
		{"missing credential", http.MethodPost, "/api/v1/events", "", candidate, 401, "unauthorized", false},
		{"missing write permission", http.MethodPost, "/api/v1/events", reader, candidate, 403, "forbidden", false},
		{"current withdrawn write permission", http.MethodPost, "/api/v1/events", withdrawnWriter, candidate, 403, "forbidden", false},
		{"signed tenant body mismatch", http.MethodPost, "/api/v1/events", coreAcceptanceJWT(t, "writer", "tenant-a", "crm", "audit:event:write"), misbound, 422, "tenant_mismatch", false},
		{"signed source client mismatch", http.MethodPost, "/api/v1/events", coreAcceptanceJWT(t, "writer", "tenant-a", "other-client", "audit:event:write"), candidate, 403, "forbidden", false},
		{"platform body query conflict", http.MethodPost, "/api/v1/events?tenant_id=tenant-b", platform, candidate, 400, "invalid_request", false},
		{"platform receipt unselected", http.MethodGet, "/api/v1/events/core-receipt/receipt", platform, nil, 400, "invalid_request", true},
		{"current withdrawn read permission", http.MethodGet, "/api/v1/events/core-receipt/receipt", coreAcceptanceJWT(t, "reader", "tenant-a", "reader-client"), nil, 403, "forbidden", true},
		{"foreign signed tenant cannot select owner", http.MethodGet, "/api/v1/events/core-receipt/receipt?tenant_id=tenant-a", coreAcceptanceJWT(t, "foreign-reader", "tenant-b", "reader-client", "audit:event:read"), nil, 404, "not_found", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			response := coreAcceptanceDo(t, f.server, tc.method, tc.path, tc.token, tc.body)
			coreAcceptanceError(t, response, tc.status, tc.code, tc.noStore)
			coreAcceptanceSame(t, baseline, f.capture(t, f.store))
		})
	}
	var stored store.Snapshot
	if err := json.Unmarshal(baseline.snapshot, &stored); err != nil {
		t.Fatal(err)
	}
	committed := stored.Receipts[store.EventKey("tenant-a", event.EventID)]
	if !reflect.DeepEqual(accepted, committed) || committed.TenantID != "tenant-a" || committed.EventID != event.EventID || committed.StreamID != event.Stream() || committed.Sequence != 1 || len(committed.Hash) != 64 || committed.LedgeredAt.IsZero() || committed.ArchivedAt.IsZero() || committed.AcceptedAt.IsZero() {
		t.Fatalf("acceptance is not bound to exact committed ledger coordinates: %+v", committed)
	}
	for _, access := range []struct{ path, token, actor string }{
		{"/api/v1/events/core-receipt/receipt", reader, "reader"},
		{"/api/v1/events/core-receipt/receipt?tenant_id=tenant-b", reader, "reader"},
		{"/api/v1/events/core-receipt/receipt?tenant_id=tenant-a", platform, "platform-reader"},
	} {
		before := f.capture(t, f.store)
		response := coreAcceptanceDo(t, f.server, http.MethodGet, access.path, access.token, nil)
		got := coreAcceptanceDecode[domain.EventReceipt](t, response, 200)
		if !reflect.DeepEqual(got, committed) || response.header.Get("Cache-Control") != "no-store" {
			t.Fatal("receipt observation changed status, identity, coordinates or cache policy")
		}
		coreAcceptanceReadDelta(t, before, f.capture(t, f.store), access.actor, domain.AdminActionEventRead, "event", event.EventID, "receipt")
	}
	before := f.capture(t, f.store)
	response := coreAcceptanceDo(t, f.server, http.MethodGet, "/api/v1/events/core-receipt", reader, nil)
	body := coreAcceptanceDecode[domain.Event](t, response, 200)
	if body.TenantID != committed.TenantID || body.EventID != committed.EventID || body.StreamID != committed.StreamID || body.Sequence != committed.Sequence || body.Hash != committed.Hash || response.header.Get("Cache-Control") != "no-store" {
		t.Fatal("archived event read disagrees with committed receipt")
	}
	coreAcceptanceReadDelta(t, before, f.capture(t, f.store), "reader", domain.AdminActionEventRead, "event", event.EventID, "")
	facts := coreAcceptanceDecode[struct {
		Items []domain.AdminAction `json:"items"`
	}](t,
		coreAcceptanceDo(t, f.server, http.MethodGet, "/api/v1/admin/actions", coreAcceptanceJWT(t, "fact-reader", "tenant-a", "reader-client", "audit:policy:read"), nil), 200)
	reads := 0
	for _, fact := range facts.Items {
		if fact.Action == domain.AdminActionEventRead {
			reads++
			if fact.TargetID != event.EventID || fact.TenantID != "tenant-a" {
				t.Fatal("necessary read fact has the wrong owner or target")
			}
		}
	}
	if reads != 4 {
		t.Fatalf("HTTP-visible necessary read facts=%d want=4", reads)
	}
}

// The existing archive.Store port lets a real socket withdraw with Get in
// flight. No sleep, detached worker or reduced production deadline is needed.
type coreAcceptanceBlockingArchive struct {
	archive.Store
	entered chan struct{}
}

func (a *coreAcceptanceBlockingArchive) Get(ctx context.Context, _ string) ([]byte, error) {
	close(a.entered)
	<-ctx.Done()
	return nil, ctx.Err()
}

type coreAcceptanceCancelKey struct{}

// Read-only adapter at the existing Backend/AdminTrail seam. Load materializes
// the REAL file store; append delegates to its REAL fsynced trail, then cancels
// the original server context. Save is forbidden. This isolates post-append
// cancellation, not the native v2 exact-index implementation (tested separately).
type coreAcceptanceReadBackend struct{ inner *store.Store }

func (b coreAcceptanceReadBackend) Load(ctx context.Context) (*store.Snapshot, error) {
	return b.inner.Snapshot(ctx)
}
func (b coreAcceptanceReadBackend) LoadForUpdate(context.Context) (*store.Snapshot, error) {
	return nil, errors.New("read-only acceptance adapter must never LoadForUpdate")
}
func (b coreAcceptanceReadBackend) Save(context.Context, *store.Snapshot) error {
	return errors.New("read-only acceptance adapter must never Save")
}
func (b coreAcceptanceReadBackend) ReadAdminTrail(ctx context.Context) ([]domain.AdminAction, error) {
	return b.inner.ReadAdminTrail(ctx)
}
func (b coreAcceptanceReadBackend) AppendAdminFact(ctx context.Context, fact domain.AdminAction, cap int) error {
	if err := b.inner.AppendAdminFact(ctx, fact, 0, cap); err != nil {
		return err
	}
	ctx.Value(coreAcceptanceCancelKey{}).(context.CancelFunc)()
	return nil
}

func TestHTTPCoreAcceptanceWithdrawalAndSelfAudit(t *testing.T) {
	f := newCoreAcceptanceFixture(t)
	event := coreAcceptanceEvent("core-withdrawal", "core-withdrawal-op")
	f.ingest(t, event, domain.StatusArchived)
	reader := coreAcceptanceJWT(t, "withdrawal-reader", "tenant-a", "reader-client", "audit:event:read")
	before := f.capture(t, f.store)
	t.Run("real caller withdrawal before audit", func(t *testing.T) {
		objects := &coreAcceptanceBlockingArchive{Store: f.svc.Config.Archive, entered: make(chan struct{})}
		svc, err := service.New(f.store, f.svc.Config)
		if err != nil {
			t.Fatal(err)
		}
		svc.Config.Archive = objects
		handled := make(chan struct{})
		var observed coreAcceptanceResponse
		server := coreAcceptanceServe(t, svc, func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				recorder := httptest.NewRecorder()
				next.ServeHTTP(recorder, r)
				observed = coreAcceptanceResponse{recorder.Code, recorder.Header().Clone(), append([]byte(nil), recorder.Body.Bytes()...)}
				close(handled)
				for key, values := range recorder.Header() {
					w.Header()[key] = values
				}
				w.WriteHeader(recorder.Code)
				_, _ = w.Write(recorder.Body.Bytes())
			})
		})
		ctx, cancel := context.WithCancel(testCtx)
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/api/v1/events/core-withdrawal", nil)
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		request.Header.Set("Authorization", "Bearer "+reader)
		joined := make(chan struct{})
		var requestErr error
		go func() {
			defer close(joined)
			response, err := server.Client().Do(request)
			requestErr = err
			if response != nil {
				_, _ = io.Copy(io.Discard, response.Body)
				_ = response.Body.Close()
			}
		}()
		t.Cleanup(func() { cancel(); <-joined })
		select {
		case <-objects.entered:
		case <-time.After(5 * time.Second):
			t.Fatal("owned archive read did not enter")
		}
		cancel()
		<-joined
		select {
		case <-handled:
		case <-time.After(5 * time.Second):
			t.Fatal("withdrawn HTTP handler did not join")
		}
		if !errors.Is(requestErr, context.Canceled) {
			t.Fatalf("cancelled socket returned %v, want no successful response", requestErr)
		}
		// The dead socket cannot receive a body; observe the same real handler's
		// buffered outcome, never claim the client received this 499 envelope.
		coreAcceptanceError(t, observed, 499, "client_cancelled", true)
		coreAcceptanceSame(t, before, f.capture(t, f.store))
	})
	t.Run("withdrawal after durable attempt append", func(t *testing.T) {
		adapter := store.NewWithBackend(coreAcceptanceReadBackend{inner: f.store})
		t.Cleanup(func() { _ = adapter.Close() })
		svc, err := service.New(adapter, f.svc.Config)
		if err != nil {
			t.Fatal(err)
		}
		server := coreAcceptanceServe(t, svc, func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				ctx, cancel := context.WithCancel(r.Context())
				defer cancel()
				next.ServeHTTP(w, r.WithContext(context.WithValue(ctx, coreAcceptanceCancelKey{}, cancel)))
			})
		})
		response := coreAcceptanceDo(t, server, http.MethodGet, "/api/v1/events/core-withdrawal/receipt", reader, nil)
		coreAcceptanceError(t, response, 499, "client_cancelled", true)
		coreAcceptanceReadDelta(t, before, f.capture(t, f.store), "withdrawal-reader", domain.AdminActionEventRead, "event", event.EventID, "receipt")
	})
	t.Run("closed real file trail fails necessary self audit", func(t *testing.T) {
		before := f.capture(t, f.store)
		const lockName = "state.json.lock"
		lockPath := filepath.Join(f.stateDir, lockName)
		originalLock, err := os.Lstat(lockPath)
		if err != nil {
			t.Fatal(err)
		}
		// Reuse the real closed-trail seam of ADR-0036, not a fake HTTP error.
		if err := f.store.Close(); err != nil {
			t.Fatal(err)
		}
		successor, err := store.Open(filepath.Join(f.stateDir, "state.json"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := successor.Close(); err != nil {
				t.Error(err)
			}
		})
		currentLock, err := os.Lstat(lockPath)
		if err != nil {
			t.Fatal(err)
		}
		if !originalLock.Mode().IsRegular() || !currentLock.Mode().IsRegular() || !os.SameFile(originalLock, currentLock) {
			t.Fatal("reopening replaced the regular state lock file")
		}
		// Acquiring the flock refreshes its holder timestamp. Compare every
		// other artifact across reopen, and all bytes across the failed request.
		reopened := f.capture(t, successor)
		before.files = coreAcceptanceWithout(before.files, lockName)
		reopenedEvidence := reopened
		reopenedEvidence.files = coreAcceptanceWithout(reopened.files, lockName)
		coreAcceptanceSame(t, before, reopenedEvidence)
		response := coreAcceptanceDo(t, f.server, http.MethodGet, "/api/v1/events/core-withdrawal/receipt", reader, nil)
		coreAcceptanceError(t, response, 500, "internal_error", true)
		coreAcceptanceSame(t, reopened, f.capture(t, successor))
	})
}

func TestHTTPCoreAcceptanceRestoreDecisionOnly(t *testing.T) {
	f := newCoreAcceptanceFixture(t)
	event := coreAcceptanceEvent("core-restore", "core-restore-op")
	f.ingest(t, event, domain.StatusArchived)
	requester := coreAcceptanceJWT(t, "requester", "tenant-a", "requester-client", "audit:operation:read", "audit:legal_hold:manage")
	decider := coreAcceptanceJWT(t, "independent-decider", "tenant-a", "decider-client", "audit:legal_hold:manage")
	readOnly := coreAcceptanceJWT(t, "independent-decider", "tenant-a", "decider-client", "audit:operation:read")
	before := f.capture(t, f.store)
	previewResponse := coreAcceptanceDo(t, f.server, http.MethodPost, "/api/v1/restores/preview", requester, domain.RestoreRequest{OperationID: event.OperationID})
	preview := coreAcceptanceDecode[domain.RestorePreview](t, previewResponse, 200)
	if preview.TenantID != "tenant-a" || preview.OperationID != event.OperationID || !preview.RequiresApproval || len(preview.ExternalCalls) != 0 || preview.ProposedState["status"] != "recorded" || previewResponse.header.Get("Cache-Control") != "no-store" {
		t.Fatal("preview is not a decision-only proposal")
	}
	coreAcceptanceSame(t, before, f.capture(t, f.store))
	createdResponse := coreAcceptanceDo(t, f.server, http.MethodPost, "/api/v1/restores", requester, domain.RestoreRequest{OperationID: event.OperationID, Reason: "synthetic review"})
	run := coreAcceptanceDecode[domain.RestoreRun](t, createdResponse, 202)
	if run.ID == "" || run.TenantID != "tenant-a" || run.CreatedBy != "requester" || run.Status != domain.RestoreStatusPendingApproval || run.OperationID != event.OperationID || run.Reason != "synthetic review" || !run.CreatedAt.Equal(coreAcceptanceNow) || run.ApprovedAt != nil || run.RejectedAt != nil || createdResponse.header.Get("Cache-Control") != "no-store" {
		t.Fatalf("invalid pending request: %+v", run)
	}
	coreAcceptanceControlDelta(t, before, f.capture(t, f.store), "requester", domain.AdminActionRestoreCreated, "restore", run.ID, event.OperationID, func(data *store.Snapshot) { data.RestoreRuns[run.ID] = run })
	path := "/api/v1/restores/" + run.ID
	for _, refusal := range []struct {
		token, suffix string
		status        int
		code          string
	}{
		{requester, "/approve", 403, "forbidden"},
		{requester, "/reject", 403, "forbidden"},
		{readOnly, "/approve", 403, "forbidden"},
		{coreAcceptanceJWT(t, "foreign-decider", "tenant-b", "decider-client", "audit:legal_hold:manage"), "/approve", 404, "not_found"},
	} {
		before := f.capture(t, f.store)
		coreAcceptanceError(t, coreAcceptanceDo(t, f.server, http.MethodPost, path+refusal.suffix, refusal.token, nil), refusal.status, refusal.code, true)
		coreAcceptanceSame(t, before, f.capture(t, f.store))
	}
	before = f.capture(t, f.store)
	approvedResponse := coreAcceptanceDo(t, f.server, http.MethodPost, path+"/approve", decider, nil)
	approved := coreAcceptanceDecode[domain.RestoreRun](t, approvedResponse, 200)
	want := run
	want.Status, want.ApprovedBy, want.ApprovedAt = domain.RestoreStatusApproved, "independent-decider", &coreAcceptanceNow
	if !reflect.DeepEqual(want, approved) || approvedResponse.header.Get("Cache-Control") != "no-store" {
		t.Fatal("approval did not preserve the original request and exact decision")
	}
	coreAcceptanceControlDelta(t, before, f.capture(t, f.store), "independent-decider", domain.AdminActionRestoreApproved, "restore", run.ID, event.OperationID, func(data *store.Snapshot) { data.RestoreRuns[run.ID] = approved })
	terminal := f.capture(t, f.store)
	for _, suffix := range []string{"/approve", "/reject"} {
		coreAcceptanceError(t, coreAcceptanceDo(t, f.server, http.MethodPost, path+suffix, decider, nil), 409, "conflict", true)
		coreAcceptanceSame(t, terminal, f.capture(t, f.store))
	}
	// Reconcile read-only: approved is control metadata, not an execution receipt.
	observed := coreAcceptanceDecode[domain.RestoreRun](t, coreAcceptanceDo(t, f.server, http.MethodGet, path, requester, nil), 200)
	if !reflect.DeepEqual(observed, approved) {
		t.Fatal("terminal decision regressed")
	}
	coreAcceptanceSame(t, terminal, f.capture(t, f.store))
}

func TestHTTPCoreAcceptanceRetentionAndCurrentHold(t *testing.T) {
	f := newCoreAcceptanceFixture(t)
	// Keep an old committed event hot through the supported unconfigured-
	// archive ingest path on the SAME real file ledger. wait_for=ledgered is
	// only a minimum: a configured synchronous archive would already evict it.
	// A second, actually archived source guards against deletion/rewriting.
	hotConfig := f.svc.Config
	hotConfig.Archive, hotConfig.ArchiveDir = &archive.FileStore{}, ""
	hotService, err := service.New(f.store, hotConfig)
	if err != nil {
		t.Fatal(err)
	}
	hotServer := coreAcceptanceServe(t, hotService, nil)
	hotResponse := coreAcceptanceDo(t, hotServer, http.MethodPost, "/api/v1/events?wait_for=indexed", coreAcceptanceJWT(t, "writer", "tenant-a", "crm", "audit:event:write"), coreAcceptanceEvent("core-retention-hot", "core-retention-op"))
	hot := coreAcceptanceDecode[struct {
		Receipt domain.EventReceipt `json:"receipt"`
	}](t, hotResponse, 202).Receipt
	if hot.Status != domain.StatusIndexed || hot.EventID != "core-retention-hot" || hot.LedgeredAt.IsZero() || !hot.ArchivedAt.IsZero() {
		t.Fatal("unconfigured-archive fixture did not retain a committed hot event")
	}
	f.ingest(t, coreAcceptanceEvent("core-retention-archived", "core-archive-op"), domain.StatusArchived)
	writer := coreAcceptanceJWT(t, "policy-writer", "tenant-a", "policy-client", "audit:policy:write")
	reader := coreAcceptanceJWT(t, "policy-reader", "tenant-a", "policy-client", "audit:policy:read")
	holder := coreAcceptanceJWT(t, "hold-manager", "tenant-a", "hold-client", "audit:legal_hold:manage")
	policy := domain.RetentionPolicy{TenantID: "tenant-a", HotDays: 0, WarmDays: 0, ArchiveDays: 1, RetentionClass: "standard"}
	before := f.capture(t, f.store)
	for _, refusal := range []struct {
		method, path, token string
		body                any
	}{
		{http.MethodPut, "/api/v1/policies/retention", reader, policy},
		{http.MethodPut, "/api/v1/policies/retention", coreAcceptanceJWT(t, "policy-writer", "tenant-a", "policy-client"), policy},
		{http.MethodGet, "/api/v1/policies/retention", writer, nil},
		{http.MethodPost, "/api/v1/retention/evaluate", writer, nil},
	} {
		coreAcceptanceError(t, coreAcceptanceDo(t, f.server, refusal.method, refusal.path, refusal.token, refusal.body), 403, "forbidden", false)
		coreAcceptanceSame(t, before, f.capture(t, f.store))
	}
	configured := coreAcceptanceDecode[domain.RetentionPolicy](t, coreAcceptanceDo(t, f.server, http.MethodPut, "/api/v1/policies/retention", writer, policy), 200)
	if configured != policy {
		t.Fatal("configuration was reinterpreted")
	}
	coreAcceptanceControlDelta(t, before, f.capture(t, f.store), "policy-writer", domain.AdminActionRetentionPolicySet, "retention_policy", "standard", "hot=0 warm=0 archive=1", func(data *store.Snapshot) { data.Policies["tenant-a"] = policy })
	evaluate := func(protected, eligible int, holdID string) {
		t.Helper()
		before := f.capture(t, f.store)
		observed := coreAcceptanceDecode[domain.RetentionPolicy](t, coreAcceptanceDo(t, f.server, http.MethodGet, "/api/v1/policies/retention?tenant_id=tenant-b", reader, nil), 200)
		report := coreAcceptanceDecode[domain.RetentionReport](t, coreAcceptanceDo(t, f.server, http.MethodPost, "/api/v1/retention/evaluate?tenant_id=tenant-b", reader, nil), 200)
		if observed != policy || report.Policy != policy || report.TenantID != "tenant-a" || report.ProtectedEvents != protected || report.EligibleEvents != eligible || report.Action != "archive_only_immutable_ledger" || !report.EvaluatedAt.Equal(coreAcceptanceNow) {
			t.Fatalf("incorrect configuration/current-Hold evaluation: %+v", report)
		}
		if (holdID == "" && len(report.HoldIDs) != 0) || (holdID != "" && !reflect.DeepEqual(report.HoldIDs, []string{holdID})) {
			t.Fatalf("incorrect current Hold IDs: %v", report.HoldIDs)
		}
		coreAcceptanceSame(t, before, f.capture(t, f.store))
	}
	evaluate(0, 1, "")
	before = f.capture(t, f.store)
	holdResponse := coreAcceptanceDo(t, f.server, http.MethodPost, "/api/v1/legal-holds", holder, domain.LegalHold{Name: "synthetic case", Reason: "preserve evidence"})
	hold := coreAcceptanceDecode[domain.LegalHold](t, holdResponse, 201)
	if hold.ID == "" || hold.TenantID != "tenant-a" || hold.CreatedBy != "hold-manager" || hold.ReleasedAt != nil || holdResponse.header.Get("Cache-Control") != "no-store" {
		t.Fatal("invalid active Hold")
	}
	coreAcceptanceControlDelta(t, before, f.capture(t, f.store), "hold-manager", domain.AdminActionLegalHoldCreated, "legal_hold", hold.ID, hold.Reason, func(data *store.Snapshot) { data.LegalHolds[hold.ID] = hold })
	evaluate(1, 0, hold.ID)
	before = f.capture(t, f.store)
	// Changing local configuration is not a Hold release or lifecycle command.
	policy.HotDays, policy.WarmDays = 1, 1
	coreAcceptanceDecode[domain.RetentionPolicy](t, coreAcceptanceDo(t, f.server, http.MethodPut, "/api/v1/policies/retention", writer, policy), 200)
	coreAcceptanceControlDelta(t, before, f.capture(t, f.store), "policy-writer", domain.AdminActionRetentionPolicySet, "retention_policy", "standard", "hot=1 warm=1 archive=1", func(data *store.Snapshot) { data.Policies["tenant-a"] = policy })
	evaluate(1, 0, hold.ID)
	before = f.capture(t, f.store)
	coreAcceptanceError(t, coreAcceptanceDo(t, f.server, http.MethodPost, "/api/v1/legal-holds/"+hold.ID+"/release", writer, nil), 403, "forbidden", true)
	coreAcceptanceSame(t, before, f.capture(t, f.store))
	released := coreAcceptanceDecode[domain.LegalHold](t, coreAcceptanceDo(t, f.server, http.MethodPost, "/api/v1/legal-holds/"+hold.ID+"/release", holder, nil), 200)
	want := hold
	want.ReleasedBy, want.ReleasedAt = "hold-manager", &coreAcceptanceNow
	if !reflect.DeepEqual(released, want) {
		t.Fatal("release changed more than the current Hold decision")
	}
	coreAcceptanceControlDelta(t, before, f.capture(t, f.store), "hold-manager", domain.AdminActionLegalHoldReleased, "legal_hold", hold.ID, "", func(data *store.Snapshot) { data.LegalHolds[hold.ID] = released })
	evaluate(0, 1, "")
}
