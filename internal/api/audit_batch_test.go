package api

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"trailhandoff/internal/ledger"
	"trailhandoff/internal/model"
)

// x22AuditTestEnv provisions an isolated Postgres schema for one end-to-end
// frozen-batch test. It skips when no test database is reachable, so the
// Dockerfile check target (which builds without a database) stays green.
func x22AuditTestEnv(t *testing.T) (*ledger.Store, *pgxpool.Pool) {
	t.Helper()
	dsn := os.Getenv("TRAIL_TEST_DSN")
	if dsn == "" {
		dsn = "postgres://trailhandoff@127.0.0.1:55432/trailhandoff?sslmode=disable"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	root, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Skipf("test PostgreSQL unavailable: %v", err)
	}
	if err := root.Ping(ctx); err != nil {
		root.Close()
		t.Skipf("test PostgreSQL unavailable: %v", err)
	}
	schema := "x22_audit_test_" + strings.NewReplacer("/", "_", "-", "_", ".", "_").Replace(t.Name())
	if len(schema) > 60 {
		schema = schema[:60]
	}
	if _, err := root.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		root.Close()
		t.Fatalf("create schema: %v", err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = root.Exec(cleanup, "DROP SCHEMA "+schema+" CASCADE")
		root.Close()
	})
	store, err := ledger.Open(ctx, dsn+"&search_path="+schema)
	if err != nil {
		t.Fatalf("open ledger: %v", err)
	}
	t.Cleanup(store.Close)
	admin, err := pgxpool.New(ctx, dsn+"&search_path="+schema)
	if err != nil {
		t.Fatalf("admin pool: %v", err)
	}
	t.Cleanup(admin.Close)
	return store, admin
}

func x22TestLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// x22FakeSimulator serves the bounded receipt window contract used by the
// coordinator's evidence fetch, with per-device outage switches.
type x22FakeSimulator struct {
	mu         sync.Mutex
	receipts   map[string][]model.Receipt
	failDevice map[string]bool
}

func (f *x22FakeSimulator) handler(w http.ResponseWriter, r *http.Request) {
	device := r.PathValue("device")
	q := r.URL.Query()
	from, _ := strconv.ParseInt(q.Get("from"), 10, 64)
	through, _ := strconv.ParseInt(q.Get("through"), 10, 64)
	limit, _ := strconv.Atoi(q.Get("limit"))
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failDevice[device] {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(model.Problem{Code: "service_unavailable", Message: "simulator terminal offline"})
		return
	}
	rows := []model.Receipt{}
	for _, receipt := range f.receipts[device] {
		if receipt.Order >= from && receipt.Order <= through {
			rows = append(rows, receipt)
		}
	}
	if limit > 0 && len(rows) > limit {
		rows = rows[:limit]
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(model.Page[model.Receipt]{Rows: rows, At: int64(len(f.receipts[device]))})
}

func (f *x22FakeSimulator) setFail(device string, fail bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failDevice == nil {
		f.failDevice = map[string]bool{}
	}
	f.failDevice[device] = fail
}

func (f *x22FakeSimulator) addReceipt(device string, receipt model.Receipt) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.receipts == nil {
		f.receipts = map[string][]model.Receipt{}
	}
	f.receipts[device] = append(f.receipts[device], receipt)
}

// x22SetCommandState advances a submitted command row to a grant/terminal
// state directly, modelling reports that arrive after a batch was frozen.
func x22SetCommandState(t *testing.T, ctx context.Context, admin *pgxpool.Pool, id, state string, receipt *model.Receipt) {
	t.Helper()
	token, err := model.Token()
	if err != nil {
		t.Fatal(err)
	}
	if receipt == nil {
		_, err := admin.Exec(ctx, `UPDATE commands
			SET state=$2, token=$3, grant_owner='legacy', grant_epoch=1, disposition='cleanup',
			    issued_at=clock_timestamp(), receipt=NULL, updated_at=clock_timestamp()
			WHERE id=$1`, id, state, token)
		if err != nil {
			t.Fatalf("advance command %s to %s: %v", id, state, err)
		}
		return
	}
	raw, err := json.Marshal(receipt)
	if err != nil {
		t.Fatal(err)
	}
	_, err = admin.Exec(ctx, `UPDATE commands
		SET state=$2, token=$3, grant_owner='legacy', grant_epoch=1, disposition='cleanup',
		    issued_at=clock_timestamp(), receipt=$4::jsonb, updated_at=clock_timestamp()
		WHERE id=$1`, id, state, token, raw)
	if err != nil {
		t.Fatalf("advance command %s to %s with receipt: %v", id, state, err)
	}
}

func x22NewTestCoordinator(t *testing.T, store *ledger.Store, fake *x22FakeSimulator) (*Coordinator, *httptest.Server, *Client) {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/journals/{device}/receipts", fake.handler)
	simServer := httptest.NewServer(mux)
	t.Cleanup(simServer.Close)
	simClient, err := NewClient(simServer.URL, "x22-test-cluster-key-1234567890", 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	coord := Coordinator{
		Store:   store,
		Devices: map[string]*Client{"alpha": simClient},
		Log:     x22TestLogger(),
		Key:     "x22-test-cluster-key-1234567890",
	}
	apiServer := httptest.NewServer(coord.Routes())
	t.Cleanup(apiServer.Close)
	client, err := NewClient(apiServer.URL, "", 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return &coord, apiServer, client
}

func x22WalkBatch(t *testing.T, ctx context.Context, client *Client, batchID string, size int) []model.AuditBatchPage {
	t.Helper()
	pages := []model.AuditBatchPage{}
	cursor := ""
	for {
		page, err := client.AuditBatchPages(ctx, batchID, cursor, size)
		if err != nil {
			t.Fatalf("batch page cursor=%q: %v", cursor, err)
		}
		pages = append(pages, page)
		if page.Next == "" {
			return pages
		}
		if page.Next == cursor {
			t.Fatal("batch cursor did not advance")
		}
		cursor = page.Next
	}
}

// TestX22AuditBatchFrozenLifecycle covers the core promise: one batch fixes
// coordinator records and evidence; another client resumes the same diffs; a
// later report does not move the old batch; a new batch sees the latest.
func TestX22AuditBatchFrozenLifecycle(t *testing.T) {
	ctx := context.Background()
	store, admin := x22AuditTestEnv(t)
	if _, err := store.RegisterLane(ctx, model.LaneInput{ID: "north", Owner: model.Legacy}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RegisterDevice(ctx, model.DeviceInput{ID: "dev-a", LaneID: "north", Simulator: "alpha"}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RegisterDevice(ctx, model.DeviceInput{ID: "dev-b", LaneID: "north", Simulator: "alpha"}); err != nil {
		t.Fatal(err)
	}

	fake := &x22FakeSimulator{}
	_, apiServer, client := x22NewTestCoordinator(t, store, fake)

	submit := func(device, key string, through int64, class string) model.Command {
		sub, err := store.Submit(ctx, model.Submit{
			DeviceID: device, Issuer: "duty", Key: key,
			Selector: model.Selector{Class: class, Through: through},
		})
		if err != nil {
			t.Fatalf("submit %s: %v", key, err)
		}
		return sub.Command
	}

	c1 := submit("dev-a", "k-a1", 100, "cache")
	c2 := submit("dev-a", "k-a2", 100, "cache")
	c3 := submit("dev-a", "k-a3", 1, "archive")
	if c1.Order != 1 || c2.Order != 2 || c3.Order != 3 {
		t.Fatalf("unexpected orders: %d %d %d", c1.Order, c2.Order, c3.Order)
	}

	r1 := x22SealedReceiptDevice("dev-a", c1.Order, c1.ID, model.Applied, []string{"c-old"})
	r2 := x22SealedReceiptDevice("dev-a", c2.Order, c2.ID, model.Applied, []string{"c-mid"})
	fake.addReceipt("dev-a", r1)
	fake.addReceipt("dev-a", r2)
	// Order 1 has physical proof but its coordinator report is still late.
	x22SetCommandState(t, ctx, admin, c1.ID, model.Granted, nil)
	// Order 2 is fully confirmed and agrees with the physical receipt.
	x22SetCommandState(t, ctx, admin, c2.ID, model.Applied, &r2)
	// Order 3 remains queued with no physical receipt yet.

	batch, err := client.CreateAuditBatch(ctx, "dev-a", model.AuditBatchCreate{Operator: "duty", PageSize: 2})
	if err != nil {
		t.Fatalf("create batch: %v", err)
	}
	if len(batch.ID) != 32 || batch.Through != 3 || batch.Boundary != 3 || batch.PageSize != 2 {
		t.Fatalf("batch manifest boundary wrong: %+v", batch)
	}
	if batch.Status != model.AuditBatchComplete || batch.SegmentCount != 2 ||
		batch.CapturedSegments != 2 || batch.UnavailableSegments != 0 {
		t.Fatalf("batch segments wrong: %+v", batch)
	}
	if batch.IssueCount != 1 {
		t.Fatalf("expected exactly the awaiting_report difference, got %d: %+v", batch.IssueCount, batch.Segments)
	}
	if batch.ManifestDigest == "" {
		t.Fatal("manifest digest missing")
	}

	pages := x22WalkBatch(t, ctx, client, batch.ID, 2)
	if len(pages) != 2 {
		t.Fatalf("expected 2 pages, got %d", len(pages))
	}
	if pages[0].Through != 3 || pages[0].From != 1 || pages[0].Examined != 2 {
		t.Fatalf("page 0 window wrong: %+v", pages[0])
	}
	if len(pages[0].Issues) != 1 || pages[0].Issues[0].Order != 1 ||
		pages[0].Issues[0].Kind != "awaiting_report" {
		t.Fatalf("page 0 issues wrong: %+v", pages[0].Issues)
	}
	if pages[0].Next == "" || pages[1].Next != "" {
		t.Fatalf("pagination cursors wrong: first=%q second=%q", pages[0].Next, pages[1].Next)
	}
	if len(pages[1].Issues) != 0 {
		t.Fatalf("page 1 must be clean, got %+v", pages[1].Issues)
	}
	if pages[0].Segment == nil || pages[0].Segment.Index != 1 || pages[0].Segment.Status != model.AuditSegmentCaptured {
		t.Fatalf("aligned segment descriptor wrong: %+v", pages[0].Segment)
	}

	// A second, independent client resumes at the same positions and must
	// reproduce the identical batch (same cursors, fresh HTTP client).
	client2, err := NewClient(apiServer.URL, "", 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	resume0, err := client2.AuditBatchPages(ctx, batch.ID, "", 2)
	if err != nil {
		t.Fatal(err)
	}
	if !x22JSONEqual(t, resume0, pages[0]) {
		t.Fatalf("client switch changed the first page:\nfresh=%+v\nstored=%+v", resume0, pages[0])
	}
	resume1, err := client2.AuditBatchPages(ctx, batch.ID, pages[0].Next, 2)
	if err != nil {
		t.Fatal(err)
	}
	if !x22JSONEqual(t, resume1, pages[1]) {
		t.Fatalf("client switch changed the resume page:\nfresh=%+v\nstored=%+v", resume1, pages[1])
	}

	// The old instruction's late report now reaches the coordinator. The
	// live endpoint would change at the same cursor; the frozen batch must not.
	x22SetCommandState(t, ctx, admin, c1.ID, model.Applied, &r1)
	pinned, err := client.AuditBatchPages(ctx, batch.ID, "", 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(pinned.Issues) != 1 || pinned.Issues[0].Kind != "awaiting_report" {
		t.Fatalf("old batch silently changed after the late report: %+v", pinned.Issues)
	}
	oldManifest, err := client.AuditBatch(ctx, batch.ID)
	if err != nil {
		t.Fatal(err)
	}
	if oldManifest.IssueCount != 1 || oldManifest.RecheckCount != 0 {
		t.Fatalf("old batch manifest mutated: %+v", oldManifest)
	}

	// A newly opened batch sees the latest coordinator state and is clean.
	fresh, err := client.CreateAuditBatch(ctx, "dev-a", model.AuditBatchCreate{PageSize: 2})
	if err != nil {
		t.Fatalf("create fresh batch: %v", err)
	}
	if fresh.ID == batch.ID {
		t.Fatal("each reconciliation must have its own batch id")
	}
	if fresh.IssueCount != 0 || fresh.Status != model.AuditBatchComplete {
		t.Fatalf("new batch should observe the confirmed latest results: %+v", fresh)
	}
	freshPages := x22WalkBatch(t, ctx, client, fresh.ID, 2)
	for i, page := range freshPages {
		if len(page.Issues) != 0 {
			t.Fatalf("fresh page %d has unexpected issues: %+v", i, page.Issues)
		}
	}

	// Route aliases reach the same frozen resource.
	aliasBatch, err := client.CreateReconciliation(ctx, "dev-a", model.AuditBatchCreate{PageSize: 50})
	if err != nil {
		t.Fatalf("reconciliation alias route: %v", err)
	}
	if aliasBatch.DeviceID != "dev-a" {
		t.Fatalf("alias batch device wrong: %+v", aliasBatch)
	}
	top, err := client.CreateAuditBatchTop(ctx, model.AuditBatchCreate{Device: "dev-a", PageSize: 50})
	if err != nil {
		t.Fatalf("top-level route: %v", err)
	}
	if top.ID == aliasBatch.ID {
		t.Fatal("alias creates distinct batches")
	}

	// Unknown JSON fields and the common "page" size alias are accepted by the
	// create endpoint so witnesses with slightly different request shapes work.
	looseResp, err := http.Post(apiServer.URL+"/v1/devices/dev-a/audit-batches",
		"application/json", strings.NewReader(`{"operator":"duty","page":1,"unexpected":"value"}`))
	if err != nil {
		t.Fatal(err)
	}
	defer looseResp.Body.Close()
	if looseResp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(looseResp.Body)
		t.Fatalf("loose create status=%d body=%s", looseResp.StatusCode, body)
	}
	var looseBatch model.AuditBatch
	if err := json.NewDecoder(looseResp.Body).Decode(&looseBatch); err != nil {
		t.Fatal(err)
	}
	if looseBatch.PageSize != 1 || looseBatch.SegmentCount != 3 {
		t.Fatalf("page alias/segment sizing wrong: page_size=%d segments=%d", looseBatch.PageSize, looseBatch.SegmentCount)
	}

	// Unknown batch ids are not_found; bad input is invalid.
	if _, err := client.AuditBatch(ctx, strings.Repeat("0", 32)); model.Code(err) != "not_found" {
		t.Fatalf("expected not_found, got %v", err)
	}
	if _, err := client.CreateAuditBatch(ctx, "dev-a", model.AuditBatchCreate{PageSize: 999}); model.Code(err) != "invalid" {
		t.Fatalf("expected invalid page size, got %v", err)
	}
}

// TestX22AuditBatchOutageRecheck covers the terminal-disconnect segment: the
// frozen batch records the exact unavailable boundary range; recovery recheck
// reports which original segments are now re-checkable as a separate round,
// and the old batch pages keep the original availability observation.
func TestX22AuditBatchOutageRecheck(t *testing.T) {
	ctx := context.Background()
	store, _ := x22AuditTestEnv(t)
	if _, err := store.RegisterLane(ctx, model.LaneInput{ID: "north", Owner: model.Legacy}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RegisterDevice(ctx, model.DeviceInput{ID: "dev-b", LaneID: "north", Simulator: "alpha"}); err != nil {
		t.Fatal(err)
	}
	fake := &x22FakeSimulator{}
	_, _, client := x22NewTestCoordinator(t, store, fake)

	b1, err := store.Submit(ctx, model.Submit{
		DeviceID: "dev-b", Issuer: "duty", Key: "out-1",
		Selector: model.Selector{Class: "archive", Through: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	if b1.Command.Order != 1 {
		t.Fatalf("order = %d", b1.Command.Order)
	}

	// Terminal is unreachable when the batch freezes its evidence segment.
	fake.setFail("dev-b", true)
	batch, err := client.CreateAuditBatch(ctx, "dev-b", model.AuditBatchCreate{Operator: "duty", PageSize: 25})
	if err != nil {
		t.Fatalf("batch creation must survive evidence outage: %v", err)
	}
	if batch.Status != model.AuditBatchPartial || batch.UnavailableSegments != 1 || batch.CapturedSegments != 0 {
		t.Fatalf("expected one unavailable segment, got %+v", batch)
	}
	if len(batch.Segments) != 1 || batch.Segments[0].From != 1 || batch.Segments[0].To != 1 ||
		batch.Segments[0].Status != model.AuditSegmentUnavailable {
		t.Fatalf("original boundary segment wrong: %+v", batch.Segments)
	}
	if len(batch.Segments[0].Issues) != 1 || batch.Segments[0].Issues[0].Kind != model.AuditEvidenceUnavailable {
		t.Fatalf("frozen segment must carry the availability observation: %+v", batch.Segments[0].Issues)
	}
	pages := x22WalkBatch(t, ctx, client, batch.ID, 25)
	if len(pages) != 1 || len(pages[0].Issues) != 1 {
		t.Fatalf("outage page wrong: %+v", pages)
	}
	marker := pages[0].Issues[0]
	if marker.Order != 1 || marker.Kind != model.AuditEvidenceUnavailable {
		t.Fatalf("page marker wrong: %+v", marker)
	}
	if pages[0].Segments[0].Status != model.AuditSegmentUnavailable {
		t.Fatalf("page segment status must remain unavailable: %+v", pages[0].Segments)
	}

	// Recovery attempt while the terminal is still down yields a partial
	// round that says the original range is not yet recheckable.
	roundDown, err := client.RecheckAuditBatch(ctx, batch.ID)
	if err != nil {
		t.Fatal(err)
	}
	if roundDown.Status != model.AuditRecheckPartial || roundDown.Unavailable != 1 ||
		len(roundDown.Segments) != 1 || roundDown.Segments[0].Recheckable {
		t.Fatalf("down recheck round wrong: %+v", roundDown)
	}

	// Terminal recovers and now serves the physical receipt for order 1.
	fake.setFail("dev-b", false)
	rb1 := x22SealedReceiptDevice("dev-b", 1, b1.Command.ID, model.Cancelled, nil)
	fake.addReceipt("dev-b", rb1)
	round, err := client.RecheckAuditBatch(ctx, batch.ID)
	if err != nil {
		t.Fatal(err)
	}
	if round.Round != 2 || round.Status != model.AuditRecheckComplete || round.Captured != 1 || round.Unavailable != 0 {
		t.Fatalf("recovery recheck round wrong: %+v", round)
	}
	if len(round.Segments) != 1 || !round.Segments[0].Recheckable ||
		round.Segments[0].Status != model.AuditSegmentCaptured || round.Segments[0].Rows != 1 {
		t.Fatalf("recheck segment must name the original range as re-checkable: %+v", round.Segments)
	}
	// The queued coordinator command has no authorization recorded yet while
	// physical proof exists, so the recheck independently surfaces it.
	if len(round.Issues) != 1 || round.Issues[0].Kind != "authorization_not_observed" {
		t.Fatalf("recheck comparison issues wrong: %+v", round.Issues)
	}

	// The old batch is unchanged: its page still reports the outage marker and
	// its manifest only gained the recheck count, never new issue content.
	oldPage, err := client.AuditBatchPages(ctx, batch.ID, "", 25)
	if err != nil {
		t.Fatal(err)
	}
	if len(oldPage.Issues) != 1 || oldPage.Issues[0].Kind != model.AuditEvidenceUnavailable {
		t.Fatalf("new evidence was silently merged into the old batch: %+v", oldPage.Issues)
	}
	oldBatch, err := client.AuditBatch(ctx, batch.ID)
	if err != nil {
		t.Fatal(err)
	}
	if oldBatch.RecheckCount != 2 || oldBatch.IssueCount != 1 || oldBatch.Status != model.AuditBatchPartial {
		t.Fatalf("old batch manifest must be preserved apart from recheck count: %+v", oldBatch)
	}

	// Round history is readable by number and id.
	rounds, err := client.AuditRechecks(ctx, batch.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(rounds.Rows) != 2 || rounds.Rows[0].Round != 1 || rounds.Rows[1].Round != 2 {
		t.Fatalf("recheck history wrong: %+v", rounds.Rows)
	}
	byNumber, err := client.AuditRecheck(ctx, batch.ID, "2")
	if err != nil || byNumber.ID != round.ID {
		t.Fatalf("fetch round by number: %+v %v", byNumber, err)
	}
	byID, err := client.AuditRecheck(ctx, batch.ID, round.ID)
	if err != nil || byID.Round != 2 {
		t.Fatalf("fetch round by id: %+v %v", byID, err)
	}

	// Every later recheck is another independent pass over the same ORIGINAL
	// boundary gap: it produces a new immutable round but never closes or
	// rewrites the frozen batch's unavailable segment.
	again, err := client.RecheckAuditBatch(ctx, batch.ID)
	if err != nil {
		t.Fatal(err)
	}
	if again.Round != 3 || again.Status != model.AuditRecheckComplete || again.Captured != 1 ||
		len(again.Segments) != 1 || !again.Segments[0].Recheckable {
		t.Fatalf("repeat recheck round wrong: %+v", again)
	}
	finalPage, err := client.AuditBatchPages(ctx, batch.ID, "", 25)
	if err != nil {
		t.Fatal(err)
	}
	if len(finalPage.Issues) != 1 || finalPage.Issues[0].Kind != model.AuditEvidenceUnavailable {
		t.Fatalf("frozen batch page must remain the original outage batch: %+v", finalPage.Issues)
	}
	finalBatch, err := client.AuditBatch(ctx, batch.ID)
	if err != nil {
		t.Fatal(err)
	}
	if finalBatch.RecheckCount != 3 || finalBatch.Status != model.AuditBatchPartial {
		t.Fatalf("batch must retain its original partial boundary with appended rounds: %+v", finalBatch)
	}
}

func x22JSONEqual(t *testing.T, a, b any) bool {
	t.Helper()
	ra, err := json.Marshal(a)
	if err != nil {
		t.Fatal(err)
	}
	rb, err := json.Marshal(b)
	if err != nil {
		t.Fatal(err)
	}
	return string(ra) == string(rb)
}
