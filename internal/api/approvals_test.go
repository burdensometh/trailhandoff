package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"trailhandoff/internal/ledger"
	"trailhandoff/internal/model"
)

func approvalTestStore(t *testing.T) *ledger.Store {
	t.Helper()
	dsn := os.Getenv("TRAIL_TEST_DSN")
	if dsn == "" {
		dsn = "postgres://trailhandoff@127.0.0.1:55432/trailhandoff?sslmode=disable"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Skipf("test PostgreSQL unavailable: %v", err)
	}
	schemaName := "approval_api_test_" + strings.ReplaceAll(t.Name(), "/", "_")
	if _, err := pool.Exec(ctx, "CREATE SCHEMA "+schemaName); err != nil {
		pool.Close()
		t.Fatalf("create schema: %v", err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = pool.Exec(cleanup, "DROP SCHEMA "+schemaName+" CASCADE")
		pool.Close()
	})
	store, err := ledger.Open(ctx, dsn+"&search_path="+schemaName)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	return store
}

func TestApprovalHTTPEndToEnd(t *testing.T) {
	ctx := context.Background()
	store := approvalTestStore(t)
	if _, err := store.RegisterLane(ctx, model.LaneInput{ID: "north", Owner: model.Legacy}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RegisterDevice(ctx, model.DeviceInput{
		ID: "dev-a", LaneID: "north", Simulator: "alpha"}); err != nil {
		t.Fatal(err)
	}
	coordinator := Coordinator{Store: store, Devices: map[string]*Client{}, Log: testLogger(), Key: "test-cluster-key-1234567890"}
	server := httptest.NewServer(coordinator.Routes())
	defer server.Close()
	client, err := NewClient(server.URL, "", 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}

	// Bind a manifest through the public API.
	approval, err := client.BindApproval(ctx, model.ApprovalDraft{Operator: "duty", Moves: []model.Move{
		{LaneID: "north", FromEpoch: 1, To: model.Modern},
	}})
	if err != nil {
		t.Fatalf("bind: %v", err)
	}
	if approval.ManifestDigest == "" || approval.DeviceCount != 1 ||
		len(approval.Lanes) != 1 || approval.Lanes[0].Devices[0].DeviceID != "dev-a" {
		t.Fatalf("bound manifest mismatch: %+v", approval)
	}

	// The bound page is stable after a late device admission.
	if _, err := store.RegisterDevice(ctx, model.DeviceInput{
		ID: "dev-late", LaneID: "north", Simulator: "beta"}); err != nil {
		t.Fatal(err)
	}
	// Bind a second approval that includes both pre-existing devices, so the
	// immutable manifest has a real second page to paginate into.
	two, err := client.BindApproval(ctx, model.ApprovalDraft{Operator: "duty", Moves: []model.Move{
		{LaneID: "north", FromEpoch: 1, To: model.Modern},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if two.DeviceCount != 2 {
		t.Fatalf("second approval must bind both devices, got %d", two.DeviceCount)
	}
	firstPage, err := client.ApprovalDevices(ctx, two.ID, "", 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(firstPage.Rows) != 1 || firstPage.Rows[0].DeviceID != "dev-a" || firstPage.Next == "" {
		t.Fatalf("first bound page is wrong: %+v", firstPage)
	}
	secondPage, err := client.ApprovalDevices(ctx, two.ID, firstPage.Next, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(secondPage.Rows) != 1 || secondPage.Rows[0].DeviceID != "dev-late" || secondPage.Next != "" {
		t.Fatalf("second bound page is wrong: %+v", secondPage)
	}
	// The original single-device manifest still pages to an empty window.
	page, err := client.ApprovalDevices(ctx, approval.ID, "", 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Rows) != 1 || page.Rows[0].DeviceID != "dev-a" || page.Next != "" {
		t.Fatalf("bound paging must exclude the late device: %+v", page)
	}

	// The late device makes the manifest stale; submit must return 409.
	check, err := client.CheckApproval(ctx, approval.ID)
	if err != nil {
		t.Fatal(err)
	}
	if check.Current || check.Drift == nil || check.Drift.Kind != "device_joined" {
		t.Fatalf("expected device_joined, got %+v", check)
	}
	if _, err := client.SubmitApproval(ctx, approval.ID); model.Code(err) != "manifest_drift" {
		t.Fatalf("expected manifest_drift conflict, got %v", err)
	}
	lane, err := store.Lane(ctx, "north")
	if err != nil {
		t.Fatal(err)
	}
	if lane.Owner != model.Legacy || lane.Epoch != 1 {
		t.Fatalf("batch must stay on the original owner and epoch: %+v", lane)
	}

	// A fresh approval over the unchanged (expanded) membership commits.
	fresh, err := client.BindApproval(ctx, model.ApprovalDraft{Operator: "duty", Moves: []model.Move{
		{LaneID: "north", FromEpoch: 1, To: model.Modern},
	}})
	if err != nil {
		t.Fatal(err)
	}
	result, err := client.SubmitApproval(ctx, fresh.ID)
	if err != nil {
		t.Fatalf("submit fresh approval: %v", err)
	}
	if len(result.Movements) != 1 || result.Movements[0].Epoch != 2 ||
		result.Movements[0].To != model.Modern || !result.Check.Current {
		t.Fatalf("unexpected committed result: %+v", result)
	}
	again, err := client.SubmitApproval(ctx, fresh.ID)
	if err == nil || model.Code(err) != "manifest_drift" {
		t.Fatalf("resubmitting after the route moved must drift, got %+v %v", again, err)
	}

	// Unknown approval ids map to not_found.
	if _, err := client.Approval(ctx, strings.Repeat("0a", 16)); model.Code(err) != "not_found" {
		t.Fatalf("expected not_found, got %v", err)
	}
}

func TestApprovalHTTPRejectsBadInput(t *testing.T) {
	store := approvalTestStore(t)
	coordinator := Coordinator{Store: store, Devices: map[string]*Client{}, Log: testLogger(), Key: "test-cluster-key-1234567890"}
	server := httptest.NewServer(coordinator.Routes())
	defer server.Close()

	resp, err := http.Post(server.URL+"/v1/approvals", "application/json",
		strings.NewReader(`{"operator":"duty","moves":[]}`))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("empty moves must be 400, got %d", resp.StatusCode)
	}
	var problem model.Problem
	if err := json.NewDecoder(resp.Body).Decode(&problem); err != nil {
		t.Fatal(err)
	}
	if problem.Code != "invalid" {
		t.Fatalf("unexpected problem: %+v", problem)
	}
}
