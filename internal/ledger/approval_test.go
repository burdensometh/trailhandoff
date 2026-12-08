package ledger

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"trailhandoff/internal/model"
)

// These tests require a local PostgreSQL. In the sandbox they target the
// unprivileged user-local cluster; CI uses the compose PostgreSQL.
func testStore(t *testing.T) *Store {
	t.Helper()
	dsn := os.Getenv("TRAIL_TEST_DSN")
	if dsn == "" {
		dsn = "postgres://trailhandoff@127.0.0.1:55432/trailhandoff?sslmode=disable"
	}
	if os.Getenv("TRAIL_TEST_DSN") == "" && os.Getenv("PG_TEST_SKIP") != "" {
		t.Skip("PostgreSQL test database not configured")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("connect test database: %v", err)
	}
	schemaName := "approval_test_" + fmt.Sprintf("%d", time.Now().UnixNano())
	if _, err := pool.Exec(ctx, "CREATE SCHEMA "+schemaName); err != nil {
		pool.Close()
		t.Fatalf("create test schema: %v", err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = pool.Exec(cleanup, "DROP SCHEMA "+schemaName+" CASCADE")
		pool.Close()
	})
	scoped, err := pgxpool.New(ctx, dsn+"&search_path="+schemaName)
	if err != nil {
		t.Fatalf("scoped pool: %v", err)
	}
	store := &Store{pool: scoped}
	if err := store.initialize(ctx); err != nil {
		t.Fatalf("initialize schema: %v", err)
	}
	return store
}

func seedLanesAndDevices(t *testing.T, ctx context.Context, s *Store) {
	t.Helper()
	if _, err := s.RegisterLane(ctx, model.LaneInput{ID: "north", Owner: model.Legacy}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RegisterLane(ctx, model.LaneInput{ID: "south", Owner: model.Legacy}); err != nil {
		t.Fatal(err)
	}
	for _, in := range []model.DeviceInput{
		{ID: "dev-a", LaneID: "north", Simulator: "alpha"},
		{ID: "dev-b", LaneID: "north", Simulator: "beta"},
		{ID: "dev-c", LaneID: "south", Simulator: "alpha"},
	} {
		if _, err := s.RegisterDevice(ctx, in); err != nil {
			t.Fatal(err)
		}
	}
}

func draft() model.ApprovalDraft {
	return model.ApprovalDraft{Operator: "duty", Moves: []model.Move{
		{LaneID: "north", FromEpoch: 1, To: model.Modern},
		{LaneID: "south", FromEpoch: 1, To: model.Modern},
	}}
}

func TestApprovalBindIsCompleteAndStable(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	seedLanesAndDevices(t, ctx, s)

	approval, err := s.BindApproval(ctx, draft())
	if err != nil {
		t.Fatalf("bind approval: %v", err)
	}
	if approval.DeviceCount != 3 || len(approval.Lanes) != 2 {
		t.Fatalf("unexpected manifest size: %+v", approval)
	}
	north := approval.Lanes[0]
	if north.LaneID != "north" || north.Owner != model.Legacy || north.Epoch != 1 ||
		len(north.Devices) != 2 || north.Devices[0].DeviceID != "dev-a" ||
		north.Devices[1].DeviceID != "dev-b" || north.Digest == "" {
		t.Fatalf("bound north manifest is wrong: %+v", north)
	}
	if model.ManifestDigest(approval.Lanes) != approval.ManifestDigest {
		t.Fatal("manifest digest must be reproducible from the bound lanes")
	}

	// A device joins after binding. It must not appear in any already bound
	// page or shift the paging window the operator reviewed.
	if _, err := s.RegisterDevice(ctx, model.DeviceInput{
		ID: "dev-late", LaneID: "north", Simulator: "alpha"}); err != nil {
		t.Fatal(err)
	}
	first, err := s.ApprovalDevices(ctx, approval.ID, "", 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(first.Rows) != 2 || first.Rows[0].DeviceID != "dev-a" || first.Rows[1].DeviceID != "dev-b" {
		t.Fatalf("first manifest page shifted: %+v", first.Rows)
	}
	second, err := s.ApprovalDevices(ctx, approval.ID, first.Next, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(second.Rows) != 1 || second.Rows[0].DeviceID != "dev-c" || second.Next != "" {
		t.Fatalf("second manifest page should hold only the original third device: %+v", second.Rows)
	}
}

func TestApprovalSubmitStopsBatchOnMembershipOrRouteChange(t *testing.T) {
	ctx := context.Background()

	t.Run("new device blocks the whole batch", func(t *testing.T) {
		s := testStore(t)
		seedLanesAndDevices(t, ctx, s)
		approval, err := s.BindApproval(ctx, draft())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.RegisterDevice(ctx, model.DeviceInput{
			ID: "dev-late", LaneID: "north", Simulator: "alpha"}); err != nil {
			t.Fatal(err)
		}
		check, err := s.CheckApproval(ctx, approval.ID)
		if err != nil {
			t.Fatal(err)
		}
		if check.Current || check.Drift == nil || check.Drift.Kind != "device_joined" ||
			check.Drift.LaneID != "north" {
			t.Fatalf("expected device_joined drift, got %+v", check)
		}
		if _, err := s.SubmitApproval(ctx, approval.ID); model.Code(err) != "manifest_drift" {
			t.Fatalf("submit must fail with manifest_drift, got %v", err)
		}
		// The entire batch stays on the original owner and epoch.
		for _, id := range []string{"north", "south"} {
			lane, err := s.Lane(ctx, id)
			if err != nil {
				t.Fatal(err)
			}
			if lane.Owner != model.Legacy || lane.Epoch != 1 {
				t.Fatalf("lane %s moved despite drift: %+v", id, lane)
			}
		}
	})

	t.Run("route change on one lane blocks every lane", func(t *testing.T) {
		s := testStore(t)
		seedLanesAndDevices(t, ctx, s)
		approval, err := s.BindApproval(ctx, draft())
		if err != nil {
			t.Fatal(err)
		}
		// A direct cutover moves south while the approval is pending.
		if _, err := s.Move(ctx, model.Cutover{Operator: "other", Moves: []model.Move{
			{LaneID: "south", FromEpoch: 1, To: model.Modern},
		}}); err != nil {
			t.Fatal(err)
		}
		if _, err := s.SubmitApproval(ctx, approval.ID); model.Code(err) != "manifest_drift" {
			t.Fatalf("submit must fail with manifest_drift, got %v", err)
		}
		north, err := s.Lane(ctx, "north")
		if err != nil {
			t.Fatal(err)
		}
		if north.Owner != model.Legacy || north.Epoch != 1 {
			t.Fatalf("unaffected lane must not move: %+v", north)
		}
		south, err := s.Lane(ctx, "south")
		if err != nil {
			t.Fatal(err)
		}
		if south.Owner != model.Modern || south.Epoch != 2 {
			t.Fatalf("the independently moved lane keeps its own change: %+v", south)
		}
	})

	t.Run("device leaving the lane is drift", func(t *testing.T) {
		s := testStore(t)
		seedLanesAndDevices(t, ctx, s)
		approval, err := s.BindApproval(ctx, draft())
		if err != nil {
			t.Fatal(err)
		}
		// Simulate a device reassignment by moving its row to the other lane.
		if _, err := s.pool.Exec(ctx,
			"UPDATE devices SET lane_id='south' WHERE id='dev-b'"); err != nil {
			t.Fatal(err)
		}
		check, err := s.CheckApproval(ctx, approval.ID)
		if err != nil {
			t.Fatal(err)
		}
		if check.Current || check.Drift == nil || check.Drift.Kind != "device_left" {
			t.Fatalf("expected device_left drift, got %+v", check)
		}
	})

	t.Run("simulator placement change is drift", func(t *testing.T) {
		s := testStore(t)
		seedLanesAndDevices(t, ctx, s)
		approval, err := s.BindApproval(ctx, draft())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.pool.Exec(ctx,
			"UPDATE devices SET simulator='beta' WHERE id='dev-a'"); err != nil {
			t.Fatal(err)
		}
		check, err := s.CheckApproval(ctx, approval.ID)
		if err != nil {
			t.Fatal(err)
		}
		if check.Current || check.Drift == nil || check.Drift.Kind != "device_reassigned" {
			t.Fatalf("expected device_reassigned drift, got %+v", check)
		}
	})
}

func TestApprovalSubmitAppliesUnchangedManifest(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	seedLanesAndDevices(t, ctx, s)
	approval, err := s.BindApproval(ctx, draft())
	if err != nil {
		t.Fatal(err)
	}
	check, err := s.CheckApproval(ctx, approval.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !check.Current || check.Drift != nil {
		t.Fatalf("fresh manifest must be current: %+v", check)
	}
	result, err := s.SubmitApproval(ctx, approval.ID)
	if err != nil {
		t.Fatalf("submit unchanged manifest: %v", err)
	}
	if len(result.Movements) != 2 || !result.Check.Current {
		t.Fatalf("unexpected submit result: %+v", result)
	}
	for _, lane := range result.Movements {
		if lane.To != model.Modern || lane.Epoch != 2 || lane.From != model.Legacy {
			t.Fatalf("unexpected movement: %+v", lane)
		}
	}
	for _, id := range []string{"north", "south"} {
		lane, err := s.Lane(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if lane.Owner != model.Modern || lane.Epoch != 2 {
			t.Fatalf("lane %s did not move atomically: %+v", id, lane)
		}
	}
	movements, err := s.Movements(ctx, "north", 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(movements.Rows) != 1 || movements.Rows[0].Operator != "duty" {
		t.Fatalf("movement history not recorded: %+v", movements.Rows)
	}
}

func TestApprovalSurvivesCommandTrafficAndAbandon(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	seedLanesAndDevices(t, ctx, s)
	approval, err := s.BindApproval(ctx, draft())
	if err != nil {
		t.Fatal(err)
	}

	// Continued issuing and in-flight cleanup change command state but never
	// device membership or route ownership, so the manifest stays current.
	for i, key := range []string{"work-1", "work-2", "work-3"} {
		submission, err := s.Submit(ctx, model.Submit{
			DeviceID: "dev-a", Issuer: "crew-a", Key: key,
			Selector: model.Selector{Class: "cache", Through: int64(10 + i)},
		})
		if err != nil {
			t.Fatalf("issue %s: %v", key, err)
		}
		if _, err := s.Revoke(ctx, submission.Command.ID, model.Revoke{Issuer: "crew-a"}); err != nil {
			t.Fatalf("revoke %s: %v", key, err)
		}
	}
	check, err := s.CheckApproval(ctx, approval.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !check.Current {
		t.Fatalf("command traffic must not invalidate the manifest: %+v", check.Drift)
	}
	if got := approval.ManifestDigest; got == "" {
		t.Fatal("manifest digest missing")
	}

	// Submitting after abandon is rejected and the bound manifest is retained.
	if _, err := s.AbandonApproval(ctx, approval.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SubmitApproval(ctx, approval.ID); model.Code(err) != "conflict" {
		t.Fatalf("abandoned approval must not submit, got %v", err)
	}
	stored, err := s.Approval(ctx, approval.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.ManifestDigest != approval.ManifestDigest || stored.DeviceCount != 3 {
		t.Fatalf("abandon changed the traceable manifest: %+v", stored)
	}
}

func TestApprovalRejectsStaleEpochAtBind(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	seedLanesAndDevices(t, ctx, s)
	_, err := s.BindApproval(ctx, model.ApprovalDraft{Operator: "duty", Moves: []model.Move{
		{LaneID: "north", FromEpoch: 99, To: model.Modern},
	}})
	if model.Code(err) != "stale_epoch" {
		t.Fatalf("bind must reject a wrong expected epoch, got %v", err)
	}
	if _, err := s.BindApproval(ctx, model.ApprovalDraft{Operator: "duty", Moves: []model.Move{
		{LaneID: "missing", FromEpoch: 1, To: model.Modern},
	}}); model.Code(err) != "not_found" {
		t.Fatalf("bind must reject an unknown lane, got %v", err)
	}
}
