package ledger

import (
	"context"
	"errors"
	"os"
	"strconv"
	"testing"
	"time"

	"trailhandoff/internal/model"
)

// TestDispatchGroupHandover is a database-backed regression test. It only runs
// when TRAIL_TEST_DSN points at a PostgreSQL instance; the Docker check build
// runs `go test ./...` without a database and therefore skips it.
func TestDispatchGroupHandover(t *testing.T) {
	dsn := os.Getenv("TRAIL_TEST_DSN")
	if dsn == "" {
		t.Skip("TRAIL_TEST_DSN not set; skipping ledger integration test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	store, err := Open(ctx, dsn)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer store.Close()

	suffix := strconv.FormatInt(time.Now().UnixNano(), 10)
	groupID := "tg-" + suffix
	laneID := "tl-" + suffix
	deviceID := "td-" + suffix
	oldSeat := "day-" + suffix
	newSeat := "night-" + suffix
	lateSeat := "late-" + suffix
	independent := "crew-" + suffix

	t.Cleanup(func() {
		bg := context.Background()
		_, _ = store.pool.Exec(bg, "DELETE FROM history WHERE command_id IN (SELECT id FROM commands WHERE device_id=$1)", deviceID)
		_, _ = store.pool.Exec(bg, "DELETE FROM commands WHERE device_id=$1", deviceID)
		_, _ = store.pool.Exec(bg, "DELETE FROM group_handovers WHERE group_id=$1", groupID)
		_, _ = store.pool.Exec(bg, "DELETE FROM dispatch_groups WHERE id=$1", groupID)
		_, _ = store.pool.Exec(bg, "DELETE FROM devices WHERE id=$1", deviceID)
		_, _ = store.pool.Exec(bg, "DELETE FROM lanes WHERE id=$1", laneID)
	})

	if _, err := store.RegisterLane(ctx, model.LaneInput{ID: laneID, Owner: model.Legacy}); err != nil {
		t.Fatalf("register lane: %v", err)
	}
	if _, err := store.RegisterDevice(ctx, model.DeviceInput{
		ID: deviceID, LaneID: laneID, Simulator: "alpha",
	}); err != nil {
		t.Fatalf("register device: %v", err)
	}

	submit := func(issuer, key string) (model.Submission, error) {
		return store.Submit(ctx, model.Submit{
			DeviceID: deviceID, Issuer: issuer, Key: key,
			Selector: model.Selector{Class: "cache", Through: 100},
		})
	}

	first, err := submit(oldSeat, "retry-key")
	if err != nil {
		t.Fatalf("old seat submit: %v", err)
	}
	originalID := first.Command.ID
	if first.Command.Order != 1 || first.Command.Issuer != oldSeat {
		t.Fatalf("unexpected original command: %+v", first.Command)
	}

	ho, err := store.Handover(ctx, groupID, model.HandoverInput{
		Operator: "lead", From: oldSeat, To: newSeat,
	})
	if err != nil {
		t.Fatalf("first handover: %v", err)
	}
	if ho.Version != 1 || ho.Replayed || ho.Group.ActiveIssuer != newSeat {
		t.Fatalf("unexpected handover result: %+v", ho)
	}
	dup, err := store.Handover(ctx, groupID, model.HandoverInput{
		Operator: "lead", From: oldSeat, To: newSeat,
	})
	if err != nil {
		t.Fatalf("duplicate handover: %v", err)
	}
	if !dup.Replayed || dup.Group.Version != 1 {
		t.Fatalf("duplicate handover must be idempotent: %+v", dup)
	}

	retry, err := submit(newSeat, "retry-key")
	if err != nil {
		t.Fatalf("new seat retry: %v", err)
	}
	if !retry.Replayed || retry.Command.ID != originalID || retry.Command.Order != 1 ||
		retry.Command.Issuer != oldSeat || retry.Group != groupID ||
		retry.Authority != model.AuthorityActive || retry.ResolvedIssuer != oldSeat {
		t.Fatalf("cross-handover retry did not resolve the original: %+v", retry)
	}

	if _, err := store.Revoke(ctx, originalID, model.Revoke{Issuer: newSeat}); err != nil {
		t.Fatalf("successor revoke: %v", err)
	}
	got, err := store.Command(ctx, originalID)
	if err != nil {
		t.Fatalf("read command: %v", err)
	}
	if got.Status != model.RevokePending {
		t.Fatalf("expected revoke_pending, got %s", got.Status)
	}

	_, err = submit(oldSeat, "new-after-handover")
	var problem *model.Problem
	if !errors.As(err, &problem) || problem.Code != "authority_transferred" {
		t.Fatalf("old seat new work must be fenced with authority_transferred, got %v", err)
	}

	ind, err := submit(independent, "own-key")
	if err != nil {
		t.Fatalf("independent channel submit: %v", err)
	}
	if ind.Group != independent || ind.Authority != model.AuthorityIndependent || ind.Command.Order != 2 {
		t.Fatalf("independent channel must keep legacy semantics: %+v", ind)
	}
	if _, err := store.Revoke(ctx, ind.Command.ID, model.Revoke{Issuer: independent}); err != nil {
		t.Fatalf("independent issuer revoke: %v", err)
	}
	if _, err := store.Revoke(ctx, ind.Command.ID, model.Revoke{Issuer: newSeat}); err == nil {
		t.Fatal("group authority must not revoke an independent channel command")
	} else if code := model.Code(err); code != "forbidden" {
		t.Fatalf("expected forbidden cross-channel revoke, got %s", code)
	}

	second, err := store.Handover(ctx, groupID, model.HandoverInput{
		Operator: "lead", From: newSeat, To: lateSeat, IdempotencyKey: "hop-2-" + suffix,
	})
	if err != nil {
		t.Fatalf("second handover: %v", err)
	}
	if second.Version != 2 || second.Group.Version != 2 {
		t.Fatalf("second handover must advance to revision 2: %+v", second)
	}
	if _, err := submit(newSeat, "night-new"); err == nil || model.Code(err) != "authority_transferred" {
		t.Fatalf("superseded successor must be fenced, got %v", err)
	}
	lateRetry, err := submit(lateSeat, "retry-key")
	if err != nil {
		t.Fatalf("late seat retry: %v", err)
	}
	if lateRetry.Command.ID != originalID || !lateRetry.Replayed {
		t.Fatalf("latest seat must resolve original command: %+v", lateRetry)
	}
	lateNew, err := submit(lateSeat, "late-new")
	if err != nil {
		t.Fatalf("latest seat new work: %v", err)
	}
	if lateNew.Command.Order != 3 || lateNew.Group != groupID {
		t.Fatalf("latest seat new command must join group namespace at order 3: %+v", lateNew.Command)
	}

	stale, err := store.Handover(ctx, groupID, model.HandoverInput{
		Operator: "lead", From: oldSeat, To: "someone-else-" + suffix,
	})
	if err == nil || model.Code(err) != "stale_authority" {
		t.Fatalf("stale handover must be rejected, got %+v %v", stale, err)
	}

	page, err := store.Handovers(ctx, groupID, 0, 50)
	if err != nil {
		t.Fatalf("list handovers: %v", err)
	}
	if len(page.Rows) != 2 || page.Rows[0].Version != 1 || page.Rows[1].Version != 2 {
		t.Fatalf("handover ledger must retain two rows: %+v", page.Rows)
	}
	group, err := store.Group(ctx, groupID)
	if err != nil {
		t.Fatalf("read group: %v", err)
	}
	if group.ActiveIssuer != lateSeat || group.Version != 2 {
		t.Fatalf("group state after repeated handovers wrong: %+v", group)
	}
}
