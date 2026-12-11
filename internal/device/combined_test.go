package device

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"trailhandoff/internal/model"
)

func combinedSeedStore(t *testing.T) (*Store, string) {
	t.Helper()
	dir := t.TempDir()
	store, err := Open("alpha", dir, true, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	_, err = store.Seed(model.Seed{DeviceID: "multi", Samples: []model.Sample{
		{ID: "cache-1", Class: "cache", Sequence: 1},
		{ID: "cache-2", Class: "cache", Sequence: 5},
		{ID: "cache-far", Class: "cache", Sequence: 100},
		{ID: "arch-1", Class: "archive", Sequence: 2},
		{ID: "arch-2", Class: "archive", Sequence: 9},
		{ID: "log-1", Class: "logs", Sequence: 3},
	}})
	if err != nil {
		t.Fatal(err)
	}
	return store, dir
}

func combinedGrant(order int64, commandNum, tokenNum uint64, limits ...model.ClassLimit) model.Grant {
	return model.Grant{
		CommandID: fmt.Sprintf("%032x", commandNum),
		Token:     fmt.Sprintf("%032x", tokenNum),
		DeviceID:  "multi",
		Simulator: "alpha",
		Order:     order,
		Selector:  model.Selector{Classes: limits},
		GrantSummary: model.GrantSummary{
			Owner: model.Modern, Epoch: 2, Disposition: model.Cleanup, IssuedAt: time.Now(),
		},
	}
}

func TestCombinedCleanupProducesOneCompleteReceipt(t *testing.T) {
	ctx := context.Background()
	store, _ := combinedSeedStore(t)
	defer store.Close()

	grant := combinedGrant(1, 0x11, 0x12,
		model.ClassLimit{Class: "cache", Through: 5},
		model.ClassLimit{Class: "archive", Through: 9},
		model.ClassLimit{Class: "logs", Through: 3},
	)
	receipt, err := store.Apply(ctx, grant)
	if err != nil {
		t.Fatalf("combined apply: %v", err)
	}
	want := []string{"arch-1", "arch-2", "cache-1", "cache-2", "log-1"}
	if len(receipt.Removed) != len(want) {
		t.Fatalf("removed = %v, want %v", receipt.Removed, want)
	}
	for i := range want {
		if receipt.Removed[i] != want[i] {
			t.Fatalf("removed = %v, want sorted union %v", receipt.Removed, want)
		}
	}
	if receipt.Outcome != model.Applied || receipt.Order != 1 || receipt.CommandID != grant.CommandID {
		t.Fatalf("receipt identity/outcome wrong: %+v", receipt)
	}
	if err := receipt.Verify(grant); err != nil {
		t.Fatalf("complete combined receipt fails proof verification: %v", err)
	}
	metrics, err := store.Metrics("multi")
	if err != nil {
		t.Fatal(err)
	}
	if metrics.Order != 1 || metrics.Removed != 5 || metrics.Retained != 1 {
		t.Fatalf("metrics after combined cleanup: %+v", metrics)
	}
	// The untouched high-sequence cache sample survives all ceilings.
	inventory, err := store.Inventory("multi", "", 50)
	if err != nil {
		t.Fatal(err)
	}
	if len(inventory.Samples) != 1 || inventory.Samples[0].ID != "cache-far" {
		t.Fatalf("retained inventory = %+v", inventory.Samples)
	}
	// The physical receipt is independently queryable by command id.
	fetched, err := store.Receipt("multi", grant.CommandID)
	if err != nil || fetched.EffectDigest != receipt.EffectDigest || len(fetched.Removed) != 5 {
		t.Fatalf("physical receipt lookup returned different whole result: %+v %v", fetched, err)
	}
}

func TestCombinedReplayAndReopenReturnOriginalWholeResult(t *testing.T) {
	ctx := context.Background()
	store, dir := combinedSeedStore(t)
	grant := combinedGrant(1, 0x21, 0x22,
		model.ClassLimit{Class: "cache", Through: 10},
		model.ClassLimit{Class: "archive", Through: 10},
	)
	first, err := store.Apply(ctx, grant)
	if err != nil {
		t.Fatal(err)
	}
	wantRemoved := append([]string{}, first.Removed...)

	// A late duplicate physical request returns the original整笔 receipt and
	// records a replay observation instead of re-evaluating or splitting.
	replayed, err := store.Apply(ctx, grant)
	if err != nil {
		t.Fatalf("duplicate apply: %v", err)
	}
	if replayed.EffectDigest != first.EffectDigest ||
		len(replayed.Removed) != len(wantRemoved) ||
		!equalStrings(replayed.Removed, wantRemoved) {
		t.Fatalf("replay changed the whole result: first=%+v replay=%+v", first.Removed, replayed.Removed)
	}
	metrics, _ := store.Metrics("multi")
	if metrics.Replays != 1 {
		t.Fatalf("expected one replay observation, got %+v", metrics)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	// Controlled reopen of the durable journal must rebuild and return the
	// original combined receipt unchanged.
	restored, err := Open("alpha", dir, false, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("reopen journal: %v", err)
	}
	defer restored.Close()
	state, err := restored.Metrics("multi")
	if err != nil {
		t.Fatal(err)
	}
	if state.Order != 1 || state.Removed != 4 || state.Replays != 1 {
		t.Fatalf("reopened state wrong: %+v", state)
	}
	again, err := restored.Receipt("multi", grant.CommandID)
	if err != nil {
		t.Fatalf("receipt after reopen: %v", err)
	}
	if again.EffectDigest != first.EffectDigest || !equalStrings(again.Removed, wantRemoved) {
		t.Fatalf("reopen returned a different result: %+v vs %+v", again.Removed, wantRemoved)
	}
	if err := again.Verify(grant); err != nil {
		t.Fatalf("reopened receipt fails verification: %v", err)
	}
	rows, err := restored.Receipts("multi", 1, 1, 20)
	if err != nil || len(rows.Rows) != 1 {
		t.Fatalf("receipt window after reopen: %+v %v", rows, err)
	}
	if rows.Rows[0].EffectDigest != first.EffectDigest {
		t.Fatal("receipt window does not carry the original receipt")
	}
}

func TestCombinedOrderFollowsPhysicalHead(t *testing.T) {
	ctx := context.Background()
	store, _ := combinedSeedStore(t)
	defer store.Close()

	first := combinedGrant(1, 0x31, 0x32,
		model.ClassLimit{Class: "cache", Through: 5},
		model.ClassLimit{Class: "archive", Through: 9},
	)
	if _, err := store.Apply(ctx, first); err != nil {
		t.Fatal(err)
	}
	// Second combined order only removes what the first left behind.
	second := combinedGrant(2, 0x33, 0x34,
		model.ClassLimit{Class: "cache", Through: 100},
		model.ClassLimit{Class: "archive", Through: 100},
		model.ClassLimit{Class: "logs", Through: 100},
	)
	receipt, err := store.Apply(ctx, second)
	if err != nil {
		t.Fatal(err)
	}
	// The first order covered only cache and archive; the second also covers
	// logs, so it removes the surviving high cache sample and the log sample.
	if len(receipt.Removed) != 2 || receipt.Removed[0] != "cache-far" || receipt.Removed[1] != "log-1" {
		t.Fatalf("second order removed = %v", receipt.Removed)
	}
	metrics, _ := store.Metrics("multi")
	if metrics.Order != 2 || metrics.Removed != 6 || metrics.Retained != 0 {
		t.Fatalf("final metrics wrong: %+v", metrics)
	}

	// An out-of-order grant is rejected before touching the journal head.
	bad := combinedGrant(4, 0x35, 0x36,
		model.ClassLimit{Class: "logs", Through: 1},
		model.ClassLimit{Class: "cache", Through: 1},
	)
	if _, err := store.Apply(ctx, bad); model.Code(err) != "out_of_order" {
		t.Fatalf("expected out_of_order, got %v", err)
	}
}

func TestCombinedWithoutMatchesStillReceipts(t *testing.T) {
	ctx := context.Background()
	store, _ := combinedSeedStore(t)
	defer store.Close()
	// "logs" has its only sample at sequence 3, so a ceiling of 1 matches
	// nothing; "missing" is not present in the seed at all. The combined
	// cleanup must still commit one applied receipt with an empty removal list.
	grant := combinedGrant(1, 0x41, 0x42,
		model.ClassLimit{Class: "logs", Through: 1},
		model.ClassLimit{Class: "missing", Through: 100},
	)
	receipt, err := store.Apply(ctx, grant)
	if err != nil {
		t.Fatal(err)
	}
	if receipt.Outcome != model.Applied || receipt.Removed == nil || len(receipt.Removed) != 0 {
		t.Fatalf("empty-effect receipt wrong: %+v", receipt)
	}
	if err := receipt.Verify(grant); err != nil {
		t.Fatalf("empty-effect receipt fails proof: %v", err)
	}
	fetched, err := store.Receipt("multi", grant.CommandID)
	if err != nil || fetched.EffectDigest != receipt.EffectDigest {
		t.Fatalf("empty receipt not queryable: %+v %v", fetched, err)
	}
	metrics, _ := store.Metrics("multi")
	if metrics.Order != 1 || metrics.Removed != 0 || metrics.Applied != 1 {
		t.Fatalf("metrics for no-match cleanup: %+v", metrics)
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
