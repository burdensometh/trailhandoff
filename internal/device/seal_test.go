package device

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"trailhandoff/internal/model"
)

func grantFor(id, command, token string, order int64, disposition string, through int64) model.Grant {
	return model.Grant{
		CommandID: command, Token: token, DeviceID: id, Simulator: "alpha", Order: order,
		Selector:     model.Selector{Class: "archive", Through: through},
		GrantSummary: model.GrantSummary{Owner: model.Legacy, Epoch: 1, Disposition: disposition, IssuedAt: time.Now()},
	}
}

func sealedSetup(t *testing.T, samples ...model.Sample) (*Store, string, string) {
	t.Helper()
	dir := t.TempDir()
	store, err := Open("alpha", dir, true, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	if len(samples) == 0 {
		samples = []model.Sample{
			{ID: "expired", Class: "archive", Sequence: 1},
			{ID: "retained", Class: "archive", Sequence: 4},
		}
	}
	if _, err := store.Seed(model.Seed{DeviceID: "sample", Samples: samples}); err != nil {
		t.Fatal(err)
	}
	return store, dir, "sample"
}

// commitGrants applies one cleanup grant per order and returns the exact grants
// so duplicate deliveries can repeat the unchanged authorization.
func commitGrants(t *testing.T, store *Store, ctx context.Context, n int64) ([]model.Grant, []model.Receipt) {
	t.Helper()
	grants := make([]model.Grant, 0, n)
	committed := make([]model.Receipt, 0, n)
	for order := int64(1); order <= n; order++ {
		command := strings.Repeat("0", 31) + string(rune('0'+order))
		token := strings.Repeat("1", 31) + string(rune('0'+order))
		g := grantFor("sample", command, token, order, model.Cleanup, 100)
		r, err := store.Apply(ctx, g)
		if err != nil {
			t.Fatalf("apply order %d: %v", order, err)
		}
		grants = append(grants, g)
		committed = append(committed, r)
	}
	return grants, committed
}

func TestSealMovesPrefixAndKeepsReceipts(t *testing.T) {
	ctx := context.Background()
	store, dir, id := sealedSetup(t)
	defer store.Close()
	_, committed := commitGrants(t, store, ctx, 4)

	hotBefore, err := os.ReadFile(filepath.Join(dir, id+suffix))
	if err != nil {
		t.Fatal(err)
	}
	report, err := store.Seal(id, 2)
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	if report.Segment != 1 || report.SealedThrough != 2 || report.Head != 4 || report.Frames != 2 {
		t.Fatalf("unexpected seal report: %+v", report)
	}
	if report.HotBytes >= int64(len(hotBefore)) {
		t.Fatalf("hot journal did not shrink: before=%d after=%d", len(hotBefore), report.HotBytes)
	}

	// Old cleanup and cancellation commands still resolve to the same receipt.
	for order, want := range committed {
		got, err := store.Receipt(id, want.CommandID)
		if err != nil {
			t.Fatalf("receipt order %d after seal: %v", order+1, err)
		}
		if got.EffectDigest != want.EffectDigest || got.Order != want.Order {
			t.Fatalf("receipt entity changed for order %d", order+1)
		}
	}

	// The receipts window spans sealed and hot portions transparently.
	page, err := store.Receipts(id, 1, 4, 10)
	if err != nil {
		t.Fatal(err)
	}
	if page.At != 4 || len(page.Rows) != 4 {
		t.Fatalf("receipt window: %+v", page)
	}
	for i := range page.Rows {
		if page.Rows[i].EffectDigest != committed[i].EffectDigest {
			t.Fatalf("row %d digest mismatch", i)
		}
	}

	// Segment and marker files exist with the expected naming.
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var sawSegment bool
	for _, entry := range entries {
		if strings.Contains(entry.Name(), segPrefix) {
			sawSegment = true
		}
	}
	if !sawSegment {
		t.Fatal("no sealed segment file was created")
	}

	metrics, err := store.Metrics(id)
	if err != nil {
		t.Fatal(err)
	}
	if metrics.Order != 4 || metrics.Segments != 1 || metrics.SealedThrough != 2 ||
		metrics.SealedBytes <= 0 || metrics.JournalBytes != report.HotBytes {
		t.Fatalf("metrics after seal: %+v", metrics)
	}
}

func TestSealAllowsContinuedAppendWithoutRenumbering(t *testing.T) {
	ctx := context.Background()
	store, _, id := sealedSetup(t)
	defer store.Close()
	grants, _ := commitGrants(t, store, ctx, 3)
	if _, err := store.Seal(id, 2); err != nil {
		t.Fatal(err)
	}

	next := grantFor("sample",
		strings.Repeat("0", 31)+"4", strings.Repeat("1", 31)+"4", 4, model.Cleanup, 100)
	r, err := store.Apply(ctx, next)
	if err != nil {
		t.Fatalf("append after seal: %v", err)
	}
	if r.Order != 4 {
		t.Fatalf("new command renumbered: got order %d", r.Order)
	}
	metrics, err := store.Metrics(id)
	if err != nil {
		t.Fatal(err)
	}
	if metrics.Order != 4 {
		t.Fatalf("head reset after seal: %+v", metrics)
	}

	// A duplicate grant for a sealed command replays the original receipt.
	duplicate := grants[0]
	again, err := store.Apply(ctx, duplicate)
	if err != nil {
		t.Fatalf("duplicate sealed grant: %v", err)
	}
	original, err := store.Receipt(id, duplicate.CommandID)
	if err != nil {
		t.Fatal(err)
	}
	if again.EffectDigest != original.EffectDigest {
		t.Fatal("duplicate grant did not claim the old result")
	}
	metrics, _ = store.Metrics(id)
	if metrics.Replays != 1 || metrics.Order != 4 {
		t.Fatalf("replay accounting wrong: %+v", metrics)
	}
}

func TestReopenAfterSealKeepsPrefixAndHead(t *testing.T) {
	ctx := context.Background()
	store, dir, id := sealedSetup(t)
	grants, committed := commitGrants(t, store, ctx, 4)
	if _, err := store.Seal(id, 3); err != nil {
		t.Fatal(err)
	}
	// A late replay of a sealed order lands in the hot journal before shutdown.
	if _, err := store.Apply(ctx, grants[1]); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	restored, err := Open("alpha", dir, false, slog.Default())
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer restored.Close()
	metrics, err := restored.Metrics(id)
	if err != nil {
		t.Fatal(err)
	}
	if metrics.Order != 4 || metrics.SealedThrough != 3 || metrics.Segments != 1 || metrics.Replays != 1 {
		t.Fatalf("state lost across reopen: %+v", metrics)
	}
	for _, want := range committed {
		got, err := restored.Receipt(id, want.CommandID)
		if err != nil || got.EffectDigest != want.EffectDigest {
			t.Fatalf("sealed receipt lost across reopen: %v %+v", err, got)
		}
	}

	// Continuation keeps numbering instead of starting over.
	next := grantFor("sample",
		strings.Repeat("0", 31)+"5", strings.Repeat("1", 31)+"5", 5, model.Cleanup, 100)
	r, err := restored.Apply(ctx, next)
	if err != nil || r.Order != 5 {
		t.Fatalf("append after reopen: %+v %v", r, err)
	}
}

func TestMultipleSealsChainSegments(t *testing.T) {
	ctx := context.Background()
	store, dir, id := sealedSetup(t)
	defer store.Close()
	commitGrants(t, store, ctx, 6)
	first, err := store.Seal(id, 2)
	if err != nil {
		t.Fatal(err)
	}
	second, err := store.Seal(id, 4)
	if err != nil {
		t.Fatalf("second seal: %v", err)
	}
	if first.Segment != 1 || second.Segment != 2 || second.SealedThrough != 4 {
		t.Fatalf("segment numbering wrong: %+v %+v", first, second)
	}
	third, err := store.Seal(id, 6)
	if err != nil {
		t.Fatalf("third seal: %v", err)
	}
	if third.Segment != 3 {
		t.Fatalf("third segment number: %+v", third)
	}
	metrics, _ := store.Metrics(id)
	if metrics.Segments != 3 || metrics.SealedThrough != 6 || metrics.Order != 6 {
		t.Fatalf("metrics: %+v", metrics)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var segments int
	for _, entry := range entries {
		if strings.Contains(entry.Name(), segPrefix) {
			segments++
		}
	}
	if segments != 3 {
		t.Fatalf("found %d segment files, want 3", segments)
	}
	// Reopen and verify every receipt survives all three segments.
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	restored, err := Open("alpha", dir, false, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	for order := int64(1); order <= 6; order++ {
		command := strings.Repeat("0", 31) + string(rune('0'+order))
		if _, err := restored.Receipt(id, command); err != nil {
			t.Fatalf("order %d unreadable after chained reopen: %v", order, err)
		}
	}
}

func TestSealRejectsInvalidBoundaries(t *testing.T) {
	ctx := context.Background()
	store, _, id := sealedSetup(t)
	defer store.Close()
	commitGrants(t, store, ctx, 2)

	if _, err := store.Seal(id, 0); model.Code(err) != "invalid" {
		t.Fatalf("seal through zero: %v", err)
	}
	if _, err := store.Seal(id, 5); model.Code(err) != "invalid" {
		t.Fatalf("seal ahead of head: %v", err)
	}
	if _, err := store.Seal(id, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Seal(id, 1); model.Code(err) != "conflict" {
		t.Fatalf("re-seal same prefix: %v", err)
	}
}

func TestSealRejectsInterleavedLateReplay(t *testing.T) {
	ctx := context.Background()
	store, _, id := sealedSetup(t)
	defer store.Close()
	first := grantFor("sample",
		strings.Repeat("0", 31)+"1", strings.Repeat("1", 31)+"1", 1, model.Cleanup, 1)
	if _, err := store.Apply(ctx, first); err != nil {
		t.Fatal(err)
	}
	second := grantFor("sample",
		strings.Repeat("0", 31)+"2", strings.Repeat("1", 31)+"2", 2, model.Cleanup, 100)
	if _, err := store.Apply(ctx, second); err != nil {
		t.Fatal(err)
	}
	// A duplicate of order 1 arrives after order 2 committed.
	if _, err := store.Apply(ctx, first); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Seal(id, 1); model.Code(err) != "conflict" {
		t.Fatalf("seal across an interleaved replay should be rejected: %v", err)
	}
	// Sealing through the settled head still works: the last frame at order 2
	// is the command frame, so the boundary is a clean command boundary.
	report, err := store.Seal(id, 2)
	if err != nil {
		t.Fatalf("seal at settled head: %v", err)
	}
	if report.SealedThrough != 2 {
		t.Fatalf("report: %+v", report)
	}
}

func TestOfflineInspectionFollowsSegments(t *testing.T) {
	ctx := context.Background()
	store, dir, id := sealedSetup(t)
	_, committed := commitGrants(t, store, ctx, 4)
	if _, err := store.Seal(id, 2); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	offline, err := OpenOffline(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer offline.Close()
	var orders []int64
	report, err := offline.Inspect(ctx, id, func(receipt model.Receipt) error {
		orders = append(orders, receipt.Order)
		return nil
	})
	if err != nil {
		t.Fatalf("offline inspect: %v", err)
	}
	if report.Head != 4 || report.SealedThrough != 2 || report.Segments != 1 || report.Tail != 0 {
		t.Fatalf("inspection: %+v", report)
	}
	if len(orders) != 4 || orders[0] != 1 || orders[3] != 4 {
		t.Fatalf("receipt stream: %v", orders)
	}

	// Export window must include receipts living only in the sealed segment.
	buffer := &lineBuffer{}
	if err := offline.Export(ctx, id, 1, 2, buffer); err != nil {
		t.Fatal(err)
	}
	exported := buffer.receipts(t)
	if len(exported) != 2 || exported[0].EffectDigest != committed[0].EffectDigest ||
		exported[1].EffectDigest != committed[1].EffectDigest {
		t.Fatalf("exported sealed window: %+v", exported)
	}
}

func TestReopenRecoversSealedPrefix(t *testing.T) {
	ctx := context.Background()
	store, dir, id := sealedSetup(t)
	_, committed := commitGrants(t, store, ctx, 3)
	if _, err := store.Seal(id, 2); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	restored, err := Open("alpha", dir, false, slog.Default())
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer restored.Close()
	metrics, err := restored.Metrics(id)
	if err != nil {
		t.Fatal(err)
	}
	if metrics.Order != 3 || metrics.SealedThrough != 2 || metrics.Segments != 1 {
		t.Fatalf("recovery: %+v", metrics)
	}
	for _, want := range committed {
		if _, err := restored.Receipt(id, want.CommandID); err != nil {
			t.Fatalf("receipt lost: %v", err)
		}
	}
}

func TestSealConcurrentAppendsDoNotBlockOrLoseData(t *testing.T) {
	ctx := context.Background()
	store, _, id := sealedSetup(t,
		model.Sample{ID: "s1", Class: "archive", Sequence: 1},
		model.Sample{ID: "s2", Class: "archive", Sequence: 2},
		model.Sample{ID: "s3", Class: "archive", Sequence: 3},
	)
	defer store.Close()
	commitGrants(t, store, ctx, 3)

	done := make(chan error, 1)
	go func() {
		_, sealErr := store.Seal(id, 2)
		done <- sealErr
	}()
	// Appends must make progress while (or shortly after) the seal runs.
	committedAfter := make([]model.Receipt, 0, 3)
	for order := int64(4); order <= 6; order++ {
		command := strings.Repeat("0", 31) + string(rune('0'+order))
		token := strings.Repeat("1", 31) + string(rune('0'+order))
		r, err := store.Apply(ctx, grantFor("sample", command, token, order, model.Cleanup, 100))
		if err != nil {
			t.Fatalf("concurrent append %d: %v", order, err)
		}
		committedAfter = append(committedAfter, r)
	}
	if err := <-done; err != nil {
		t.Fatalf("seal under appends: %v", err)
	}
	metrics, _ := store.Metrics(id)
	if metrics.Order != 6 || metrics.SealedThrough != 2 {
		t.Fatalf("final state: %+v", metrics)
	}
	for _, want := range committedAfter {
		if _, err := store.Receipt(id, want.CommandID); err != nil {
			t.Fatalf("post-seal append receipt missing: %v", err)
		}
	}
}

func TestTamperedSegmentIsRejected(t *testing.T) {
	ctx := context.Background()
	store, dir, id := sealedSetup(t)
	commitGrants(t, store, ctx, 3)
	if _, err := store.Seal(id, 2); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	segmentPath := filepath.Join(dir, segmentName(id, 1))
	data, err := os.ReadFile(segmentPath)
	if err != nil {
		t.Fatal(err)
	}
	// Flip a byte inside a frame body while keeping length and newline shape.
	tampered := append([]byte(nil), data...)
	pos := len(tampered) - 2
	tampered[pos] = tampered[pos] ^ 0x01
	if err := os.WriteFile(segmentPath, tampered, 0600); err != nil {
		t.Fatal(err)
	}
	restored, err := Open("alpha", dir, false, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	// Cells recover lazily on first access; the tampered prefix must surface as
	// an unavailable journal rather than silently serving forged state.
	if _, err := restored.Metrics(id); err == nil {
		t.Fatal("tampered sealed segment was accepted on reopen")
	}
}

func TestCancelledReceiptSurvivesSeal(t *testing.T) {
	ctx := context.Background()
	store, _, id := sealedSetup(t)
	defer store.Close()
	cleanup := grantFor("sample",
		strings.Repeat("0", 31)+"1", strings.Repeat("1", 31)+"1", 1, model.Cleanup, 1)
	applied, err := store.Apply(ctx, cleanup)
	if err != nil {
		t.Fatal(err)
	}
	cancel := grantFor("sample",
		strings.Repeat("0", 31)+"2", strings.Repeat("1", 31)+"2", 2, model.Cancel, 100)
	cancelled, err := store.Apply(ctx, cancel)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Seal(id, 2); err != nil {
		t.Fatal(err)
	}
	gotApplied, err := store.Receipt(id, applied.CommandID)
	if err != nil || gotApplied.EffectDigest != applied.EffectDigest {
		t.Fatalf("applied receipt: %v", err)
	}
	gotCancelled, err := store.Receipt(id, cancelled.CommandID)
	if err != nil || gotCancelled.Outcome != model.Cancelled ||
		gotCancelled.EffectDigest != cancelled.EffectDigest {
		t.Fatalf("cancelled receipt: %+v %v", gotCancelled, err)
	}
	metrics, _ := store.Metrics(id)
	if metrics.Applied != 1 || metrics.Cancelled != 1 {
		t.Fatalf("metrics: %+v", metrics)
	}
}

func TestSealThenPartialTailIsRepaired(t *testing.T) {
	ctx := context.Background()
	store, dir, id := sealedSetup(t)
	defer store.Close()
	commitGrants(t, store, ctx, 3)
	if _, err := store.Seal(id, 2); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	hotPath := filepath.Join(dir, id+suffix)
	file, err := os.OpenFile(hotPath, os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		t.Fatal(err)
	}
	tail := []byte("incomplete")
	if _, err := file.Write(tail); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	restored, err := Open("alpha", dir, false, slog.Default())
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer restored.Close()
	metrics, err := restored.Metrics(id)
	if err != nil {
		t.Fatal(err)
	}
	if metrics.TailRecovered != int64(len(tail)) || metrics.SealedThrough != 2 || metrics.Order != 3 {
		t.Fatalf("tail recovery: %+v", metrics)
	}
	// Prefix receipts remain queryable after the partial-tail repair.
	command1 := strings.Repeat("0", 31) + "1"
	if _, err := restored.Receipt(id, command1); err != nil {
		t.Fatalf("sealed receipt after tail repair: %v", err)
	}
}

func TestSealedSegmentCarriesReplayFrames(t *testing.T) {
	ctx := context.Background()
	store, dir, id := sealedSetup(t)
	grants, _ := commitGrants(t, store, ctx, 3)
	// Re-delivery of order 1 before sealing: the replay frame must travel into
	// the sealed segment and still count as a replay after reopen.
	if _, err := store.Apply(ctx, grants[0]); err != nil {
		t.Fatal(err)
	}
	report, err := store.Seal(id, 3)
	if err != nil {
		t.Fatalf("seal with replay in prefix: %v", err)
	}
	if report.Frames != 4 { // 3 command frames + 1 replay frame
		t.Fatalf("expected 4 sealed frames, got %d", report.Frames)
	}
	metrics, _ := store.Metrics(id)
	if metrics.Replays != 1 {
		t.Fatalf("live replay count: %+v", metrics)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	restored, err := Open("alpha", dir, false, slog.Default())
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer restored.Close()
	metrics, _ = restored.Metrics(id)
	if metrics.Replays != 1 || metrics.Order != 3 || metrics.SealedThrough != 3 {
		t.Fatalf("replay lost across reopen: %+v", metrics)
	}
	// Offline inspection must also account for the sealed replay frame.
	if err := restored.Close(); err != nil {
		t.Fatal(err)
	}
	offline, err := OpenOffline(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer offline.Close()
	inspection, err := offline.Inspect(ctx, id, nil)
	if err != nil {
		t.Fatalf("offline: %v", err)
	}
	if inspection.Replays != 1 || inspection.Head != 3 || inspection.Segments != 1 {
		t.Fatalf("offline replay accounting: %+v", inspection)
	}
}

func TestSealKeepsInventorySnapshot(t *testing.T) {
	ctx := context.Background()
	store, dir, id := sealedSetup(t,
		model.Sample{ID: "a", Class: "archive", Sequence: 1},
		model.Sample{ID: "b", Class: "archive", Sequence: 2},
		model.Sample{ID: "c", Class: "archive", Sequence: 3},
	)
	defer store.Close()
	// First cleanup removes sample "a" (through=1).
	g1 := grantFor("sample",
		strings.Repeat("0", 31)+"1", strings.Repeat("1", 31)+"1", 1, model.Cleanup, 1)
	r1, err := store.Apply(ctx, g1)
	if err != nil {
		t.Fatal(err)
	}
	if len(r1.Removed) != 1 || r1.Removed[0] != "a" {
		t.Fatalf("unexpected removal: %+v", r1)
	}
	if _, err := store.Seal(id, 1); err != nil {
		t.Fatal(err)
	}
	// Second cleanup after the seal removes the remaining samples.
	g2 := grantFor("sample",
		strings.Repeat("0", 31)+"2", strings.Repeat("1", 31)+"2", 2, model.Cleanup, 3)
	if _, err := store.Apply(ctx, g2); err != nil {
		t.Fatal(err)
	}
	inventory, err := store.Inventory(id, "", 50)
	if err != nil {
		t.Fatal(err)
	}
	if len(inventory.Samples) != 0 || inventory.AppliedThrough != 2 {
		t.Fatalf("inventory after sealed removal: %+v", inventory)
	}
	// Reopen and confirm retained/removed accounting survives.
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	restored, err := Open("alpha", dir, false, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	metrics, _ := restored.Metrics(id)
	if metrics.Removed != 3 || metrics.Retained != 0 || metrics.Order != 2 {
		t.Fatalf("inventory accounting across reopen: %+v", metrics)
	}
}

func TestPrefixDigestMatchesBetweenLiveAndOffline(t *testing.T) {
	ctx := context.Background()
	store, dir, id := sealedSetup(t)
	grants, _ := commitGrants(t, store, ctx, 2)
	// Replay of order 1 while order 1-2 are still the only frames: it seals
	// cleanly into segment one.
	if _, err := store.Apply(ctx, grants[0]); err != nil {
		t.Fatal(err)
	}
	first, err := store.Seal(id, 2)
	if err != nil {
		t.Fatal(err)
	}
	// More commands, then a replay of a sealed order landing in the hot tail.
	more, _ := commitGrantsHead(t, store, ctx, 5)
	if _, err := store.Apply(ctx, grants[1]); err != nil {
		t.Fatal(err)
	}
	second, err := store.Seal(id, 4)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	offline, err := OpenOffline(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer offline.Close()
	inspection, err := offline.Inspect(ctx, id, nil)
	if err != nil {
		t.Fatalf("offline inspect: %v", err)
	}
	if inspection.Segments != 2 || inspection.SealedThrough != 4 || inspection.Head != 5 {
		t.Fatalf("inspection shape: %+v", inspection)
	}
	if inspection.PrefixDigest != second.PrefixDigest {
		t.Fatalf("prefix digest mismatch: offline=%s live=%s",
			inspection.PrefixDigest, second.PrefixDigest)
	}
	if first.PrefixDigest == second.PrefixDigest {
		t.Fatal("prefix digest did not advance across segments")
	}
	_ = more
}

// commitGrantsHead appends orders continuing from the current head up to head.
func commitGrantsHead(t *testing.T, store *Store, ctx context.Context, head int64) ([]model.Grant, []model.Receipt) {
	t.Helper()
	metrics, err := store.Metrics("sample")
	if err != nil {
		t.Fatal(err)
	}
	var grants []model.Grant
	var receipts []model.Receipt
	for order := metrics.Order + 1; order <= head; order++ {
		command := strings.Repeat("0", 31) + string(rune('0'+order))
		token := strings.Repeat("1", 31) + string(rune('0'+order))
		g := grantFor("sample", command, token, order, model.Cleanup, 100)
		r, err := store.Apply(ctx, g)
		if err != nil {
			t.Fatalf("apply order %d: %v", order, err)
		}
		grants = append(grants, g)
		receipts = append(receipts, r)
	}
	return grants, receipts
}

func TestUnsealedJournalKeepsLegacyDigestShape(t *testing.T) {
	ctx := context.Background()
	store, dir, id := sealedSetup(t)
	commitGrants(t, store, ctx, 3)
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	offline, err := OpenOffline(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer offline.Close()
	inspection, err := offline.Inspect(ctx, id, nil)
	if err != nil {
		t.Fatal(err)
	}
	// No segments: the prefix digest is just the hash of all hot-journal frames.
	if inspection.Segments != 0 || inspection.SealedThrough != 0 || inspection.Head != 3 {
		t.Fatalf("unexpected unsealed inspection: %+v", inspection)
	}
	hot, err := os.ReadFile(filepath.Join(dir, id+suffix))
	if err != nil {
		t.Fatal(err)
	}
	want := model.Digest(hot)
	if inspection.PrefixDigest != want {
		t.Fatalf("legacy digest changed: got %s want %s", inspection.PrefixDigest, want)
	}
}

func TestRecoveryCompletesInterruptedSealSwap(t *testing.T) {
	ctx := context.Background()
	store, dir, id := sealedSetup(t)
	grants, committed := commitGrants(t, store, ctx, 4)
	// A late replay of order 1 recorded before sealing.
	if _, err := store.Apply(ctx, grants[0]); err != nil {
		t.Fatal(err)
	}
	// Seal through the full head so the replay frame is carried inside the
	// segment rather than stranded in the hot tail.
	if _, err := store.Seal(id, 4); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	// Simulate the crash window: the segment file is durable, but the hot
	// journal still holds the full pre-swap prefix (no marker). Rebuild the hot
	// file as seed + every original frame, which is the pre-rewrite shape.
	hotPath := filepath.Join(dir, id+suffix)
	segmentPath := filepath.Join(dir, segmentName(id, 1))
	segment, err := os.ReadFile(segmentPath)
	if err != nil {
		t.Fatal(err)
	}
	// Extract the segment's data frames (after its header) to reconstruct.
	headerEnd := bytes.IndexByte(segment, '\n') + 1
	dataFrames := segment[headerEnd:]
	seedLine := firstLine(t, hotPath)
	// Pre-swap hot journal = seed + all original data frames (the segment now
	// duplicates them, which is exactly the interrupted-swap window). There is
	// no surviving tail because sealing ran through the full head.
	preSwap := append(append([]byte{}, seedLine...), dataFrames...)
	if err := os.WriteFile(hotPath, preSwap, 0600); err != nil {
		t.Fatal(err)
	}

	restored, err := Open("alpha", dir, false, slog.Default())
	if err != nil {
		t.Fatalf("reopen should complete the pending swap: %v", err)
	}
	defer restored.Close()
	metrics, err := restored.Metrics(id)
	if err != nil {
		t.Fatal(err)
	}
	if metrics.Order != 4 || metrics.SealedThrough != 4 || metrics.Segments != 1 ||
		metrics.Replays != 1 {
		t.Fatalf("pending-swap recovery state: %+v", metrics)
	}
	for _, want := range committed {
		got, err := restored.Receipt(id, want.CommandID)
		if err != nil || got.EffectDigest != want.EffectDigest {
			t.Fatalf("receipt after pending-swap recovery: %v", err)
		}
	}
	// Continuation still numbers from the head, never from one.
	next := grantFor("sample",
		strings.Repeat("0", 31)+"5", strings.Repeat("1", 31)+"5", 5, model.Cleanup, 100)
	r, err := restored.Apply(ctx, next)
	if err != nil || r.Order != 5 {
		t.Fatalf("append after pending-swap recovery: %+v %v", r, err)
	}
}

func firstLine(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	end := bytes.IndexByte(data, '\n') + 1
	return data[:end]
}

func splitFrames(data []byte) [][]byte {
	var frames [][]byte
	for len(data) > 0 {
		end := bytes.IndexByte(data, '\n')
		if end < 0 {
			break
		}
		frames = append(frames, data[:end+1])
		data = data[end+1:]
	}
	return frames
}

func joinFrames(frames [][]byte) []byte {
	var out []byte
	for _, f := range frames {
		out = append(out, f...)
	}
	return out
}

func TestPendingSealRecoveryPreservesHotTail(t *testing.T) {
	ctx := context.Background()
	store, dir, id := sealedSetup(t)
	_, committed := commitGrants(t, store, ctx, 5)
	// Seal only through order 3, leaving orders 4-5 in the hot tail.
	if _, err := store.Seal(id, 3); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	hotPath := filepath.Join(dir, id+suffix)
	segmentPath := filepath.Join(dir, segmentName(id, 1))
	segment, err := os.ReadFile(segmentPath)
	if err != nil {
		t.Fatal(err)
	}
	headerEnd := bytes.IndexByte(segment, '\n') + 1
	seedLine := firstLine(t, hotPath)
	// Recover the pre-swap tail (orders 4-5) from the current marker layout.
	current, err := os.ReadFile(hotPath)
	if err != nil {
		t.Fatal(err)
	}
	currentFrames := splitFrames(current)
	tail := joinFrames(currentFrames[2:]) // skip seed, marker
	// Pre-swap shape: seed + sealed data frames + surviving tail, plus a partial
	// trailing frame the crash left behind.
	preSwap := append(append(append([]byte{}, seedLine...), segment[headerEnd:]...), tail...)
	preSwap = append(preSwap, []byte("partial-bytes")...)
	if err := os.WriteFile(hotPath, preSwap, 0600); err != nil {
		t.Fatal(err)
	}
	restored, err := Open("alpha", dir, false, slog.Default())
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer restored.Close()
	metrics, err := restored.Metrics(id)
	if err != nil {
		t.Fatal(err)
	}
	if metrics.Order != 5 || metrics.SealedThrough != 3 || metrics.Segments != 1 {
		t.Fatalf("recovery state: %+v", metrics)
	}
	if metrics.TailRecovered != int64(len("partial-bytes")) {
		t.Fatalf("partial tail not repaired: %+v", metrics)
	}
	for _, want := range committed {
		if _, err := restored.Receipt(id, want.CommandID); err != nil {
			t.Fatalf("receipt lost across compound recovery: %v", err)
		}
	}
	next := grantFor("sample",
		strings.Repeat("0", 31)+"6", strings.Repeat("1", 31)+"6", 6, model.Cleanup, 100)
	r, err := restored.Apply(ctx, next)
	if err != nil || r.Order != 6 {
		t.Fatalf("append after compound recovery: %+v %v", r, err)
	}
}

func TestStaleTempFilesDoNotBlockReopen(t *testing.T) {
	ctx := context.Background()
	store, dir, id := sealedSetup(t)
	commitGrants(t, store, ctx, 3)
	if _, err := store.Seal(id, 2); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	// Simulate temp files abandoned by crashes mid-seal, including one belonging
	// to a different device that must never be swept by this device's seal.
	foreign := segTempPref + "other-device-keep"
	leftovers := []string{
		deviceTempPattern(id, segTempPref) + "abc",
		deviceTempPattern(id, hotTempPref) + "def",
		foreign,
	}
	for _, name := range leftovers {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("junk\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	restored, err := Open("alpha", dir, false, slog.Default())
	if err != nil {
		t.Fatalf("reopen with stale temps: %v", err)
	}
	defer restored.Close()
	metrics, err := restored.Metrics(id)
	if err != nil || metrics.Order != 3 || metrics.SealedThrough != 2 {
		t.Fatalf("state with stale temps: %+v %v", metrics, err)
	}
	// A later seal sweeps the abandoned temp files.
	next := grantFor("sample",
		strings.Repeat("0", 31)+"4", strings.Repeat("1", 31)+"4", 4, model.Cleanup, 100)
	if _, err := restored.Apply(ctx, next); err != nil {
		t.Fatal(err)
	}
	if _, err := restored.Seal(id, 3); err != nil {
		t.Fatalf("seal after stale temps: %v", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, deviceTempPattern(id, segTempPref)) ||
			strings.HasPrefix(name, deviceTempPattern(id, hotTempPref)) {
			t.Fatalf("stale temp not swept: %s", name)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, foreign)); err != nil {
		t.Fatalf("foreign device temp file was wrongly removed: %v", err)
	}
}

func TestReplayAcrossSegmentBoundary(t *testing.T) {
	ctx := context.Background()
	store, dir, id := sealedSetup(t)
	grants, _ := commitGrants(t, store, ctx, 6)
	// First segment covers orders 1-3.
	if _, err := store.Seal(id, 3); err != nil {
		t.Fatal(err)
	}
	// Orders 4-6 commit, then a duplicate of order 1 (in the first segment)
	// lands in the hot tail and gets sealed into the second segment.
	if _, err := store.Apply(ctx, grants[0]); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Seal(id, 6); err != nil {
		t.Fatalf("second seal with cross-segment replay: %v", err)
	}
	metrics, _ := store.Metrics(id)
	if metrics.Segments != 2 || metrics.SealedThrough != 6 || metrics.Replays != 1 {
		t.Fatalf("live state: %+v", metrics)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	restored, err := Open("alpha", dir, false, slog.Default())
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer restored.Close()
	metrics, _ = restored.Metrics(id)
	if metrics.Segments != 2 || metrics.SealedThrough != 6 || metrics.Order != 6 ||
		metrics.Replays != 1 {
		t.Fatalf("cross-segment replay recovery: %+v", metrics)
	}
	// The original receipt for the replayed command is still the same entity.
	got, err := restored.Receipt(id, grants[0].CommandID)
	if err != nil {
		t.Fatal(err)
	}
	original := grants[0]
	_ = original
	if got.CommandID != grants[0].CommandID || got.Order != 1 {
		t.Fatalf("receipt identity changed: %+v", got)
	}
}

// lineBuffer collects JSON-encoded export lines.
type lineBuffer struct {
	data []byte
}

func (b *lineBuffer) Write(p []byte) (int, error) {
	b.data = append(b.data, p...)
	return len(p), nil
}

func (b *lineBuffer) receipts(t *testing.T) []model.Receipt {
	t.Helper()
	var out []model.Receipt
	for _, line := range strings.Split(strings.TrimSpace(string(b.data)), "\n") {
		var exported JournalExport
		if err := json.Unmarshal([]byte(line), &exported); err != nil {
			t.Fatal(err)
		}
		if exported.Receipt != nil {
			out = append(out, *exported.Receipt)
		}
	}
	return out
}
