package device

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"trailhandoff/internal/model"
)

func setup(t *testing.T) (*Store, string, model.Grant) {
	t.Helper()
	dir := t.TempDir()
	store, err := Open("alpha", dir, true, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	_, err = store.Seed(model.Seed{DeviceID: "sample", Samples: []model.Sample{
		{ID: "expired", Class: "archive", Sequence: 1},
		{ID: "retained", Class: "archive", Sequence: 4},
	}})
	if err != nil {
		t.Fatal(err)
	}
	g := model.Grant{CommandID: "00000000000000000000000000000001", Token: "00000000000000000000000000000002",
		DeviceID: "sample", Simulator: "alpha", Order: 1, Selector: model.Selector{Class: "archive", Through: 1},
		GrantSummary: model.GrantSummary{Owner: model.Legacy, Epoch: 1, Disposition: model.Cleanup, IssuedAt: time.Now()}}
	return store, dir, g
}

func TestReopenKeepsReceiptAndReplays(t *testing.T) {
	ctx := context.Background()
	store, dir, grant := setup(t)
	applied, err := store.Apply(ctx, grant)
	if err != nil {
		t.Fatal(err)
	}
	if len(applied.Removed) != 1 || applied.Removed[0] != "expired" {
		t.Fatalf("wrong physical effect: %+v", applied)
	}
	repeated, err := store.Apply(ctx, grant)
	if err != nil || repeated.EffectDigest != applied.EffectDigest {
		t.Fatalf("replay: %+v %v", repeated, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(filepath.Join(dir, "sample.trail"), os.O_WRONLY|os.O_APPEND, 0600)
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
	inspection, err := OpenOffline(dir)
	if err != nil {
		t.Fatal(err)
	}
	report, err := inspection.Inspect(ctx, "sample", nil)
	if err != nil || report.Tail != int64(len(tail)) || report.Head != 1 || report.Replays != 1 {
		t.Fatalf("offline inspection: %+v %v", report, err)
	}
	if err := inspection.Close(); err != nil {
		t.Fatal(err)
	}
	restored, err := Open("alpha", dir, false, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	state, err := restored.Metrics("sample")
	if err != nil || state.TailRecovered != int64(len(tail)) || state.Retained != 1 ||
		state.Order != 1 || state.Replays != 1 {
		t.Fatalf("recovery: %+v %v", state, err)
	}
	receipt, err := restored.Receipt("sample", grant.CommandID)
	if err != nil || receipt.EffectDigest != applied.EffectDigest {
		t.Fatalf("receipt after restart: %+v %v", receipt, err)
	}
}

func TestPhysicalOrderAndRevocation(t *testing.T) {
	ctx := context.Background()
	s, _, first := setup(t)
	defer s.Close()
	second := first
	second.Order++
	second.CommandID = "00000000000000000000000000000003"
	second.Token = "00000000000000000000000000000004"
	second.Selector.Through = 10
	if _, err := s.Apply(ctx, second); model.Code(err) != "out_of_order" {
		t.Fatalf("second grant entered ahead of first: %v", err)
	}
	first.Disposition = model.Cancel
	if got, err := s.Apply(ctx, first); err != nil || got.Outcome != model.Cancelled || len(got.Removed) != 0 {
		t.Fatalf("cancel changed inventory: %+v %v", got, err)
	}
	if got, err := s.Apply(ctx, second); err != nil || len(got.Removed) != 2 {
		t.Fatalf("later grant should see both samples: %+v %v", got, err)
	}
}

func TestCancelledHoldDoesNotApply(t *testing.T) {
	s, _, grant := setup(t)
	defer s.Close()
	if err := s.Gates.Set(Hold{DeviceID: "sample", Order: 1, Point: BeforeCommit}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := s.Apply(ctx, grant); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancelled wait, got %v", err)
	}
	state, err := s.Metrics("sample")
	if err != nil || state.Order != 0 || state.Retained != 2 {
		t.Fatalf("physical state from cancelled context: %+v %v", state, err)
	}
}
