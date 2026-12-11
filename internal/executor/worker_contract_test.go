package executor

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"trailhandoff/internal/device"
	"trailhandoff/internal/model"
	"trailhandoff/internal/transport"
)

type fakeCoordinator struct {
	claim       model.Claim
	claimResult model.ClaimResult
	claimErr    error
	reports     []model.Report
}

func (f *fakeCoordinator) Claim(_ context.Context, _ string, claim model.Claim) (model.ClaimResult, error) {
	f.claim = claim
	return f.claimResult, f.claimErr
}

func (f *fakeCoordinator) Confirm(_ context.Context, _ string, report model.Report) (model.Command, error) {
	f.reports = append(f.reports, report)
	// The real coordinator persists and returns the exact physical receipt.
	return model.Command{Status: report.Receipt.Outcome, Receipt: &report.Receipt}, nil
}

type fakeSimulator struct {
	applyCalls    int
	receiptCalls  int
	applyReceipt  model.Receipt
	receiptResult model.Receipt
	receiptErr    error
}

func (s *fakeSimulator) Apply(_ context.Context, _ model.Grant) (model.Receipt, error) {
	s.applyCalls++
	return s.applyReceipt, nil
}

func (s *fakeSimulator) Receipt(_ context.Context, _, _ string) (model.Receipt, error) {
	s.receiptCalls++
	return s.receiptResult, s.receiptErr
}

// storeSimulator adapts a real device journal store to the executor interface
// (the store's Receipt does not take a context).
type storeSimulator struct {
	store        *device.Store
	applyCalls   int
	receiptCalls int
}

func (s *storeSimulator) Apply(ctx context.Context, grant model.Grant) (model.Receipt, error) {
	s.applyCalls++
	return s.store.Apply(ctx, grant)
}

func (s *storeSimulator) Receipt(_ context.Context, deviceID, commandID string) (model.Receipt, error) {
	s.receiptCalls++
	return s.store.Receipt(deviceID, commandID)
}

func testWorker(contract, owner string, co Coordinator, sim Simulator, receiptFirst bool) *Worker {
	return &Worker{
		Coordinator:  co,
		Devices:      map[string]Simulator{"alpha": sim},
		Log:          slog.New(slog.NewTextHandler(io.Discard, nil)),
		Deadline:     5 * time.Second,
		ReceiptFirst: receiptFirst,
		Contract:     contract,
		Consumer:     transport.Consumer{Worker: owner + "-worker", Owner: owner},
	}
}

func testGrant(order uint64, commandNum, tokenNum uint64, owner string, epoch int64, disposition string, selector model.Selector) model.Grant {
	return model.Grant{
		CommandID:    fmt.Sprintf("%032x", commandNum),
		Token:        fmt.Sprintf("%032x", tokenNum),
		DeviceID:     "multi",
		Simulator:    "alpha",
		Order:        int64(order),
		Selector:     selector,
		GrantSummary: model.GrantSummary{Owner: owner, Epoch: epoch, Disposition: disposition, IssuedAt: time.Now()},
	}
}

func testHint(g model.Grant, owner string, epoch int64) model.Hint {
	return model.Hint{Version: 1, CommandID: g.CommandID, DeviceID: g.DeviceID, Owner: owner, Epoch: epoch, Order: g.Order}
}

func seededStore(t *testing.T, samples ...model.Sample) *device.Store {
	t.Helper()
	dir := t.TempDir()
	store, err := device.Open("alpha", dir, false, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Seed(model.Seed{DeviceID: "multi", Samples: samples}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func multiClassSamples() []model.Sample {
	return []model.Sample{
		{ID: "cache-1", Class: "cache", Sequence: 1},
		{ID: "cache-2", Class: "cache", Sequence: 5},
		{ID: "cache-far", Class: "cache", Sequence: 100},
		{ID: "arch-1", Class: "archive", Sequence: 2},
		{ID: "arch-2", Class: "archive", Sequence: 9},
		{ID: "log-1", Class: "logs", Sequence: 3},
	}
}

// The old (legacy-contract) executor must refuse a combined cleanup before any
// physical call and must never confirm success.
func TestLegacyContractRefusesCombinedCleanup(t *testing.T) {
	grant := testGrant(1, 0x51, 0x52, model.Legacy, 1, model.Cleanup, model.Selector{Classes: []model.ClassLimit{
		{Class: "cache", Through: 5},
		{Class: "archive", Through: 9},
	}})
	co := &fakeCoordinator{claimResult: model.ClaimResult{Outcome: model.ClaimReady, Grant: &grant}}
	sim := &fakeSimulator{}
	w := testWorker(model.Legacy, model.Legacy, co, sim, false)

	err := w.process(context.Background(), testHint(grant, model.Legacy, 1))
	if model.Code(err) != "contract_unsupported" {
		t.Fatalf("expected contract_unsupported, got %v", err)
	}
	if sim.applyCalls != 0 || sim.receiptCalls != 0 {
		t.Fatalf("legacy worker touched the simulator for a combined grant: apply=%d receipt=%d", sim.applyCalls, sim.receiptCalls)
	}
	if len(co.reports) != 0 {
		t.Fatalf("legacy worker reported a result for the combined cleanup: %+v", co.reports)
	}
	stats := w.Stats()
	if stats.ContractRejected != 1 || stats.Confirmed != 0 {
		t.Fatalf("unexpected worker stats: %+v", stats)
	}
	if co.claim.Owner != model.Legacy {
		t.Fatalf("claim used wrong owner: %+v", co.claim)
	}
}

// A legacy release still executes the original single-class command with its
// original scope and confirms the physical receipt.
func TestLegacyContractExecutesSingleClass(t *testing.T) {
	store := seededStore(t, multiClassSamples()...)
	sim := &storeSimulator{store: store}
	grant := testGrant(1, 0x61, 0x62, model.Legacy, 1, model.Cleanup,
		model.Selector{Class: "cache", Through: 5})
	co := &fakeCoordinator{claimResult: model.ClaimResult{Outcome: model.ClaimReady, Grant: &grant}}
	w := testWorker(model.Legacy, model.Legacy, co, sim, false)

	if err := w.process(context.Background(), testHint(grant, model.Legacy, 1)); err != nil {
		t.Fatalf("legacy single-class execution failed: %v", err)
	}
	if sim.applyCalls != 1 || len(co.reports) != 1 {
		t.Fatalf("apply=%d reports=%d", sim.applyCalls, len(co.reports))
	}
	report := co.reports[0]
	if report.Token != grant.Token || report.Receipt.CommandID != grant.CommandID {
		t.Fatalf("report identity wrong: %+v", report)
	}
	want := []string{"cache-1", "cache-2"}
	if len(report.Receipt.Removed) != 2 || report.Receipt.Removed[0] != want[0] || report.Receipt.Removed[1] != want[1] {
		t.Fatalf("legacy scope changed: removed=%v want %v", report.Receipt.Removed, want)
	}
	if w.Stats().Confirmed != 1 || w.Stats().ContractRejected != 0 {
		t.Fatalf("stats wrong: %+v", w.Stats())
	}
}

// The modern release executes the combined selector once and confirms the one
// complete union receipt covering every class.
func TestModernContractExecutesCombined(t *testing.T) {
	store := seededStore(t, multiClassSamples()...)
	sim := &storeSimulator{store: store}
	grant := testGrant(1, 0x71, 0x72, model.Modern, 2, model.Cleanup, model.Selector{Classes: []model.ClassLimit{
		{Class: "cache", Through: 5},
		{Class: "archive", Through: 9},
		{Class: "logs", Through: 3},
	}})
	co := &fakeCoordinator{claimResult: model.ClaimResult{Outcome: model.ClaimReady, Grant: &grant}}
	w := testWorker(model.Modern, model.Modern, co, sim, true)

	if err := w.process(context.Background(), testHint(grant, model.Modern, 2)); err != nil {
		t.Fatalf("modern combined execution failed: %v", err)
	}
	want := []string{"arch-1", "arch-2", "cache-1", "cache-2", "log-1"}
	got := co.reports[0].Receipt.Removed
	if len(got) != len(want) {
		t.Fatalf("combined receipt removed=%v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("combined receipt removed=%v, want %v", got, want)
		}
	}
	if co.reports[0].Receipt.Outcome != model.Applied {
		t.Fatalf("combined outcome = %s", co.reports[0].Receipt.Outcome)
	}
	if w.Stats().Confirmed != 1 {
		t.Fatalf("expected one confirmation: %+v", w.Stats())
	}
}

// A late delivery of a combined command whose physical receipt already exists
// must retrieve and confirm the original whole receipt (ReceiptFirst recovery),
// never re-apply and never produce a different result.
func TestModernLateReportReturnsOriginalCombinedReceipt(t *testing.T) {
	store := seededStore(t, multiClassSamples()...)
	grant := testGrant(1, 0x81, 0x82, model.Modern, 2, model.Cleanup, model.Selector{Classes: []model.ClassLimit{
		{Class: "cache", Through: 10},
		{Class: "archive", Through: 10},
	}})
	original, err := store.Apply(context.Background(), grant)
	if err != nil {
		t.Fatal(err)
	}
	sim := &storeSimulator{store: store}
	co := &fakeCoordinator{claimResult: model.ClaimResult{Outcome: model.ClaimReady, Grant: &grant}}
	w := testWorker(model.Modern, model.Modern, co, sim, true)

	if err := w.process(context.Background(), testHint(grant, model.Modern, 2)); err != nil {
		t.Fatalf("late recovery failed: %v", err)
	}
	if sim.applyCalls != 0 {
		t.Fatalf("late recovery must read the persisted receipt, not apply again (apply calls=%d)", sim.applyCalls)
	}
	if sim.receiptCalls != 1 {
		t.Fatalf("expected one physical receipt lookup, got %d", sim.receiptCalls)
	}
	report := co.reports[0].Receipt
	if report.EffectDigest != original.EffectDigest || len(report.Removed) != len(original.Removed) {
		t.Fatalf("late report returned a different result: %+v vs %+v", report.Removed, original.Removed)
	}
}

// A cancellation grant for a command that carries a combined selector is still
// valid on the legacy release: cancellation performs no class evaluation.
func TestLegacyContractAllowsCombinedCancel(t *testing.T) {
	store := seededStore(t, multiClassSamples()...)
	sim := &storeSimulator{store: store}
	grant := testGrant(1, 0x91, 0x92, model.Legacy, 2, model.Cancel, model.Selector{Classes: []model.ClassLimit{
		{Class: "cache", Through: 5},
		{Class: "archive", Through: 9},
	}})
	co := &fakeCoordinator{claimResult: model.ClaimResult{Outcome: model.ClaimReady, Grant: &grant}}
	w := testWorker(model.Legacy, model.Legacy, co, sim, false)

	if err := w.process(context.Background(), testHint(grant, model.Legacy, 2)); err != nil {
		t.Fatalf("combined cancel must not be blocked by the contract gate: %v", err)
	}
	if co.reports[0].Receipt.Outcome != model.Cancelled || len(co.reports[0].Receipt.Removed) != 0 {
		t.Fatalf("cancel receipt wrong: %+v", co.reports[0].Receipt)
	}
	if w.Stats().ContractRejected != 0 {
		t.Fatalf("cancel should not count as contract rejection: %+v", w.Stats())
	}
}
