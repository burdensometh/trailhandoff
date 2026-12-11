package executor

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"trailhandoff/internal/model"
	"trailhandoff/internal/transport"
)

type Coordinator interface {
	Claim(context.Context, string, model.Claim) (model.ClaimResult, error)
	Confirm(context.Context, string, model.Report) (model.Command, error)
}

type Simulator interface {
	Receipt(context.Context, string, string) (model.Receipt, error)
	Apply(context.Context, model.Grant) (model.Receipt, error)
}

type Worker struct {
	Consumer     transport.Consumer
	Coordinator  Coordinator
	Devices      map[string]Simulator
	Log          *slog.Logger
	Deadline     time.Duration
	ReceiptFirst bool
	// Contract is the linked worker release ("portable", "legacy" or
	// "modern"). A legacy release predates combined multi-class selectors and
	// must refuse them instead of applying only one class or acknowledging
	// success.
	Contract string

	busy             sync.Map
	deliveries       atomic.Uint64
	invalid          atomic.Uint64
	stale            atomic.Uint64
	waiting          atomic.Uint64
	done             atomic.Uint64
	confirmed        atomic.Uint64
	failed           atomic.Uint64
	contractRejected atomic.Uint64
	online           atomic.Bool
}

func (w *Worker) Run(ctx context.Context) {
	consumer := w.Consumer
	consumer.Connected = w.online.Store
	consumer.Run(ctx, w.deliver, func(err error) {
		w.invalid.Add(1)
		w.Log.Warn("discarded routing frame", "error", err)
	})
}

func (w *Worker) Ready() bool {
	return w.online.Load()
}

func (w *Worker) Stats() model.WorkerStats {
	return model.WorkerStats{
		Deliveries:       w.deliveries.Load(),
		Invalid:          w.invalid.Load(),
		Stale:            w.stale.Load(),
		Waiting:          w.waiting.Load(),
		AlreadyDone:      w.done.Load(),
		Confirmed:        w.confirmed.Load(),
		Errors:           w.failed.Load(),
		ContractRejected: w.contractRejected.Load(),
	}
}

func (w *Worker) deliver(parent context.Context, hint model.Hint) {
	w.deliveries.Add(1)
	if _, alreadyBusy := w.busy.LoadOrStore(hint.DeviceID, true); alreadyBusy {
		w.waiting.Add(1)
		return
	}
	defer w.busy.Delete(hint.DeviceID)
	ctx, cancel := context.WithTimeout(parent, w.Deadline)
	defer cancel()
	if err := w.process(ctx, hint); err != nil {
		w.failed.Add(1)
		w.Log.Warn("command remains eligible for recovery", "device", hint.DeviceID, "command", hint.CommandID,
			"delivery_epoch", hint.Epoch, "error", err)
	}
}

func (w *Worker) process(ctx context.Context, hint model.Hint) error {
	claimed, err := w.Coordinator.Claim(ctx, hint.CommandID, model.Claim{
		Worker: w.Consumer.Worker, Owner: w.Consumer.Owner, RouteEpoch: hint.Epoch,
	})
	if err != nil {
		return err
	}
	switch claimed.Outcome {
	case model.ClaimStale:
		w.stale.Add(1)
		return nil
	case model.ClaimWaiting:
		w.waiting.Add(1)
		return nil
	case model.ClaimFinished:
		w.done.Add(1)
		return nil
	case model.ClaimReady:
	default:
		return model.Fail("protocol", "unrecognized claim outcome")
	}
	g := claimed.Grant
	if g == nil || g.DeviceID != hint.DeviceID || g.Order != hint.Order || g.CommandID != hint.CommandID {
		return model.Fail("protocol", "routing hint and grant refer to different device operations")
	}
	if err := g.Validate(); err != nil {
		return err
	}
	if err := w.checkContract(*g); err != nil {
		w.contractRejected.Add(1)
		return err
	}
	sim := w.Devices[g.Simulator]
	if sim == nil {
		return model.Fail("configuration", "no simulator configured for this placement")
	}
	receipt, err := w.execute(ctx, sim, *g)
	if err != nil {
		return err
	}
	if err := receipt.Verify(*g); err != nil {
		return err
	}
	command, err := w.Coordinator.Confirm(ctx, g.CommandID, model.Report{
		Worker: w.Consumer.Worker, Token: g.Token, Receipt: receipt,
	})
	if err != nil {
		return err
	}
	if command.Receipt == nil || command.Receipt.EffectDigest != receipt.EffectDigest || command.Status != receipt.Outcome {
		return model.Fail("protocol", "confirmation does not carry the physical receipt")
	}
	w.confirmed.Add(1)
	w.Log.Info("terminal receipt confirmed", "device", g.DeviceID, "command", g.CommandID, "order", g.Order,
		"grant_epoch", g.Epoch, "worker_owner", w.Consumer.Owner, "outcome", command.Status)
	return nil
}

func (w *Worker) execute(ctx context.Context, sim Simulator, grant model.Grant) (model.Receipt, error) {
	if w.ReceiptFirst {
		receipt, err := sim.Receipt(ctx, grant.DeviceID, grant.CommandID)
		if model.Code(err) != "not_found" {
			return receipt, err
		}
	}
	return sim.Apply(ctx, grant)
}

// checkContract enforces the release contract of this executor build. A legacy
// release only understands the original single-class selector; when it meets a
// combined cleanup it must fail loudly before touching the device so it can
// never remove just one class or acknowledge a partial result as success. The
// command stays granted and eligible for a modern owner (or a later retry) to
// execute with the same authorization. Cancellation grants carry no physical
// class selection and remain valid for every release.
func (w *Worker) checkContract(g model.Grant) error {
	if w.Contract != model.Legacy || g.Disposition != model.Cleanup || !g.Selector.Combined() {
		return nil
	}
	w.Log.Warn("legacy executor refuses combined multi-class cleanup",
		"device", g.DeviceID, "command", g.CommandID, "order", g.Order,
		"owner", w.Consumer.Owner, "epoch", g.Epoch, "classes", len(g.Selector.Classes))
	return model.Fail("contract_unsupported",
		"legacy executor release cannot apply a combined cleanup with multiple sample class limits")
}
