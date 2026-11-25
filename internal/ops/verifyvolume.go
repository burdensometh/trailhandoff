package ops

import (
	"context"
	"fmt"

	"trailhandoff/internal/api"
	"trailhandoff/internal/device"
	"trailhandoff/internal/model"
)

type volumeFinding struct {
	Device  string `json:"device"`
	Command string `json:"command,omitempty"`
	Order   int64  `json:"order,omitempty"`
	Kind    string `json:"kind"`
}

type volumeSummary struct {
	Device          string            `json:"device"`
	AdmittedAtStart int64             `json:"admitted_at_start"`
	LedgerThrough   int64             `json:"ledger_through"`
	Journal         device.Inspection `json:"inspection"`
	Matched         int64             `json:"matched"`
	Pending         int64             `json:"pending"`
	Findings        int64             `json:"findings"`
	Complete        bool              `json:"complete"`
}

func (c cli) verifyVolume(args []string) error {
	f := c.flags("verify-volume")
	root := f.String("root", env("TRAIL_JOURNALS", ""), "stopped simulator volume")
	placement := f.String("simulator", "", "expected PostgreSQL placement")
	id := f.String("device", "", "optional device to compare")
	if err := parse(f, args); err != nil {
		return err
	}
	if *root == "" {
		return model.Fail("invalid", "a stopped simulator root directory is required")
	}
	if err := model.Name(*placement, "simulator"); err != nil {
		return err
	}
	handle, err := device.OpenOffline(*root)
	if err != nil {
		return err
	}
	defer handle.Close()
	ids := []string{*id}
	if *id == "" {
		ids, err = handle.Devices()
		if err != nil {
			return err
		}
	}
	if len(ids) == 0 {
		return model.Fail("not_found", "no device journal was found on this volume")
	}
	var issues int64
	for _, id := range ids {
		if err := model.Name(id, "device"); err != nil {
			return err
		}
		count, err := c.verifyDevice(handle, id, *placement)
		if err != nil {
			return err
		}
		issues += count
	}
	if issues != 0 {
		return fmt.Errorf("volume comparison produced %d findings", issues)
	}
	return nil
}

type commandFeed struct {
	client  *api.Client
	id      string
	page    model.Page[model.Command]
	started bool
	index   int
}

func (f *commandFeed) current(ctx context.Context) (*model.Command, error) {
	if f.index < len(f.page.Rows) {
		return &f.page.Rows[f.index], nil
	}
	if f.started && f.page.Next == "" {
		return nil, nil
	}
	cursor := f.page.Next
	page, err := f.client.Commands(ctx, f.id, "", cursor, 60)
	if err != nil {
		return nil, err
	}
	if f.started && (f.page.At != page.At || cursor == page.Next) {
		return nil, model.Fail("protocol", "ledger command stream changed its recorded submission cut")
	}
	if len(page.Rows) == 0 && page.Next != "" {
		return nil, model.Fail("protocol", "empty command page had a continuation")
	}
	f.page, f.index, f.started = page, 0, true
	if len(page.Rows) == 0 {
		return nil, nil
	}
	return &f.page.Rows[0], nil
}

func (c cli) verifyDevice(handle *device.Offline, id, placement string) (int64, error) {
	declaration, err := c.api.Device(c.ctx, id)
	if err != nil {
		return 0, err
	}
	if declaration.Simulator != placement {
		return 0, model.Fail("conflict", "stopped volume placement differs for "+id)
	}
	summary := volumeSummary{Device: id, AdmittedAtStart: declaration.Admitted}
	feed := commandFeed{client: c.api, id: id}
	if _, err := feed.current(c.ctx); err != nil {
		return 0, err
	}
	summary.LedgerThrough = feed.page.At
	finding := func(kind, command string, order int64) error {
		summary.Findings++
		return c.print(volumeFinding{Device: id, Command: command, Order: order, Kind: kind})
	}
	withoutReceipt := func(command model.Command) error {
		if model.Terminal(command.Status) {
			return finding("missing_from_volume", command.ID, command.Order)
		}
		summary.Pending++
		return nil
	}
	result, err := handle.Inspect(c.ctx, id, func(physical model.Receipt) error {
		for {
			ledger, err := feed.current(c.ctx)
			if err != nil {
				return err
			}
			if ledger == nil || ledger.Order > physical.Order {
				return finding("unregistered_physical_receipt", physical.CommandID, physical.Order)
			}
			feed.index++
			if ledger.Order < physical.Order {
				if err := withoutReceipt(*ledger); err != nil {
					return err
				}
				continue
			}
			switch {
			case ledger.ID != physical.CommandID:
				return finding("different_command_at_order", physical.CommandID, physical.Order)
			case ledger.Receipt == nil:
				return finding("physical_receipt_awaiting_report", physical.CommandID, physical.Order)
			case ledger.Receipt.EffectDigest != physical.EffectDigest || ledger.Status != physical.Outcome:
				return finding("physical_receipt_disagrees", physical.CommandID, physical.Order)
			default:
				summary.Matched++
				return nil
			}
		}
	})
	if err != nil {
		return 0, err
	}
	for {
		ledger, err := feed.current(c.ctx)
		if err != nil {
			return 0, err
		}
		if ledger == nil {
			break
		}
		if err := withoutReceipt(*ledger); err != nil {
			return 0, err
		}
		feed.index++
	}
	if result.Tail != 0 {
		if err := finding("incomplete_trailing_frame", "", result.Head+1); err != nil {
			return 0, err
		}
	}
	summary.Journal = result
	summary.Complete = true
	return summary.Findings, c.print(summary)
}
