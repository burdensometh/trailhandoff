package ops

import (
	"encoding/json"
	"time"

	"trailhandoff/internal/api"
	"trailhandoff/internal/model"
)

type traceRow struct {
	CommandID string              `json:"command"`
	DeviceID  string              `json:"device"`
	Order     int64               `json:"order"`
	SeenAt    time.Time           `json:"seen_at"`
	Status    string              `json:"status"`
	Route     model.Lane          `json:"route"`
	Grant     *model.GrantSummary `json:"grant,omitempty"`
	Witness   *model.Receipt      `json:"witness,omitempty"`
	Condition string              `json:"condition"`
}

func (c cli) trace(args []string) error {
	f := c.flags("trace")
	id := f.String("id", "", "command identifier")
	origin := f.String("simulator-url", "", "origin of the command's physical simulator")
	interval := f.Duration("every", 250*time.Millisecond, "time between observations")
	maximum := f.Int("count", 1, "maximum observations")
	if err := parse(f, args); err != nil {
		return err
	}
	if err := model.Hex(*id, 32, "command id"); err != nil {
		return err
	}
	if *interval < 100*time.Millisecond || *interval > time.Minute || *maximum < 1 || *maximum > 1000 {
		return model.Fail("invalid", "observation count or interval is out of range")
	}
	client, err := api.NewClient(*origin, "", 4*time.Second)
	if err != nil {
		return err
	}
	tick := time.NewTicker(*interval)
	defer tick.Stop()
	previous := ""
	for i := 0; i < *maximum; i++ {
		if i > 0 {
			select {
			case <-c.ctx.Done():
				return c.ctx.Err()
			case <-tick.C:
			}
		}
		row, err := c.traceOnce(*id, client)
		if err != nil {
			return err
		}
		body, _ := json.Marshal(row)
		if string(body) == previous {
			continue
		}
		previous = string(body)
		row.SeenAt = time.Now().UTC()
		if err := c.print(row); err != nil {
			return err
		}
	}
	return nil
}

func (c cli) traceOnce(id string, sim *api.Client) (traceRow, error) {
	command, err := c.api.Command(c.ctx, id)
	if err != nil {
		return traceRow{}, err
	}
	lane, err := c.api.Lane(c.ctx, command.LaneID)
	if err != nil {
		return traceRow{}, err
	}
	row := traceRow{CommandID: id, DeviceID: command.DeviceID, Order: command.Order, Status: command.Status,
		Route: lane, Grant: command.Grant}
	receipt, err := sim.Receipt(c.ctx, command.DeviceID, id)
	switch {
	case model.Code(err) == "not_found":
		row.Condition = "no_physical_receipt"
		if model.Terminal(command.Status) {
			row.Condition = "terminal_without_physical_receipt"
		}
	case err != nil:
		row.Condition = "physical_source_unavailable"
	default:
		row.Witness = &receipt
		switch {
		case receipt.Seal().EffectDigest != receipt.EffectDigest:
			row.Condition = "invalid_physical_digest"
		case command.Receipt == nil:
			row.Condition = "physical_receipt_awaiting_report"
		case command.Receipt.EffectDigest != receipt.EffectDigest:
			row.Condition = "conflicting_receipt"
		default:
			row.Condition = "terminal_verified"
		}
	}
	return row, nil
}
