package ops

import (
	"fmt"
	"strconv"
	"strings"

	"trailhandoff/internal/model"
)

type moveArgs []model.Move

func (m *moveArgs) String() string { return fmt.Sprintf("%d lane movements", len(*m)) }

func (m *moveArgs) Set(raw string) error {
	parts := strings.Split(raw, ":")
	if len(parts) != 3 {
		return fmt.Errorf("lane movement must use lane:epoch:owner")
	}
	epoch, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return fmt.Errorf("lane epoch must be an integer")
	}
	*m = append(*m, model.Move{LaneID: parts[0], FromEpoch: epoch, To: parts[2]})
	return nil
}

func (c cli) move(args []string) error {
	f := c.flags("move")
	operator := f.String("operator", "", "operator identifier")
	preview := f.Bool("preview", false, "read the current lane state and validate requested epochs")
	var moves moveArgs
	f.Var(&moves, "lane", "movement lane:epoch:owner, repeat for an atomic group")
	if err := parse(f, args); err != nil {
		return err
	}
	plan := model.Cutover{Operator: *operator, Moves: moves}
	if err := plan.Validate(); err != nil {
		return err
	}
	if *preview {
		return c.preview(plan)
	}
	result, err := c.api.Move(c.ctx, plan)
	if err != nil {
		return err
	}
	return c.print(result)
}

type previewRow struct {
	Requested model.Move        `json:"requested"`
	Observed  model.LaneSummary `json:"observed"`
	Eligible  bool              `json:"eligible"`
}

func (c cli) preview(plan model.Cutover) error {
	eligible := true
	rows := make([]previewRow, 0, len(plan.Moves))
	for _, move := range plan.Moves {
		state, err := c.api.Summary(c.ctx, move.LaneID)
		if err != nil {
			return err
		}
		canMove := state.Lane.Epoch == move.FromEpoch && state.Lane.Owner != move.To
		rows = append(rows, previewRow{Requested: move, Observed: state, Eligible: canMove})
		eligible = eligible && canMove
	}
	if err := c.print(rows); err != nil {
		return err
	}
	if !eligible {
		return model.Fail("stale_epoch", "one or more lanes differ from the requested movement")
	}
	return nil
}

func (c cli) lane(args []string) error {
	f := c.flags("lane")
	id := f.String("id", "", "lane identifier")
	after := f.Int64("after", 0, "list movement history after this epoch")
	max := f.Int("limit", 25, "maximum movement history records")
	withMoves := f.Bool("history", false, "include movement history")
	if err := parse(f, args); err != nil {
		return err
	}
	if err := model.Name(*id, "lane id"); err != nil {
		return err
	}
	state, err := c.api.Summary(c.ctx, *id)
	if err != nil {
		return err
	}
	if err := c.print(state); err != nil || !*withMoves {
		return err
	}
	page, err := c.api.Movements(c.ctx, *id, *after, *max)
	if err != nil {
		return err
	}
	return c.print(page)
}
