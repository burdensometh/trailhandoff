package ops

import (
	"fmt"
	"strconv"
	"strings"

	"trailhandoff/internal/model"
)

type approvalLaneArgs []model.Move

func (a *approvalLaneArgs) String() string { return fmt.Sprintf("%d approval lanes", len(*a)) }

func (a *approvalLaneArgs) Set(raw string) error {
	parts := strings.Split(raw, ":")
	if len(parts) != 3 {
		return fmt.Errorf("approval lane must use lane:epoch:owner")
	}
	epoch, err := parseEpoch(parts[1])
	if err != nil {
		return err
	}
	*a = append(*a, model.Move{LaneID: parts[0], FromEpoch: epoch, To: parts[2]})
	return nil
}

func parseEpoch(raw string) (int64, error) {
	epoch, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || epoch < 1 {
		return 0, fmt.Errorf("lane epoch must be a positive integer")
	}
	return epoch, nil
}

// approve binds a fully traceable device manifest to a batch of lane moves and
// lets the operator check, submit or abandon it later. Pagination over the
// bound manifest stays stable even when devices join the lane afterwards.
func (c cli) approve(args []string) error {
	f := c.flags("approve")
	action := f.String("action", "bind", "one of bind, show, devices, check, submit, abandon")
	operator := f.String("operator", "", "operator identifier (bind only)")
	id := f.String("id", "", "approval identifier (all actions except bind)")
	page := f.Int("page", 50, "bound manifest rows per page (devices only)")
	cursor := f.String("cursor", "", "resume manifest enumeration at this cursor (devices only)")
	var lanes approvalLaneArgs
	f.Var(&lanes, "lane", "movement lane:epoch:owner, repeat for an atomic group (bind only)")
	if err := parse(f, args); err != nil {
		return err
	}
	switch *action {
	case "bind":
		draft := model.ApprovalDraft{Operator: *operator, Moves: lanes}
		if err := draft.Validate(); err != nil {
			return err
		}
		approval, err := c.api.BindApproval(c.ctx, draft)
		if err != nil {
			return err
		}
		return c.print(approval)
	case "show":
		if err := model.Hex(*id, 32, "approval id"); err != nil {
			return err
		}
		approval, err := c.api.Approval(c.ctx, *id)
		if err != nil {
			return err
		}
		return c.print(approval)
	case "devices":
		if err := model.Hex(*id, 32, "approval id"); err != nil {
			return err
		}
		if *page < 1 || *page > model.MaxPage {
			return model.Fail("invalid", "page size must be between 1 and 200")
		}
		result, err := c.api.ApprovalDevices(c.ctx, *id, *cursor, *page)
		if err != nil {
			return err
		}
		return c.print(result)
	case "check":
		if err := model.Hex(*id, 32, "approval id"); err != nil {
			return err
		}
		check, err := c.api.CheckApproval(c.ctx, *id)
		if err != nil {
			return err
		}
		return c.print(check)
	case "submit":
		if err := model.Hex(*id, 32, "approval id"); err != nil {
			return err
		}
		result, err := c.api.SubmitApproval(c.ctx, *id)
		if err != nil {
			return err
		}
		return c.print(result)
	case "abandon":
		if err := model.Hex(*id, 32, "approval id"); err != nil {
			return err
		}
		result, err := c.api.AbandonApproval(c.ctx, *id)
		if err != nil {
			return err
		}
		return c.print(result)
	default:
		return fmt.Errorf("unknown approval action %q", *action)
	}
}
