package ops

import (
	"trailhandoff/internal/model"
)

func (c cli) groups(args []string) error {
	f := c.flags("groups")
	id := f.String("id", "", "dispatch group identifier (default: list groups)")
	cursor := f.String("cursor", "", "pagination cursor")
	limit := f.Int("limit", 50, "maximum records per page")
	withHandovers := f.Bool("handovers", false, "include the group's handover history")
	after := f.Int64("after", 0, "list handovers after this version")
	if err := parse(f, args); err != nil {
		return err
	}
	if *limit < 1 || *limit > model.MaxPage {
		return model.Fail("invalid", "limit must be between 1 and 200")
	}
	if *id == "" {
		page, err := c.api.Groups(c.ctx, *cursor, *limit)
		if err != nil {
			return err
		}
		return c.print(page)
	}
	if err := model.Name(*id, "group id"); err != nil {
		return err
	}
	group, err := c.api.Group(c.ctx, *id)
	if err != nil {
		return err
	}
	if err := c.print(group); err != nil || !*withHandovers {
		return err
	}
	page, err := c.api.GroupHandovers(c.ctx, *id, *after, *limit)
	if err != nil {
		return err
	}
	for _, event := range page.Rows {
		if err := c.print(event); err != nil {
			return err
		}
	}
	if page.Next != "" {
		return c.print(map[string]string{"next": page.Next})
	}
	return nil
}

func (c cli) handover(args []string) error {
	f := c.flags("handover")
	group := f.String("group", "", "dispatch group identifier")
	operator := f.String("operator", "", "operator performing the handover")
	from := f.String("from", "", "current active issuer (outgoing duty seat)")
	to := f.String("to", "", "new active issuer (incoming duty seat)")
	reason := f.String("reason", "", "optional handover reason")
	idempotencyKey := f.String("idempotency-key", "", "optional stable key for a retried handover")
	if err := parse(f, args); err != nil {
		return err
	}
	in := model.HandoverInput{
		Operator:       *operator,
		From:           *from,
		To:             *to,
		Reason:         *reason,
		IdempotencyKey: *idempotencyKey,
	}
	if err := in.Validate(); err != nil {
		return err
	}
	if err := model.Name(*group, "group id"); err != nil {
		return err
	}
	result, err := c.api.Handover(c.ctx, *group, in)
	if err != nil {
		return err
	}
	return c.print(result)
}
