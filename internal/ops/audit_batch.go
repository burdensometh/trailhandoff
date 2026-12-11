package ops

import (
	"fmt"

	"trailhandoff/internal/model"
)

// auditBatch drives a frozen reconciliation batch: open a batch that pins the
// coordinator records and device evidence at one boundary, page the identical
// frozen differences from any client, list batches, and record recovery
// recheck rounds for segments that were unreachable when the batch froze.
func (c cli) auditBatch(args []string) error {
	f := c.flags("audit-batch")
	action := f.String("action", "create", "one of create, list, show, pages, recheck, rechecks")
	device := f.String("device", "", "device identifier (create/list)")
	id := f.String("id", "", "audit batch identifier (show/pages/recheck/rechecks)")
	operator := f.String("operator", "", "operator identifier recorded on the batch")
	through := f.Int64("through", 0, "fixed inclusive upper order (0 = current admitted head)")
	pageSize := f.Int("page", model.DefaultAuditPageSize, "page and evidence segment size (1..200)")
	cursor := f.String("cursor", "", "resume a frozen page at this cursor")
	pages := f.Int("pages", 0, "maximum pages for the pages action, or zero to finish the batch")
	if err := parse(f, args); err != nil {
		return err
	}
	if *pageSize < 1 || *pageSize > model.MaxPage || *pages < 0 {
		return model.Fail("invalid", "page size must be between 1 and 200 and pages must be non-negative")
	}

	switch *action {
	case "create":
		if err := model.Name(*device, "device"); err != nil {
			return err
		}
		if *through < 0 {
			return model.Fail("invalid", "through must be non-negative")
		}
		batch, err := c.api.CreateAuditBatch(c.ctx, *device, model.AuditBatchCreate{
			Operator: *operator, Through: *through, PageSize: *pageSize,
		})
		if err != nil {
			return err
		}
		return c.print(batch)

	case "list":
		if *device != "" {
			if err := model.Name(*device, "device"); err != nil {
				return err
			}
		}
		page, err := c.api.AuditBatches(c.ctx, *device, *cursor, *pageSize)
		if err != nil {
			return err
		}
		return c.print(page)

	case "show":
		if err := model.Hex(*id, 32, "audit batch id"); err != nil {
			return err
		}
		batch, err := c.api.AuditBatch(c.ctx, *id)
		if err != nil {
			return err
		}
		return c.print(batch)

	case "pages":
		if err := model.Hex(*id, 32, "audit batch id"); err != nil {
			return err
		}
		next := *cursor
		issues := 0
		for i := 0; *pages == 0 || i < *pages; i++ {
			page, err := c.api.AuditBatchPages(c.ctx, *id, next, *pageSize)
			if err != nil {
				return err
			}
			if err := c.print(page); err != nil {
				return err
			}
			issues += len(page.Issues)
			if page.Next == "" || (page.Examined == 0 && len(page.Issues) == 0) {
				break
			}
			if page.Next == next {
				return model.Fail("protocol", "audit batch continuation made no progress")
			}
			next = page.Next
		}
		if issues > 0 {
			return fmt.Errorf("frozen audit batch reported %d observations requiring review", issues)
		}
		return nil

	case "recheck":
		if err := model.Hex(*id, 32, "audit batch id"); err != nil {
			return err
		}
		round, err := c.api.RecheckAuditBatch(c.ctx, *id)
		if err != nil {
			return err
		}
		return c.print(round)

	case "rechecks":
		if err := model.Hex(*id, 32, "audit batch id"); err != nil {
			return err
		}
		rounds, err := c.api.AuditRechecks(c.ctx, *id)
		if err != nil {
			return err
		}
		return c.print(rounds)

	default:
		return fmt.Errorf("unknown audit-batch action %q", *action)
	}
}
