package ops

import (
	"fmt"
	"time"

	"trailhandoff/internal/model"
)

type readinessReport struct {
	Lane          model.Lane                  `json:"lane"`
	ObservedAt    time.Time                   `json:"observed_at"`
	Devices       int64                       `json:"devices"`
	Pending       int64                       `json:"pending"`
	UnissuedHeads int64                       `json:"unissued_heads"`
	ActiveGrants  int64                       `json:"active_grants"`
	EarlierGrants int64                       `json:"earlier_grants"`
	BySimulator   map[string]simulatorSummary `json:"simulators"`
	OldestHead    *model.TransferHead         `json:"oldest_head,omitempty"`
}

type simulatorSummary struct {
	Devices       int64 `json:"devices"`
	Pending       int64 `json:"pending"`
	EarlierGrants int64 `json:"earlier_grants"`
}

func (c cli) readiness(args []string) error {
	f := c.flags("readiness")
	id := f.String("lane", "", "lane identifier")
	verbose := f.Bool("heads", false, "include the command head and authorization for each device")
	if err := parse(f, args); err != nil {
		return err
	}
	if err := model.Name(*id, "lane id"); err != nil {
		return err
	}
	report := readinessReport{ObservedAt: time.Now().UTC(), BySimulator: make(map[string]simulatorSummary)}
	cursor := ""
	var heads []model.TransferDevice
	for {
		window, err := c.api.Readiness(c.ctx, *id, cursor, 100)
		if err != nil {
			return err
		}
		if cursor == "" {
			report.Lane = window.Lane
		}
		if window.Lane.Epoch != report.Lane.Epoch {
			return model.Fail("stale_epoch", "lane changed before the readiness scan finished")
		}
		for _, device := range window.Rows {
			report.add(device)
			if *verbose && device.Head != nil {
				if len(heads) >= 10000 {
					return fmt.Errorf("lane has more than 10000 pending command heads")
				}
				heads = append(heads, device)
			}
		}
		if window.Next == "" {
			break
		}
		if window.Next == cursor {
			return model.Fail("protocol", "readiness continuation made no progress")
		}
		cursor = window.Next
	}
	if err := c.print(report); err != nil {
		return err
	}
	for _, device := range heads {
		if err := c.print(device); err != nil {
			return err
		}
	}
	return nil
}

func (r *readinessReport) add(device model.TransferDevice) {
	r.Devices++
	r.Pending += device.Admitted - device.Completed
	group := r.BySimulator[device.Simulator]
	group.Devices++
	group.Pending += device.Admitted - device.Completed
	if head := device.Head; head != nil {
		if r.OldestHead == nil || head.AdmittedAt.Before(r.OldestHead.AdmittedAt) {
			r.OldestHead = head
		}
		switch {
		case head.Authorization == nil:
			r.UnissuedHeads++
		case head.Authorization.Epoch == r.Lane.Epoch:
			r.ActiveGrants++
		default:
			r.EarlierGrants++
			group.EarlierGrants++
		}
	}
	r.BySimulator[device.Simulator] = group
}
