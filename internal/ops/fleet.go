package ops

import (
	"context"
	"fmt"
	"sync"

	"trailhandoff/internal/model"
)

type fleetOptions struct {
	lanes           string
	devicesPerPage  int
	commandsPerPage int
	commandPages    int
	parallel        int
	cursor          string
	verbose         bool
}

type surveyedDevice struct {
	entry    model.FleetAuditEntry
	findings []model.ReconcileIssue
}

type surveyFooter struct {
	Devices    int `json:"devices"`
	Clean      int `json:"clean"`
	WithIssues int `json:"with_issues"`
	Incomplete int `json:"incomplete"`
}

func (c cli) fleet(args []string) error {
	f := c.flags("fleet-audit")
	lane := f.String("lane", "", "optional lane identifier")
	page := f.Int("devices-per-page", 25, "inventory page size")
	window := f.Int("commands-per-page", 25, "command window size")
	windows := f.Int("windows-per-device", 40, "maximum windows examined per device")
	parallel := f.Int("parallel", 4, "maximum concurrent simulator audits")
	cursor := f.String("cursor", "", "resume enumeration at a device page")
	details := f.Bool("details", false, "include individual reconciliation observations")
	if err := parse(f, args); err != nil {
		return err
	}
	if *lane != "" {
		if err := model.Name(*lane, "lane id"); err != nil {
			return err
		}
	}
	if *page < 1 || *page > model.MaxPage || *window < 1 || *window > model.MaxPage ||
		*windows < 1 || *windows > 200 || *parallel < 1 || *parallel > 8 {
		return model.Fail("invalid", "fleet audit sizes or concurrency are outside the supported bounds")
	}
	opt := fleetOptions{lanes: *lane, devicesPerPage: *page, commandsPerPage: *window,
		commandPages: *windows, parallel: *parallel, cursor: *cursor, verbose: *details}
	return c.survey(opt)
}

func (c cli) survey(opt fleetOptions) error {
	cursor := opt.cursor
	footer := surveyFooter{}
	for {
		page, err := c.api.Devices(c.ctx, opt.lanes, cursor, opt.devicesPerPage)
		if err != nil {
			return err
		}
		report, err := c.surveyPage(page.Rows, opt)
		if err != nil {
			return err
		}
		for _, device := range report {
			footer.Devices++
			switch {
			case !device.entry.Complete:
				footer.Incomplete++
			case device.entry.Observations > 0:
				footer.WithIssues++
			default:
				footer.Clean++
			}
			if opt.verbose {
				err = c.print(struct {
					model.FleetAuditEntry
					Issues []model.ReconcileIssue `json:"issues"`
				}{device.entry, device.findings})
			} else {
				err = c.print(device.entry)
			}
			if err != nil {
				return err
			}
		}
		if page.Next == "" {
			break
		}
		if page.Next == cursor {
			return model.Fail("protocol", "fleet continuation made no progress")
		}
		cursor = page.Next
	}
	if err := c.print(footer); err != nil {
		return err
	}
	if footer.Incomplete+footer.WithIssues > 0 {
		return fmt.Errorf("fleet audit found %d incomplete devices and %d completed scans with issues",
			footer.Incomplete, footer.WithIssues)
	}
	return nil
}

func (c cli) surveyPage(devices []model.Device, opt fleetOptions) ([]surveyedDevice, error) {
	results := make([]surveyedDevice, len(devices))
	jobs := make(chan int)
	var pool sync.WaitGroup
	for i := 0; i < min(opt.parallel, len(devices)); i++ {
		pool.Add(1)
		go func() {
			defer pool.Done()
			for index := range jobs {
				results[index] = c.surveyDevice(c.ctx, devices[index], opt)
			}
		}()
	}
	defer pool.Wait()
	defer close(jobs)
	for i := range devices {
		select {
		case jobs <- i:
		case <-c.ctx.Done():
			return nil, c.ctx.Err()
		}
	}
	return results, nil
}

func (c cli) surveyDevice(ctx context.Context, device model.Device, opt fleetOptions) surveyedDevice {
	survey := surveyedDevice{entry: model.FleetAuditEntry{DeviceID: device.ID}, findings: []model.ReconcileIssue{}}
	cursor := ""
	for i := 0; i < opt.commandPages; i++ {
		page, err := c.api.Audit(ctx, device.ID, cursor, opt.commandsPerPage)
		if err != nil {
			survey.entry.Failure = err.Error()
			return survey
		}
		survey.entry.AuditedThrough = page.Through
		survey.entry.Examined += int64(page.Examined)
		survey.entry.Observations += len(page.Issues)
		if opt.verbose {
			remaining := max(0, 2000-len(survey.findings))
			survey.findings = append(survey.findings, page.Issues[:min(remaining, len(page.Issues))]...)
		}
		survey.entry.Next = page.Next
		if page.Examined == 0 && len(page.Issues) > 0 {
			survey.entry.Failure = "physical source unavailable in this window"
			return survey
		}
		if page.Next == "" {
			survey.entry.Complete = true
			return survey
		}
		if page.Next == cursor {
			survey.entry.Failure = "audit cursor did not advance"
			return survey
		}
		cursor = page.Next
	}
	return survey
}
