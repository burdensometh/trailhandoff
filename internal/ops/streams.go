package ops

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"trailhandoff/internal/api"
	"trailhandoff/internal/model"
)

type importRecord struct {
	Line    int               `json:"line"`
	Result  *model.Submission `json:"result,omitempty"`
	Problem string            `json:"problem,omitempty"`
}

func (c cli) importRequests(args []string) error {
	f := c.flags("import")
	path := f.String("from", "-", "read newline-delimited requests from this file or stdin")
	start := f.Int("after-line", 0, "skip earlier lines before resuming")
	continueOnRejected := f.Bool("keep-going", false, "continue past invalid or rejected records")
	if err := parse(f, args); err != nil {
		return err
	}
	if *start < 0 {
		return model.Fail("invalid", "after-line must be nonnegative")
	}
	var stream io.Reader = c.in
	if *path != "-" {
		file, err := os.Open(*path)
		if err != nil {
			return err
		}
		defer file.Close()
		stream = file
	}
	lines := bufio.NewScanner(stream)
	lines.Buffer(make([]byte, 4096), 64<<10)
	lineNo := 0
	failures := 0
	for lines.Scan() {
		lineNo++
		text := strings.TrimSpace(lines.Text())
		if lineNo <= *start || text == "" {
			continue
		}
		if err := c.ctx.Err(); err != nil {
			return err
		}
		result, err := c.importLine(text)
		output := importRecord{Line: lineNo}
		if err != nil {
			output.Problem = err.Error()
		} else {
			output.Result = &result
		}
		if printErr := c.print(output); printErr != nil {
			return printErr
		}
		if err != nil {
			failures++
			if !*continueOnRejected || !rejected(err) {
				return fmt.Errorf("line %d: %w", lineNo, err)
			}
		}
	}
	if err := lines.Err(); err != nil {
		return fmt.Errorf("after line %d: %w", lineNo, err)
	}
	if failures != 0 {
		return fmt.Errorf("%d requests were rejected", failures)
	}
	return nil
}

func rejected(err error) bool {
	switch model.Code(err) {
	case "invalid", "conflict", "not_found", "forbidden":
		return true
	}
	return false
}

func (c cli) importLine(text string) (model.Submission, error) {
	var in model.Submit
	dec := json.NewDecoder(strings.NewReader(text))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&in); err != nil {
		return model.Submission{}, model.Fail("invalid", "request JSON: "+err.Error())
	}
	if err := dec.Decode(new(any)); !errors.Is(err, io.EOF) {
		return model.Submission{}, model.Fail("invalid", "line contains more than one JSON value")
	}
	resolved, err := in.Resolve()
	if err != nil {
		return model.Submission{}, err
	}
	in = resolved
	if err := in.Validate(); err != nil {
		return model.Submission{}, err
	}
	return c.api.Submit(c.ctx, in)
}

type exportFooter struct {
	Device           string `json:"device"`
	SubmittedThrough int64  `json:"submitted_through"`
	Records          int    `json:"records"`
	Cursor           string `json:"cursor,omitempty"`
	Complete         bool   `json:"complete"`
}

func (c cli) export(args []string) error {
	f := c.flags("export")
	id := f.String("device", "", "device identifier")
	state := f.String("state", "", "optional live command state")
	start := f.String("cursor", "", "resume from a previous page")
	limit := f.Int("page", 25, "records per page")
	pages := f.Int("pages", 0, "maximum pages, or zero to finish the stream")
	if err := parse(f, args); err != nil {
		return err
	}
	if err := model.Name(*id, "device"); err != nil {
		return err
	}
	if *state != "" && !model.ValidStatus(*state) {
		return model.Fail("invalid", "unknown command state")
	}
	if *pages < 0 || *limit < 1 || *limit > model.MaxPage {
		return model.Fail("invalid", "page count and size are out of range")
	}
	cursor := *start
	footer := exportFooter{Device: *id}
	for i := 0; *pages == 0 || i < *pages; i++ {
		page, err := c.api.Commands(c.ctx, *id, *state, cursor, *limit)
		if err != nil {
			return err
		}
		footer.SubmittedThrough = page.At
		for _, row := range page.Rows {
			if err := c.print(row); err != nil {
				return err
			}
			footer.Records++
		}
		footer.Cursor = page.Next
		if page.Next == "" {
			footer.Complete = true
			break
		}
		if page.Next == cursor {
			return model.Fail("protocol", "command continuation made no progress")
		}
		cursor = page.Next
	}
	return c.print(footer)
}

func (c cli) audit(args []string) error {
	f := c.flags("audit")
	id := f.String("device", "", "device identifier")
	start := f.String("cursor", "", "resume from a previous audit page")
	pageSize := f.Int("page", 25, "commands per page")
	maximum := f.Int("pages", 0, "maximum pages, or zero to finish the scan")
	if err := parse(f, args); err != nil {
		return err
	}
	if err := model.Name(*id, "device"); err != nil {
		return err
	}
	if *pageSize < 1 || *pageSize > model.MaxPage || *maximum < 0 {
		return model.Fail("invalid", "page count and size are out of range")
	}
	cursor := *start
	issues := 0
	for i := 0; *maximum == 0 || i < *maximum; i++ {
		page, err := c.api.Audit(c.ctx, *id, cursor, *pageSize)
		if err != nil {
			return err
		}
		if err := c.print(page); err != nil {
			return err
		}
		issues += len(page.Issues)
		if page.Next == "" || (page.Examined == 0 && len(page.Issues) > 0) {
			break
		}
		if page.Next == cursor {
			return model.Fail("protocol", "audit continuation made no progress")
		}
		cursor = page.Next
	}
	if issues > 0 {
		return fmt.Errorf("audit reported %d observations requiring review", issues)
	}
	return nil
}

func (c cli) inventory(args []string) error {
	f := c.flags("inventory")
	id := f.String("device", "", "device identifier")
	origin := f.String("simulator", "", "simulator HTTP origin")
	start := f.String("cursor", "", "resume a retained inventory snapshot")
	limit := f.Int("page", 50, "records per page")
	maximum := f.Int("pages", 0, "maximum pages or zero to finish the snapshot")
	if err := parse(f, args); err != nil {
		return err
	}
	if err := model.Name(*id, "device"); err != nil {
		return err
	}
	if *limit < 1 || *limit > model.MaxPage || *maximum < 0 {
		return model.Fail("invalid", "page count and size are out of range")
	}
	machine, err := api.NewClient(*origin, "", 0)
	if err != nil {
		return err
	}
	cursor := *start
	for i := 0; *maximum == 0 || i < *maximum; i++ {
		page, err := machine.Inventory(c.ctx, *id, cursor, *limit)
		if err != nil {
			return err
		}
		if err := c.print(page); err != nil {
			return err
		}
		if page.Next == "" {
			return nil
		}
		if page.Next == cursor {
			return model.Fail("protocol", "inventory continuation made no progress")
		}
		cursor = page.Next
	}
	return nil
}
