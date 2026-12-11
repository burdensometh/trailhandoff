package ops

import (
	"context"
	"fmt"
	"time"

	"trailhandoff/internal/api"
	"trailhandoff/internal/model"
)

// detailVerification is the final summary printed after a full detail scan.
type detailVerification struct {
	Command      string `json:"command"`
	Device       string `json:"device"`
	Source       string `json:"source"`
	Count        int    `json:"count"`
	Digest       string `json:"digest"`
	EffectDigest string `json:"effect_digest"`
	Verified     bool   `json:"verified"`
	Pages        int    `json:"pages"`
}

func (c cli) details(args []string) error {
	f := c.flags("details")
	id := f.String("command", "", "terminal command identifier")
	simulatorURL := f.String("simulator-url", "", "optional simulator origin for the physical journal detail source")
	pageSize := f.Int("page", model.DetailDefaultLimit, "entries per page (1..200)")
	cursor := f.String("cursor", "", "resume from a detail cursor; a resumed scan is not fully digest-verified")
	verify := f.Bool("verify", true, "assemble every page of a fresh scan and verify the manifest digest")
	if err := parse(f, args); err != nil {
		return err
	}
	if err := model.Hex(*id, 32, "command id"); err != nil {
		return err
	}
	if *pageSize < 1 || *pageSize > model.MaxPage {
		return model.Fail("invalid", "page size must be between 1 and 200")
	}

	var source string
	var fetch func(context.Context, string) (model.Detail, error)
	if *simulatorURL != "" {
		sim, err := api.NewClient(*simulatorURL, "", 8*time.Second)
		if err != nil {
			return err
		}
		// The device resource is namespaced by the command's device; resolve
		// it from the coordinator terminal record first.
		command, err := c.api.Command(c.ctx, *id)
		if err != nil {
			return err
		}
		source = "physical-journal"
		fetch = func(ctx context.Context, cur string) (model.Detail, error) {
			return sim.ReceiptDetails(ctx, command.DeviceID, *id, cur, *pageSize)
		}
	} else {
		source = "coordinator-ledger"
		fetch = func(ctx context.Context, cur string) (model.Detail, error) {
			return c.api.CommandDetails(ctx, *id, cur, *pageSize)
		}
	}

	fullScan := *cursor == ""
	var assembled []string
	if *verify && fullScan {
		assembled = []string{}
	}
	pages := 0
	var manifest model.Detail
	for cur := *cursor; ; pages++ {
		page, err := fetch(c.ctx, cur)
		if err != nil {
			return err
		}
		if pages == 0 {
			manifest = page
		}
		if err := c.print(page); err != nil {
			return err
		}
		assembled = append(assembled, page.Rows...)
		if page.Next == "" {
			manifest = page
			break
		}
		if page.Next == cur {
			return model.Fail("protocol", "detail continuation made no progress")
		}
		cur = page.Next
	}

	// A cursor resume covers only the tail of the stream; the complete digest
	// check is defined for a fresh scan from the first page.
	if !fullScan {
		return nil
	}
	if *verify {
		if err := manifest.VerifyDetail(assembled, manifest.EffectDigest); err != nil {
			return err
		}
		return c.print(detailVerification{
			Command: manifest.CommandID, Device: manifest.DeviceID, Source: source,
			Count: manifest.Count, Digest: manifest.Digest, EffectDigest: manifest.EffectDigest,
			Verified: true, Pages: pages + 1,
		})
	}
	if manifest.Count != len(assembled) {
		return fmt.Errorf("detail scan assembled %d of %d entries", len(assembled), manifest.Count)
	}
	return nil
}
