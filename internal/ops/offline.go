package ops

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"trailhandoff/internal/device"
	"trailhandoff/internal/model"
)

func offline(ctx context.Context, out, errOut io.Writer, args []string) error {
	cli := cli{ctx: ctx, out: out, err: errOut}
	f := cli.flags("journal")
	path := f.String("root", env("TRAIL_JOURNALS", ""), "stopped simulator volume root")
	id := f.String("device", "", "inspect one device, or enumerate the whole stopped volume")
	receipts := f.Bool("receipts", false, "also emit decoded receipts")
	from := f.Int64("from", 1, "first emitted command order")
	through := f.Int64("through", model.MaxSequence, "last emitted command order")
	requireClean := f.Bool("require-clean", false, "fail if the reader encounters a partial trailing frame")
	if err := parse(f, args); err != nil {
		return err
	}
	if *path == "" {
		return fmt.Errorf("journal root is required")
	}
	if *receipts && (*id == "" || *requireClean) {
		return fmt.Errorf("receipt export requires one device; inspect metadata separately for a strict tail check")
	}
	handle, err := device.OpenOffline(*path)
	if err != nil {
		return err
	}
	defer handle.Close()
	if *receipts {
		return handle.Export(ctx, *id, *from, *through, out)
	}
	ids := []string{*id}
	if *id == "" {
		ids, err = handle.Devices()
		if err != nil {
			return err
		}
	}
	results := json.NewEncoder(out)
	var failed []error
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return err
		}
		window, err := handle.Inspect(ctx, id, nil)
		if err != nil {
			failed = append(failed, err)
			continue
		}
		if err := results.Encode(window); err != nil {
			return err
		}
		if *requireClean && window.Tail != 0 {
			failed = append(failed, fmt.Errorf("journal %s has %d uncommitted bytes", id, window.Tail))
		}
	}
	return errors.Join(failed...)
}
