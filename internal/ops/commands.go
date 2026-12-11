package ops

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"time"

	"trailhandoff/internal/api"
	"trailhandoff/internal/model"
)

const usage = `Usage: trailhandoff ROLE | COMMAND

Services:
  coordinator              HTTP coordination and RabbitMQ publisher
  simulator                local device journals and inventory
  worker                   consume legacy or modern device work
  probe URL                check a health endpoint
  journal                  inspect a stopped simulator's durable volume
  verify-volume            compare a stopped volume with coordinator receipts

Operator and issuer commands:
  commission               initialize a synthetic device and register placement
  issue                    submit one cleanup
  revoke                   cancel a still-revocable command
  show                     show coordinator state and optional history
  lane                     show lane pressure and movement history
  readiness                review pending heads across a stable route epoch
  move                     conditional one- or multi-lane cutover
  handover                 transfer one duty group's dispatch authority to a new issuer
  groups                   list dispatch groups or show one group and its handover history
  import                   submit a newline-delimited request file
  export                   export coordinator command pages
  audit                    compare coordinator records with physical receipts
  fleet-audit              reconcile a roster with bounded parallelism
  inventory                read the physical retained-sample snapshot
  monitor                  report changing device and lane progress
  trace                    show command, route and physical receipt together

Use COMMAND -h for flags. Set TRAIL_API for the coordinator origin.
`

type cli struct {
	ctx context.Context
	api *api.Client
	in  io.Reader
	out io.Writer
	err io.Writer
}

func Run(ctx context.Context, args []string, in io.Reader, out, errOut io.Writer) error {
	if len(args) == 0 || args[0] == "-h" || args[0] == "help" {
		_, err := io.WriteString(out, usage)
		return err
	}
	log := logs(errOut)
	switch args[0] {
	case "coordinator", "simulator", "worker":
		if len(args) != 1 {
			return fmt.Errorf("%s accepts its configuration from environment variables", args[0])
		}
		switch args[0] {
		case "coordinator":
			return coordinator(ctx, log)
		case "simulator":
			return simulator(ctx, log)
		default:
			return worker(ctx, log)
		}
	case "probe":
		if len(args) != 2 {
			return fmt.Errorf("probe requires exactly one HTTP URL")
		}
		return probeHTTP(ctx, args[1])
	case "journal":
		return offline(ctx, out, errOut, args[1:])
	}
	client, err := api.NewClient(env("TRAIL_API", "http://127.0.0.1:8080"), "", 8*time.Second)
	if err != nil {
		return err
	}
	c := cli{ctx: ctx, api: client, in: in, out: out, err: errOut}
	var run func([]string) error
	switch args[0] {
	case "commission":
		run = c.commission
	case "issue":
		run = c.issue
	case "revoke":
		run = c.revoke
	case "show":
		run = c.show
	case "lane":
		run = c.lane
	case "readiness":
		run = c.readiness
	case "move":
		run = c.move
	case "handover":
		run = c.handover
	case "groups":
		run = c.groups
	case "import":
		run = c.importRequests
	case "export":
		run = c.export
	case "audit":
		run = c.audit
	case "inventory":
		run = c.inventory
	case "monitor":
		run = c.monitor
	case "trace":
		run = c.trace
	case "verify-volume":
		run = c.verifyVolume
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
	err = run(args[1:])
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	return err
}

func (c cli) flags(command string) *flag.FlagSet {
	f := flag.NewFlagSet(command, flag.ContinueOnError)
	f.SetOutput(c.err)
	return f
}

func parse(f *flag.FlagSet, args []string) error {
	if err := f.Parse(args); err != nil {
		return err
	}
	if len(f.Args()) != 0 {
		return fmt.Errorf("%s accepts named flags only", f.Name())
	}
	return nil
}

func (c cli) print(value any) error {
	return json.NewEncoder(c.out).Encode(value)
}

func (c cli) issue(args []string) error {
	f := c.flags("issue")
	device := f.String("device", "", "device identifier")
	issuer := f.String("issuer", "", "original issuer identifier")
	key := f.String("key", "", "stable issuer request key")
	class := f.String("class", "", "sample class")
	through := f.Int64("through", 0, "inclusive sample sequence ceiling")
	wait := f.Duration("wait", 0, "optional maximum wait for a terminal receipt")
	if err := parse(f, args); err != nil {
		return err
	}
	in := model.Submit{DeviceID: *device, Issuer: *issuer, Key: *key,
		Selector: model.Selector{Class: *class, Through: *through}}
	if err := in.Validate(); err != nil {
		return err
	}
	if *wait < 0 || *wait > 15*time.Minute {
		return fmt.Errorf("wait must be between zero and 15 minutes")
	}
	result, err := c.api.Submit(c.ctx, in)
	if err != nil {
		return err
	}
	if err := c.print(result); err != nil || *wait == 0 || model.Terminal(result.Command.Status) {
		return err
	}
	return c.waitCommand(result.Command.ID, *wait)
}

func (c cli) waitCommand(id string, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(c.ctx, timeout)
	defer cancel()
	tick := time.NewTicker(120 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
			command, err := c.api.Command(ctx, id)
			if err != nil {
				return err
			}
			if model.Terminal(command.Status) {
				return c.print(command)
			}
		}
	}
}

func (c cli) revoke(args []string) error {
	f := c.flags("revoke")
	id := f.String("id", "", "command identifier")
	issuer := f.String("issuer", "", "original issuer identifier")
	if err := parse(f, args); err != nil {
		return err
	}
	if err := model.Hex(*id, 32, "command id"); err != nil {
		return err
	}
	if err := model.Name(*issuer, "issuer"); err != nil {
		return err
	}
	command, err := c.api.Revoke(c.ctx, *id, model.Revoke{Issuer: *issuer})
	if err != nil {
		return err
	}
	return c.print(command)
}

func (c cli) show(args []string) error {
	f := c.flags("show")
	id := f.String("id", "", "command identifier")
	withHistory := f.Bool("history", false, "print command and transition records as JSON lines")
	if err := parse(f, args); err != nil {
		return err
	}
	if err := model.Hex(*id, 32, "command id"); err != nil {
		return err
	}
	result, err := c.api.Command(c.ctx, *id)
	if err != nil {
		return err
	}
	if err := c.print(result); err != nil || !*withHistory {
		return err
	}
	history, err := c.api.History(c.ctx, *id, 0, 50)
	if err != nil {
		return err
	}
	for _, event := range history.Rows {
		if err := c.print(event); err != nil {
			return err
		}
	}
	return nil
}
