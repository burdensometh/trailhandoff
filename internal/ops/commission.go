package ops

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"trailhandoff/internal/api"
	"trailhandoff/internal/model"
)

type commissionResult struct {
	Device    model.Device        `json:"device"`
	Lane      model.Lane          `json:"lane"`
	Inventory model.DeviceMetrics `json:"inventory"`
}

func (c cli) commission(args []string) error {
	f := c.flags("commission")
	lane := f.String("lane", "", "lane identifier")
	owner := f.String("owner", model.Legacy, "owner if the lane does not already exist")
	simID := f.String("simulator", "", "simulator placement identifier")
	origin := f.String("simulator-url", "", "simulator HTTP origin")
	path := f.String("seed", "-", "initial seed JSON file or - for stdin")
	if err := parse(f, args); err != nil {
		return err
	}
	initial := model.LaneInput{ID: *lane, Owner: *owner}
	if err := initial.Validate(); err != nil {
		return err
	}
	if err := model.Name(*simID, "simulator id"); err != nil {
		return err
	}
	key, err := clusterKey()
	if err != nil {
		return err
	}
	simulator, err := api.NewClient(*origin, key, 8*time.Second)
	if err != nil {
		return err
	}
	seed, err := readSeed(c.in, *path)
	if err != nil {
		return err
	}

	existing, err := c.api.Device(c.ctx, seed.DeviceID)
	switch {
	case err == nil:
		if existing.LaneID != *lane || existing.Simulator != *simID {
			return model.Fail("conflict", "registered device has a different placement")
		}
	case model.Code(err) != "not_found":
		return err
	}
	laneState, err := c.api.Lane(c.ctx, *lane)
	if model.Code(err) == "not_found" {
		laneState, err = c.api.RegisterLane(c.ctx, initial)
	}
	if err != nil {
		return err
	}
	identity, err := simulator.SimulatorID(c.ctx)
	if err != nil {
		return err
	}
	if identity != *simID {
		return model.Fail("conflict", "simulator origin does not serve the requested placement")
	}
	initialized, err := simulator.Seed(c.ctx, seed)
	if err != nil {
		return err
	}
	registered, err := c.api.RegisterDevice(c.ctx, model.DeviceInput{
		ID: seed.DeviceID, LaneID: *lane, Simulator: *simID,
	})
	if err != nil {
		return err
	}
	return c.print(commissionResult{Device: registered, Lane: laneState, Inventory: initialized})
}

func readSeed(input io.Reader, path string) (model.Seed, error) {
	var seed model.Seed
	if path != "-" {
		file, err := os.Open(path)
		if err != nil {
			return seed, err
		}
		defer file.Close()
		input = file
	}
	doc := &io.LimitedReader{R: input, N: 5 << 20}
	reader := json.NewDecoder(doc)
	reader.DisallowUnknownFields()
	if err := reader.Decode(&seed); err != nil {
		return seed, fmt.Errorf("decode device seed: %w", err)
	}
	if err := reader.Decode(new(any)); !errors.Is(err, io.EOF) || doc.N == 0 {
		return seed, model.Fail("invalid", "expected one seed object within the 5 MiB limit")
	}
	return seed, seed.Validate()
}
