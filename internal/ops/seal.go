package ops

import (
	"time"

	"trailhandoff/internal/api"
	"trailhandoff/internal/model"
)

// seal moves a confirmed device-journal prefix out of the hot journal into a
// sealed segment on the simulator that owns the device volume.
func (c cli) seal(args []string) error {
	f := c.flags("seal")
	id := f.String("device", "", "device identifier")
	origin := f.String("simulator", "", "simulator HTTP origin")
	through := f.Int64("through", 0, "confirmed command order to seal through")
	if err := parse(f, args); err != nil {
		return err
	}
	if err := model.Name(*id, "device"); err != nil {
		return err
	}
	if *through < 1 || *through > model.MaxSequence {
		return model.Fail("invalid", "through must be a positive supported sample sequence")
	}
	key, err := clusterKey()
	if err != nil {
		return err
	}
	machine, err := api.NewClient(*origin, key, 8*time.Second)
	if err != nil {
		return err
	}
	report, err := machine.Seal(c.ctx, *id, *through)
	if err != nil {
		return err
	}
	return c.print(report)
}
