package ops

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"sort"
	"time"

	"trailhandoff/internal/model"
)

type monitorWindow struct {
	CapturedAt time.Time         `json:"captured_at"`
	Lane       model.LaneSummary `json:"lane"`
	Devices    []model.Device    `json:"devices"`
	Delta      []deviceDelta     `json:"delta,omitempty"`
}

type deviceDelta struct {
	ID        string `json:"id"`
	Admitted  int64  `json:"admitted"`
	Completed int64  `json:"completed"`
}

func (c cli) monitor(args []string) error {
	f := c.flags("monitor")
	id := f.String("lane", "", "lane identifier")
	interval := f.Duration("every", time.Second, "minimum time between reports")
	maximum := f.Int("count", 0, "number of samples, or zero to continue")
	changes := f.Bool("changes", false, "emit only changed summaries")
	if err := parse(f, args); err != nil {
		return err
	}
	if err := model.Name(*id, "lane id"); err != nil {
		return err
	}
	if *interval < 100*time.Millisecond || *interval > time.Minute || *maximum < 0 {
		return model.Fail("invalid", "invalid monitor interval or sample count")
	}
	tick := time.NewTicker(*interval)
	defer tick.Stop()
	var previous monitorWindow
	var hash [sha256.Size]byte
	for i := 0; *maximum == 0 || i < *maximum; i++ {
		if i > 0 {
			select {
			case <-c.ctx.Done():
				return c.ctx.Err()
			case <-tick.C:
			}
		}
		window, err := c.capture(*id)
		if err != nil {
			return err
		}
		body, _ := json.Marshal(window)
		currentHash := sha256.Sum256(body)
		if *changes && currentHash == hash {
			continue
		}
		hash = currentHash
		window.CapturedAt = time.Now().UTC()
		window.Delta = deltas(previous.Devices, window.Devices)
		if err := c.print(window); err != nil {
			return err
		}
		previous = window
	}
	return nil
}

func (c cli) capture(lane string) (monitorWindow, error) {
	summary, err := c.api.Summary(c.ctx, lane)
	if err != nil {
		return monitorWindow{}, err
	}
	result := monitorWindow{Lane: summary, Devices: []model.Device{}}
	cursor := ""
	for {
		page, err := c.api.Devices(c.ctx, lane, cursor, 100)
		if err != nil {
			return result, err
		}
		if len(result.Devices)+len(page.Rows) > 10000 {
			return result, fmt.Errorf("lane %s exceeds the monitor's 10000 device limit", lane)
		}
		result.Devices = append(result.Devices, page.Rows...)
		if page.Next == "" {
			return result, nil
		}
		if page.Next == cursor {
			return result, model.Fail("protocol", "device continuation made no progress")
		}
		cursor = page.Next
	}
}

func deltas(previous, current []model.Device) []deviceDelta {
	if previous == nil {
		return nil
	}
	index := make(map[string]model.Device, len(previous))
	for _, device := range previous {
		index[device.ID] = device
	}
	result := make([]deviceDelta, 0)
	for _, device := range current {
		old := index[device.ID]
		admitted, completed := device.Admitted-old.Admitted, device.Completed-old.Completed
		if admitted != 0 || completed != 0 {
			result = append(result, deviceDelta{ID: device.ID, Admitted: admitted, Completed: completed})
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	return result
}
