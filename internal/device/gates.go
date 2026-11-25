package device

import (
	"context"
	"sort"
	"sync"

	"trailhandoff/internal/model"
)

const (
	BeforeCommit = "before_commit"
	AfterCommit  = "after_commit"
)

type Hold struct {
	DeviceID string `json:"device"`
	Order    int64  `json:"order"`
	Point    string `json:"point"`
}

type HoldState struct {
	Hold
	Pending  int    `json:"pending"`
	Arrivals uint64 `json:"arrivals"`
}

type gate struct {
	released chan struct{}
	pending  int
	arrivals uint64
}

type Gates struct {
	mu      sync.Mutex
	enabled bool
	active  map[Hold]*gate
}

func NewGates(enabled bool) *Gates {
	return &Gates{enabled: enabled, active: map[Hold]*gate{}}
}

func (g *Gates) Enabled() bool { return g.enabled }

func (g *Gates) Set(hold Hold) error {
	if !g.enabled {
		return model.Fail("not_found", "simulator controls are disabled")
	}
	if err := model.Name(hold.DeviceID, "device"); err != nil {
		return err
	}
	if hold.Order < 1 || hold.Order > model.MaxSequence || (hold.Point != BeforeCommit && hold.Point != AfterCommit) {
		return model.Fail("invalid", "invalid device hold position")
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.active[hold] != nil {
		return nil
	}
	if len(g.active) >= 64 {
		return model.Fail("conflict", "too many individual holds")
	}
	g.active[hold] = &gate{released: make(chan struct{})}
	return nil
}

func (g *Gates) Release(hold Hold) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if entry := g.active[hold]; entry != nil {
		delete(g.active, hold)
		close(entry.released)
	}
}

func (g *Gates) Active() []HoldState {
	g.mu.Lock()
	defer g.mu.Unlock()
	result := make([]HoldState, 0, len(g.active))
	for key, entry := range g.active {
		result = append(result, HoldState{Hold: key, Pending: entry.pending, Arrivals: entry.arrivals})
	}
	sort.Slice(result, func(i, j int) bool {
		a, b := result[i], result[j]
		if a.DeviceID != b.DeviceID {
			return a.DeviceID < b.DeviceID
		}
		if a.Order != b.Order {
			return a.Order < b.Order
		}
		return a.Point < b.Point
	})
	return result
}

func (g *Gates) Wait(ctx context.Context, id string, order int64, point string) error {
	if !g.enabled {
		return nil
	}
	g.mu.Lock()
	entry := g.active[Hold{DeviceID: id, Order: order, Point: point}]
	if entry == nil {
		g.mu.Unlock()
		return nil
	}
	entry.pending++
	entry.arrivals++
	g.mu.Unlock()
	defer func() {
		g.mu.Lock()
		entry.pending--
		g.mu.Unlock()
	}()
	select {
	case <-entry.released:
		return ctx.Err()
	case <-ctx.Done():
		return ctx.Err()
	}
}
