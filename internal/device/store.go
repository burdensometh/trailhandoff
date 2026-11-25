package device

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"sync"

	"trailhandoff/internal/model"
)

const suffix = ".trail"

type cell struct {
	mu       sync.Mutex
	journal  *journal
	unusable error
}

type Store struct {
	id    string
	root  *os.File
	log   *slog.Logger
	mu    sync.Mutex
	cells map[string]*cell
	Gates *Gates
}

func Open(id, path string, control bool, log *slog.Logger) (*Store, error) {
	if err := model.Name(id, "simulator id"); err != nil {
		return nil, err
	}
	root, err := rootLock(path)
	if err != nil {
		return nil, err
	}
	return &Store{id: id, root: root, log: log, cells: map[string]*cell{}, Gates: NewGates(control)}, nil
}

func (s *Store) ID() string { return s.id }

func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var errs []error
	for _, c := range s.cells {
		c.mu.Lock()
		if c.journal != nil {
			errs = append(errs, c.journal.file.Close())
		}
		c.mu.Unlock()
	}
	return errors.Join(append(errs, s.root.Close())...)
}

func (s *Store) withCell(id string, create *model.Seed, fn func(*cell) error) error {
	if err := model.Name(id, "device"); err != nil {
		return err
	}
	s.mu.Lock()
	c := s.cells[id]
	if c == nil {
		path := filepath.Join(s.root.Name(), id+suffix)
		_, err := os.Stat(path)
		if errors.Is(err, os.ErrNotExist) && create != nil {
			err = createJournal(s.root, path, *create)
		}
		if err != nil {
			s.mu.Unlock()
			if errors.Is(err, os.ErrNotExist) {
				return model.Fail("not_found", "device journal is absent")
			}
			return err
		}
		c = &cell{}
		// Publish the cell while holding its mutex, then allow other devices
		// to open and recover their own journals independently.
		c.mu.Lock()
		s.cells[id] = c
		s.mu.Unlock()
		defer c.mu.Unlock()
		c.journal, c.unusable = openJournal(path, id)
		return s.use(id, c, fn)
	}
	s.mu.Unlock()
	c.mu.Lock()
	defer c.mu.Unlock()
	return s.use(id, c, fn)
}

func (s *Store) use(id string, c *cell, fn func(*cell) error) error {
	if c.unusable != nil {
		s.log.Error("device journal unavailable", "device", id, "error", c.unusable)
		return model.Fail("journal_unavailable", "device journal could not be recovered")
	}
	return fn(c)
}

func (s *Store) Seed(seed model.Seed) (model.DeviceMetrics, error) {
	if err := seed.Validate(); err != nil {
		return model.DeviceMetrics{}, err
	}
	seed.Samples = append([]model.Sample{}, seed.Samples...)
	sort.Slice(seed.Samples, func(i, j int) bool { return seed.Samples[i].ID < seed.Samples[j].ID })
	var result model.DeviceMetrics
	err := s.withCell(seed.DeviceID, &seed, func(c *cell) error {
		want, _ := json.Marshal(seed)
		have, _ := json.Marshal(c.journal.seed)
		if string(want) != string(have) {
			return model.Fail("conflict", "device already has a different initial inventory")
		}
		result = metrics(c.journal)
		return nil
	})
	return result, err
}

func (s *Store) Apply(ctx context.Context, grant model.Grant) (model.Receipt, error) {
	if err := grant.Validate(); err != nil {
		return model.Receipt{}, err
	}
	if grant.Simulator != s.id {
		return model.Receipt{}, model.Fail("forbidden", "grant has a different simulator placement")
	}
	if err := s.Gates.Wait(ctx, grant.DeviceID, grant.Order, BeforeCommit); err != nil {
		return model.Receipt{}, err
	}
	var result model.Receipt
	err := s.withCell(grant.DeviceID, nil, func(c *cell) error {
		j := c.journal
		if previous := j.commands[grant.CommandID]; previous > 0 {
			r := j.receipts[previous-1]
			if err := r.Verify(grant); err != nil {
				return err
			}
			if err := j.replay(r); err != nil {
				c.unusable = err
				return fmt.Errorf("record replay for %s order %d: %w", grant.DeviceID, grant.Order, err)
			}
			result = r
			return nil
		}
		if grant.Order != int64(len(j.receipts))+1 {
			return model.Fail("out_of_order", "grant does not follow the device journal head")
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		r, err := j.append(grant)
		if err != nil {
			c.unusable = err
			return fmt.Errorf("commit device %s order %d: %w", grant.DeviceID, grant.Order, err)
		}
		result = r
		return nil
	})
	if err != nil {
		return model.Receipt{}, err
	}
	return result, s.Gates.Wait(ctx, grant.DeviceID, grant.Order, AfterCommit)
}
