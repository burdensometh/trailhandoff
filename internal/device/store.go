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

// Seal moves the confirmed command prefix through order `through` out of the
// hot journal into a sealed segment. The prefix remains queryable with its
// original receipts; only the physical hot file is shortened. Appends can
// continue while the segment file is being materialized.
func (s *Store) Seal(id string, through int64) (SealReport, error) {
	if err := model.Name(id, "device"); err != nil {
		return SealReport{}, err
	}
	if through < 1 || through > model.MaxSequence {
		return SealReport{}, model.Fail("invalid", "seal order must be a positive supported sequence")
	}
	dir := filepath.Join(s.root.Name())
	for attempt := 0; attempt < sealTries; attempt++ {
		// Phase one: snapshot the prefix under the cell lock, then release it so
		// new command frames can append while the segment is being written.
		var (
			j    *journal
			snap *prefixSnapshot
		)
		err := s.withCell(id, nil, func(c *cell) error {
			j = c.journal
			if through > int64(len(j.receipts)) {
				return model.Fail("invalid", "seal order is ahead of the confirmed journal head")
			}
			if through <= j.sealedThrough {
				return model.Fail("conflict", "that prefix is already sealed")
			}
			removeStaleTemps(dir, id)
			snapshot, err := j.snapshotPrefix(through)
			if err != nil {
				return err
			}
			snap = snapshot
			return nil
		})
		if err != nil {
			return SealReport{}, err
		}
		// Segment materialization happens without holding the cell lock; the
		// snapshot's split offset stays valid because journals are append-only.
		tempSegment, err := j.writeSegment(dir, snap)
		if err != nil {
			return SealReport{}, err
		}
		// Phase two: publish the segment and swap the hot journal under the lock.
		var report SealReport
		err = s.withCell(id, nil, func(c *cell) error {
			var commitErr error
			report, commitErr = c.journal.commitSeal(dir, snap, tempSegment)
			if commitErr != nil && model.Code(commitErr) != "conflict" {
				c.unusable = commitErr
			}
			return commitErr
		})
		if err == nil {
			s.log.Info("sealed device journal prefix", "device", id, "segment", report.Segment,
				"through", report.SealedThrough, "sealed_bytes", report.SealedBytes, "hot_bytes", report.HotBytes)
			return report, nil
		}
		if model.Code(err) != "conflict" {
			return SealReport{}, err
		}
	}
	return SealReport{}, model.Fail("conflict", "seal could not complete under concurrent prefix movement")
}
