package device

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"syscall"
	"time"

	"trailhandoff/internal/model"
)

const maxFrame = 5 << 20

type entry struct {
	Version int            `json:"v"`
	Seed    *model.Seed    `json:"seed,omitempty"`
	Grant   *model.Grant   `json:"grant,omitempty"`
	Receipt *model.Receipt `json:"receipt,omitempty"`
	Replay  *replayRecord  `json:"replay,omitempty"`
}

type replayRecord struct {
	CommandID    string    `json:"command"`
	Order        int64     `json:"order"`
	EffectDigest string    `json:"effect_digest"`
	ObservedAt   time.Time `json:"observed_at"`
}

type journal struct {
	file          *os.File
	id            string
	seed          model.Seed
	removedAt     map[string]int64
	receipts      []model.Receipt
	commands      map[string]int64
	applied       int64
	cancelled     int64
	bytes         int64
	tailRecovered int64
	replays       uint64
}

func newJournal(file *os.File, id string) *journal {
	return &journal{
		file: file, id: id, removedAt: make(map[string]int64),
		commands: make(map[string]int64),
	}
}

func openJournal(path, id string) (*journal, error) {
	file, err := os.OpenFile(path, os.O_RDWR|os.O_APPEND, 0600)
	if err != nil {
		return nil, err
	}
	j := newJournal(file, id)
	if err := j.recover(); err != nil {
		file.Close()
		return nil, err
	}
	return j, nil
}

func (j *journal) recover() error {
	reader := frames(j.file)
	for {
		line, err := reader.next()
		if errors.Is(err, io.EOF) {
			if j.seed.DeviceID == "" {
				return fmt.Errorf("%s journal has no complete seed", j.id)
			}
			if len(line) > 0 {
				if err := j.file.Truncate(j.bytes); err != nil {
					return err
				}
				if err := j.file.Sync(); err != nil {
					return err
				}
				j.tailRecovered = int64(len(line))
			}
			return nil
		}
		if err != nil {
			return fmt.Errorf("device %s journal offset %d: %w", j.id, j.bytes, err)
		}
		if err := j.decode(line[:len(line)-1]); err != nil {
			return fmt.Errorf("device %s journal offset %d: %w", j.id, j.bytes, err)
		}
		j.bytes += int64(len(line))
	}
}

func (j *journal) decode(line []byte) error {
	digest, body, found := bytes.Cut(line, []byte{' '})
	if !found || string(digest) != model.Digest(body) {
		return errors.New("journal checksum mismatch")
	}
	var e entry
	if err := json.Unmarshal(body, &e); err != nil {
		return err
	}
	if e.Version != 1 {
		return errors.New("unsupported journal frame version")
	}
	if j.seed.DeviceID == "" {
		if e.Seed == nil || e.Grant != nil || e.Receipt != nil || e.Replay != nil || e.Seed.DeviceID != j.id {
			return errors.New("bad initial device seed")
		}
		if err := e.Seed.Validate(); err != nil {
			return err
		}
		j.seed = *e.Seed
		return nil
	}
	if e.Replay != nil {
		if e.Seed != nil || e.Grant != nil || e.Receipt != nil {
			return errors.New("mixed replay frame")
		}
		r := e.Replay
		if r.ObservedAt.IsZero() || r.Order <= 0 || j.commands[r.CommandID] != r.Order ||
			j.receipts[r.Order-1].EffectDigest != r.EffectDigest {
			return errors.New("replay frame does not identify an earlier receipt")
		}
		j.replays++
		return nil
	}
	if e.Seed != nil || e.Grant == nil || e.Receipt == nil {
		return errors.New("bad command frame")
	}
	if err := e.Grant.Validate(); err != nil {
		return err
	}
	if e.Grant.DeviceID != j.id || e.Grant.Order != int64(len(j.receipts))+1 || j.commands[e.Grant.CommandID] != 0 {
		return errors.New("journal command identity or order mismatch")
	}
	if err := e.Receipt.Verify(*e.Grant); err != nil {
		return err
	}
	expected := j.evaluate(*e.Grant, e.Receipt.RecordedAt)
	if expected.EffectDigest != e.Receipt.EffectDigest {
		return errors.New("journal physical effect does not match grant")
	}
	j.record(*e.Receipt)
	return nil
}

func (j *journal) evaluate(g model.Grant, recorded time.Time) model.Receipt {
	receipt := model.Receipt{
		DeviceID: j.id, CommandID: g.CommandID, Order: g.Order,
		GrantDigest: g.Fingerprint(), RecordedAt: recorded.UTC(), Removed: []string{},
	}
	if g.Disposition == model.Cancel {
		receipt.Outcome = model.Cancelled
		return receipt.Seal()
	}
	receipt.Outcome = model.Applied
	// A combined cleanup evaluates every class ceiling against the same
	// immutable seed and records the complete sorted union in this one receipt.
	// Samples already removed by earlier orders stay excluded via removedAt.
	for _, limit := range g.Selector.Limits() {
		for _, sample := range j.seed.Samples {
			if sample.Class == limit.Class && sample.Sequence <= limit.Through && j.removedAt[sample.ID] == 0 {
				receipt.Removed = append(receipt.Removed, sample.ID)
			}
		}
	}
	sort.Strings(receipt.Removed)
	receipt.Removed = slices.Compact(receipt.Removed)
	return receipt.Seal()
}

func (j *journal) record(r model.Receipt) {
	for _, id := range r.Removed {
		j.removedAt[id] = r.Order
	}
	j.commands[r.CommandID] = r.Order
	j.receipts = append(j.receipts, r)
	if r.Outcome == model.Applied {
		j.applied++
	} else {
		j.cancelled++
	}
}

func frame(e entry) ([]byte, error) {
	body, err := json.Marshal(e)
	if err != nil {
		return nil, err
	}
	line := append([]byte(model.Digest(body)+" "), body...)
	line = append(line, '\n')
	if len(line) >= maxFrame {
		return nil, errors.New("journal entry exceeds maximum")
	}
	return line, nil
}

func (j *journal) append(g model.Grant) (model.Receipt, error) {
	r := j.evaluate(g, time.Now())
	if err := j.write(entry{Version: 1, Grant: &g, Receipt: &r}); err != nil {
		return model.Receipt{}, err
	}
	j.record(r)
	return r, nil
}

func (j *journal) replay(r model.Receipt) error {
	marker := replayRecord{CommandID: r.CommandID, Order: r.Order,
		EffectDigest: r.EffectDigest, ObservedAt: time.Now().UTC()}
	if err := j.write(entry{Version: 1, Replay: &marker}); err != nil {
		return err
	}
	j.replays++
	return nil
}

func (j *journal) write(e entry) error {
	line, err := frame(e)
	if err != nil {
		return err
	}
	n, err := j.file.Write(line)
	if err != nil {
		return err
	}
	if n != len(line) {
		return io.ErrShortWrite
	}
	if err := j.file.Sync(); err != nil {
		return err
	}
	j.bytes += int64(n)
	return nil
}

func createJournal(root *os.File, path string, seed model.Seed) error {
	line, err := frame(entry{Version: 1, Seed: &seed})
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(root.Name(), ".seed-")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	n, writeErr := tmp.Write(line)
	if writeErr == nil && n != len(line) {
		writeErr = io.ErrShortWrite
	}
	if writeErr == nil {
		writeErr = tmp.Sync()
	}
	closeErr := tmp.Close()
	if err := errors.Join(writeErr, closeErr); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return err
	}
	return root.Sync()
}

func rootLock(path string) (*os.File, error) {
	if err := os.MkdirAll(path, 0700); err != nil {
		return nil, err
	}
	root, err := os.Open(filepath.Clean(path))
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(root.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		root.Close()
		return nil, fmt.Errorf("cannot lock simulator directory %s: %w", path, err)
	}
	return root, nil
}
