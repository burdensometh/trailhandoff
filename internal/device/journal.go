package device

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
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
	Seal    *sealMarker    `json:"seal,omitempty"`
	Archive *segmentHeader `json:"archive,omitempty"`
}

type replayRecord struct {
	CommandID    string    `json:"command"`
	Order        int64     `json:"order"`
	EffectDigest string    `json:"effect_digest"`
	ObservedAt   time.Time `json:"observed_at"`
}

// sealMarker is written into the hot journal when a confirmed prefix moves
// into a sealed segment. The hot journal then starts again after the marker.
type sealMarker struct {
	Segment      int    `json:"segment"`
	Through      int64  `json:"through"`
	PrefixDigest string `json:"prefix_digest"`
}

// segmentHeader is the first frame of a sealed segment file.
type segmentHeader struct {
	Device          string `json:"device"`
	Segment         int    `json:"segment"`
	Through         int64  `json:"through"`
	PreviousDigest  string `json:"previous_digest"`
	PrefixDigest    string `json:"prefix_digest"`
	SeedDigest      string `json:"seed_digest"`
	InventoryDigest string `json:"inventory_digest"`
	Frames          int64  `json:"frames"`
	Bytes           int64  `json:"bytes"`
}

type journal struct {
	file          *os.File
	id            string
	path          string
	seed          model.Seed
	removedAt     map[string]int64
	receipts      []model.Receipt
	commands      map[string]int64
	applied       int64
	cancelled     int64
	bytes         int64
	tailRecovered int64
	replays       uint64
	segments      []string
	sealedThrough int64
	nextSegment   int
	prefixDigest  string
	// globalDigest hashes the whole logical frame stream (sealed segment data
	// frames plus the hot journal) in physical order, matching the offline
	// inspection prefix digest. It is distinct from the segment-chain digest.
	globalDigest string
}

func newJournal(file *os.File, id string) *journal {
	return &journal{
		file: file, id: id, removedAt: make(map[string]int64),
		commands: make(map[string]int64), nextSegment: 1,
	}
}

func openJournal(path, id string) (*journal, error) {
	file, err := os.OpenFile(path, os.O_RDWR|os.O_APPEND, 0600)
	if err != nil {
		return nil, err
	}
	j := newJournal(file, id)
	j.path = path
	// Phase one: read the seed frame, then replay sealed prefix segments.
	seedHandle, err := os.Open(path)
	if err != nil {
		file.Close()
		return nil, err
	}
	seedLine, err := frames(seedHandle).next()
	seedHandle.Close()
	if err != nil {
		file.Close()
		if errors.Is(err, io.EOF) {
			return nil, fmt.Errorf("%s journal has no complete seed", id)
		}
		return nil, err
	}
	seed, err := decodeSeed(seedLine[:len(seedLine)-1], id)
	if err != nil {
		file.Close()
		return nil, err
	}
	j.seed = *seed
	if err := j.loadSegments(); err != nil {
		file.Close()
		return nil, err
	}
	// If a crash landed after the segment was published but before the hot
	// journal was rewritten, the hot file still carries the full old prefix.
	// Finish that pending swap before replaying the hot tail.
	if err := j.completePendingSeal(); err != nil {
		file.Close()
		return nil, err
	}
	// Phase two: replay the hot journal (marker, tail frames, partial tail).
	if err := j.recover(); err != nil {
		file.Close()
		return nil, err
	}
	// The volume-wide digest is defined over the physical frame layout; compute
	// it from sealed segment data frames plus the hot journal so it matches the
	// offline inspection digest exactly.
	digest, err := j.rebuildGlobalDigest()
	if err != nil {
		file.Close()
		return nil, err
	}
	j.globalDigest = digest
	return j, nil
}

func (j *journal) recover() error {
	reader := frames(j.file)
	// The seed frame was validated and hashed before segment replay; skip it.
	if _, err := reader.next(); err != nil {
		return fmt.Errorf("device %s journal: %w", j.id, err)
	}
	for {
		line, err := reader.next()
		if errors.Is(err, io.EOF) {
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
		if err := j.decodeHot(line[:len(line)-1]); err != nil {
			return fmt.Errorf("device %s journal offset %d: %w", j.id, j.bytes, err)
		}
		j.bytes += int64(len(line))
	}
}

// decodeHot validates frames of the live journal after sealed prefix replay.
func (j *journal) decodeHot(line []byte) error {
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
	if e.Seed != nil || e.Archive != nil {
		return errors.New("unexpected frame in hot journal")
	}
	if e.Seal != nil {
		return j.decodeSeal(e.Seal)
	}
	if e.Replay != nil {
		if e.Grant != nil || e.Receipt != nil {
			return errors.New("mixed replay frame")
		}
		r := e.Replay
		// A replay may reference a receipt that now lives in a sealed segment;
		// the command index and effect digest are the authoritative identity.
		if r.ObservedAt.IsZero() || r.Order < 1 || r.Order > int64(len(j.receipts)) ||
			j.commands[r.CommandID] != r.Order ||
			j.receipts[r.Order-1].EffectDigest != r.EffectDigest {
			return errors.New("replay frame does not identify an earlier receipt")
		}
		j.replays++
		return nil
	}
	if e.Grant == nil || e.Receipt == nil {
		return errors.New("bad command frame")
	}
	if err := e.Grant.Validate(); err != nil {
		return err
	}
	expectedOrder := int64(len(j.receipts)) + 1
	if e.Grant.DeviceID != j.id || e.Grant.Order != expectedOrder ||
		e.Grant.Order <= j.sealedThrough || j.commands[e.Grant.CommandID] != 0 {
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
	if e.Seed != nil {
		if j.seed.DeviceID != "" || e.Grant != nil || e.Receipt != nil || e.Replay != nil ||
			e.Seal != nil || e.Archive != nil || e.Seed.DeviceID != j.id {
			return errors.New("bad device seed frame")
		}
		if err := e.Seed.Validate(); err != nil {
			return err
		}
		j.seed = *e.Seed
		return nil
	}
	if e.Archive != nil {
		// Segment headers live in segment files, never in the hot journal.
		return errors.New("unexpected archive frame in hot journal")
	}
	if e.Seal != nil {
		return j.decodeSeal(e.Seal)
	}
	if j.seed.DeviceID == "" {
		return errors.New("bad initial device seed")
	}
	if e.Replay != nil {
		if e.Grant != nil || e.Receipt != nil {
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
	if e.Grant == nil || e.Receipt == nil {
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

func (j *journal) decodeSeal(marker *sealMarker) error {
	if marker == nil || marker.Through < 1 || marker.Segment < 1 || marker.PrefixDigest == "" {
		return errors.New("bad seal marker")
	}
	if j.seed.DeviceID == "" {
		return errors.New("seal marker precedes device seed")
	}
	// On reopen the named segment has already been replayed, so the marker
	// names the last existing segment; on the live swap path no segment replay
	// ran, so it names the segment being attached. Both shapes reduce to the
	// same invariant: marker through/digest match the replayed prefix.
	if marker.Through != j.sealedThrough || marker.PrefixDigest != j.prefixDigest {
		return errors.New("seal marker does not match sealed segments")
	}
	if len(j.segments) > 0 {
		if marker.Segment != len(j.segments) {
			return errors.New("seal marker segment number does not match stored segments")
		}
	} else if marker.Segment != j.nextSegment {
		return errors.New("seal marker segment number does not follow the journal chain")
	}
	if int64(len(j.receipts)) != marker.Through {
		return errors.New("seal marker does not bound the replayed prefix")
	}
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
	for _, sample := range j.seed.Samples {
		if sample.Class == g.Selector.Class && sample.Sequence <= g.Selector.Through && j.removedAt[sample.ID] == 0 {
			receipt.Removed = append(receipt.Removed, sample.ID)
		}
	}
	sort.Strings(receipt.Removed)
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
	// Keep the volume-wide digest current for frames appended after the last
	// seal. Before the first seal the digest is rebuilt on demand, so only fold
	// in the new line once a sealed layout exists.
	if j.sealedThrough > 0 {
		hasher := sha256.New()
		if raw, decodeErr := hex.DecodeString(j.globalDigest); decodeErr == nil {
			hasher.Write(raw)
		}
		hasher.Write(line)
		j.globalDigest = hex.EncodeToString(hasher.Sum(nil))
	}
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
