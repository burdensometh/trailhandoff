package device

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"trailhandoff/internal/model"
)

type Inspection struct {
	Device          string `json:"device"`
	Head            int64  `json:"head"`
	Bytes           int64  `json:"complete_bytes"`
	Tail            int64  `json:"incomplete_tail"`
	Applied         int64  `json:"applied"`
	Cancelled       int64  `json:"cancelled"`
	Replays         uint64 `json:"replays"`
	SeedDigest      string `json:"seed_digest"`
	PrefixDigest    string `json:"prefix_digest"`
	InventoryDigest string `json:"inventory_digest"`
	Retained        int    `json:"retained"`
	Effects         int    `json:"effects"`
	SealedThrough   int64  `json:"sealed_through"`
	Segments        int    `json:"segments"`
	SealedBytes     int64  `json:"sealed_bytes"`
}

type InspectionError struct {
	Device string
	Offset int64
	Cause  error
}

func (e *InspectionError) Error() string {
	return fmt.Sprintf("journal %s at byte %d: %s", e.Device, e.Offset, e.Cause)
}

func (e *InspectionError) Unwrap() error { return e.Cause }

type Offline struct {
	root *os.File
}

func OpenOffline(path string) (*Offline, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("journal volume root is not a directory")
	}
	root, err := os.Open(filepath.Clean(path))
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(root.Fd()), syscall.LOCK_SH|syscall.LOCK_NB); err != nil {
		root.Close()
		return nil, fmt.Errorf("journal volume is owned by a running simulator: %w", err)
	}
	return &Offline{root: root}, nil
}

func (o *Offline) Close() error { return o.root.Close() }

func (o *Offline) Devices() ([]string, error) {
	files, err := os.ReadDir(o.root.Name())
	if err != nil {
		return nil, err
	}
	devices := make([]string, 0, len(files))
	for _, file := range files {
		if !strings.HasSuffix(file.Name(), suffix) {
			continue
		}
		id := strings.TrimSuffix(file.Name(), suffix)
		if !file.Type().IsRegular() || model.Name(id, "stored device") != nil {
			return nil, fmt.Errorf("unexpected device journal filename %q", file.Name())
		}
		devices = append(devices, id)
	}
	return devices, nil
}

func (o *Offline) Inspect(ctx context.Context, id string, receipt func(model.Receipt) error) (Inspection, error) {
	if err := model.Name(id, "device"); err != nil {
		return Inspection{}, err
	}
	path := filepath.Join(o.root.Name(), id+suffix)
	metadata, err := os.Lstat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return Inspection{}, model.Fail("not_found", "offline journal is absent")
	}
	if err != nil {
		return Inspection{}, err
	}
	if !metadata.Mode().IsRegular() {
		return Inspection{}, fmt.Errorf("journal file is not a regular file")
	}
	return inspectVolume(ctx, o.root.Name(), id, receipt)
}

// journalWalker replays raw frames into an empty journal while maintaining the
// volume-wide prefix digest and emitting decoded receipts in command order.
type journalWalker struct {
	state      *journal
	prefixHash hash.Hash
	result     *Inspection
	receipt    func(model.Receipt) error
}

func newWalker(id string, receipt func(model.Receipt) error) *journalWalker {
	return &journalWalker{
		state:      newJournal(nil, id),
		prefixHash: sha256.New(),
		receipt:    receipt,
		result:     &Inspection{Device: id},
	}
}

func (w *journalWalker) fail(offset int64, cause error) error {
	return &InspectionError{Device: w.state.id, Offset: offset, Cause: cause}
}

// consumeFrame decodes one complete raw frame line (including its newline).
func (w *journalWalker) consumeFrame(line []byte, hot bool) error {
	w.prefixHash.Write(line)
	w.result.Bytes += int64(len(line))
	before := len(w.state.receipts)
	var err error
	if hot && w.state.sealedThrough > 0 {
		err = w.state.decodeHot(bytes.TrimSuffix(line, []byte{'\n'}))
	} else {
		err = w.state.decode(bytes.TrimSuffix(line, []byte{'\n'}))
	}
	if err != nil {
		return err
	}
	if len(w.state.receipts) > before && w.receipt != nil {
		return w.receipt(w.state.receipts[before])
	}
	return nil
}

// consumeSegmentFrame folds a sealed segment's raw frame bytes into the
// volume-wide prefix digest. The segment's internal chaining digest is tracked
// separately for tamper detection and must not be mixed into this hash, which
// covers the logical frame stream only.
func (w *journalWalker) consumeSegmentFrame(line []byte) {
	w.prefixHash.Write(line)
}

func (w *journalWalker) finish(tail int64) (Inspection, error) {
	if w.state.seed.DeviceID == "" {
		return *w.result, errors.New("missing complete seed record")
	}
	w.result.Tail = tail
	w.result.Head = int64(len(w.state.receipts))
	w.result.Applied = w.state.applied
	w.result.Cancelled = w.state.cancelled
	w.result.Replays = w.state.replays
	w.result.Effects = len(w.state.removedAt)
	w.result.Retained = len(w.state.seed.Samples) - w.result.Effects
	w.result.SealedThrough = w.state.sealedThrough
	w.result.Segments = len(w.state.segments)
	inventory := make([]model.Sample, 0, w.result.Retained)
	for _, sample := range w.state.seed.Samples {
		if w.state.removedAt[sample.ID] == 0 {
			inventory = append(inventory, sample)
		}
	}
	body, _ := json.Marshal(w.state.seed)
	w.result.SeedDigest = model.Digest(body)
	body, _ = json.Marshal(inventory)
	w.result.InventoryDigest = model.Digest(body)
	w.result.PrefixDigest = hex.EncodeToString(w.prefixHash.Sum(nil))
	return *w.result, nil
}

// inspectVolume handles the segment + hot-journal layout of a stopped volume.
func inspectVolume(ctx context.Context, dir, id string, receipt func(model.Receipt) error) (Inspection, error) {
	walker := newWalker(id, receipt)
	hotPath := filepath.Join(dir, id+suffix)
	// The seed lives in the hot journal; read it before replaying segments so
	// segment-level seed and inventory digest checks have the inventory to use.
	seed, seedLine, err := readHotSeed(hotPath, id)
	if err != nil {
		return Inspection{}, err
	}
	walker.state.seed = *seed
	walker.prefixHash.Write(seedLine)
	walker.result.Bytes += int64(len(seedLine))

	segmentPaths, err := listSegmentPaths(dir, id)
	if err != nil {
		return Inspection{}, err
	}
	for index, path := range segmentPaths {
		if err := ctx.Err(); err != nil {
			return Inspection{}, err
		}
		info, err := os.Stat(path)
		if err != nil {
			return Inspection{}, err
		}
		walker.result.SealedBytes += info.Size()
		if err := inspectSegment(ctx, path, id, index+1, walker); err != nil {
			return Inspection{}, err
		}
	}
	file, err := os.Open(hotPath)
	if err != nil {
		return Inspection{}, err
	}
	defer file.Close()
	reader := frames(file)
	// Skip the seed frame already consumed above.
	if _, err := reader.next(); err != nil {
		return Inspection{}, walker.fail(0, err)
	}
	for {
		if err := ctx.Err(); err != nil {
			return Inspection{}, err
		}
		offset := reader.offset
		line, err := reader.next()
		if errors.Is(err, io.EOF) {
			if walker.state.seed.DeviceID == "" {
				return Inspection{}, &InspectionError{Device: id, Offset: offset, Cause: errors.New("missing complete seed record")}
			}
			return walker.finish(int64(len(line)))
		}
		if err != nil {
			return Inspection{}, walker.fail(offset, err)
		}
		if err := walker.consumeFrame(line, true); err != nil {
			return Inspection{}, walker.fail(offset, err)
		}
	}
}

func readHotSeed(path, id string) (*model.Seed, []byte, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	defer file.Close()
	line, err := frames(file).next()
	if err != nil {
		if errors.Is(err, io.EOF) {
			return nil, nil, &InspectionError{Device: id, Cause: errors.New("missing complete seed record")}
		}
		return nil, nil, err
	}
	seed, err := decodeSeed(line[:len(line)-1], id)
	if err != nil {
		return nil, nil, &InspectionError{Device: id, Cause: err}
	}
	return seed, line, nil
}

func inspectSegment(ctx context.Context, path, id string, expected int, walker *journalWalker) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	reader := frames(file)
	first, err := reader.next()
	if err != nil {
		return walker.fail(0, fmt.Errorf("segment %d has no header: %w", expected, err))
	}
	header, err := decodeHeader(first[:len(first)-1])
	if err != nil {
		return walker.fail(0, fmt.Errorf("segment %d header: %w", expected, err))
	}
	state := walker.state
	if header.Device != id || header.Segment != expected || header.Through <= state.sealedThrough ||
		header.PreviousDigest != state.prefixDigest {
		return walker.fail(0, errors.New("segment header does not follow the journal chain"))
	}
	if state.seed.DeviceID != "" && header.SeedDigest != state.seedDigest() {
		return walker.fail(0, errors.New("segment seed digest mismatch"))
	}
	chain := sha256.New()
	if previous, decodeErr := hex.DecodeString(header.PreviousDigest); decodeErr == nil {
		chain.Write(previous)
	}
	var frameCount, frameBytes int64
	nextOrder := state.sealedThrough + 1
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		offset := reader.offset
		line, err := reader.next()
		if errors.Is(err, io.EOF) {
			if len(line) > 0 {
				return walker.fail(offset, errors.New("segment has an incomplete trailing frame"))
			}
			break
		}
		if err != nil {
			return walker.fail(offset, err)
		}
		chain.Write(line)
		walker.consumeSegmentFrame(line)
		frameCount++
		frameBytes += int64(len(line))
		order, kind, err := frameOrder(line)
		if err != nil {
			return walker.fail(offset, err)
		}
		if kind == frameCommand {
			if order != nextOrder {
				return walker.fail(offset, fmt.Errorf("segment %d breaks command order at %d", expected, order))
			}
			nextOrder++
		} else if order < state.sealedThrough+1 || order > header.Through {
			return walker.fail(offset, fmt.Errorf("segment %d carries an out-of-range replay at order %d", expected, order))
		}
		before := len(state.receipts)
		if err := state.decode(bytes.TrimSuffix(line, []byte{'\n'})); err != nil {
			return walker.fail(offset, err)
		}
		if len(state.receipts) > before && walker.receipt != nil {
			if err := walker.receipt(state.receipts[before]); err != nil {
				return err
			}
		}
	}
	if int64(len(state.receipts)) != header.Through || frameCount != header.Frames ||
		frameBytes != header.Bytes || hex.EncodeToString(chain.Sum(nil)) != header.PrefixDigest {
		return walker.fail(0, errors.New("segment content does not match its header"))
	}
	if state.seed.DeviceID != "" && header.InventoryDigest != state.inventoryDigest(header.Through) {
		return walker.fail(0, errors.New("segment inventory digest mismatch"))
	}
	walker.result.Bytes += frameBytes
	state.prefixDigest = header.PrefixDigest
	state.sealedThrough = header.Through
	state.nextSegment = header.Segment + 1
	state.segments = append(state.segments, path)
	return nil
}

type JournalExport struct {
	Type       string         `json:"type"`
	Receipt    *model.Receipt `json:"receipt,omitempty"`
	Inspection *Inspection    `json:"inspection,omitempty"`
}

func (o *Offline) Export(ctx context.Context, id string, from, through int64, out io.Writer) error {
	if from < 1 || through < from || through > model.MaxSequence {
		return model.Fail("invalid", "offline receipt window is invalid")
	}
	encoder := json.NewEncoder(out)
	result, err := o.Inspect(ctx, id, func(receipt model.Receipt) error {
		if receipt.Order < from || receipt.Order > through {
			return nil
		}
		return encoder.Encode(JournalExport{Type: "receipt", Receipt: &receipt})
	})
	if err != nil {
		return err
	}
	return encoder.Encode(JournalExport{Type: "inspection", Inspection: &result})
}
