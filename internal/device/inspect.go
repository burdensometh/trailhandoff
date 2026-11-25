package device

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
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
	var result Inspection
	if err := model.Name(id, "device"); err != nil {
		return result, err
	}
	path := filepath.Join(o.root.Name(), id+suffix)
	metadata, err := os.Lstat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return result, model.Fail("not_found", "offline journal is absent")
	}
	if err != nil {
		return result, err
	}
	if !metadata.Mode().IsRegular() {
		return result, fmt.Errorf("journal file is not a regular file")
	}
	file, err := os.Open(path)
	if err != nil {
		return result, err
	}
	defer file.Close()
	return inspect(ctx, file, id, receipt)
}

func inspect(ctx context.Context, file io.Reader, id string, receipt func(model.Receipt) error) (Inspection, error) {
	result := Inspection{Device: id}
	state := newJournal(nil, id)
	reader := frames(file)
	prefixHash := sha256.New()
	for {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		offset := reader.offset
		line, err := reader.next()
		if errors.Is(err, io.EOF) {
			if state.seed.DeviceID == "" {
				return result, &InspectionError{Device: id, Offset: offset, Cause: errors.New("missing complete seed record")}
			}
			result.Tail = int64(len(line))
			break
		}
		if err != nil {
			return result, &InspectionError{Device: id, Offset: offset, Cause: err}
		}
		n := len(state.receipts)
		if err := state.decode(bytes.TrimSuffix(line, []byte{'\n'})); err != nil {
			return result, &InspectionError{Device: id, Offset: offset, Cause: err}
		}
		if len(state.receipts) > n && receipt != nil {
			if err := receipt(state.receipts[n]); err != nil {
				return result, err
			}
		}
		_, _ = prefixHash.Write(line)
		result.Bytes += int64(len(line))
	}
	result.Head = int64(len(state.receipts))
	result.Applied = state.applied
	result.Cancelled = state.cancelled
	result.Replays = state.replays
	result.Effects = len(state.removedAt)
	result.Retained = len(state.seed.Samples) - result.Effects
	inventory := make([]model.Sample, 0, result.Retained)
	for _, sample := range state.seed.Samples {
		if state.removedAt[sample.ID] == 0 {
			inventory = append(inventory, sample)
		}
	}
	body, _ := json.Marshal(state.seed)
	result.SeedDigest = model.Digest(body)
	body, _ = json.Marshal(inventory)
	result.InventoryDigest = model.Digest(body)
	result.PrefixDigest = hex.EncodeToString(prefixHash.Sum(nil))
	return result, nil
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
