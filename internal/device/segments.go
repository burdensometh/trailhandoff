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
	"strconv"
	"strings"

	"trailhandoff/internal/model"
)

const (
	segPrefix   = ".seg-"
	segWidth    = 19
	segTempPref = ".seg-temp-"
	hotTempPref = ".hot-temp-"
	sealTries   = 8
)

// tempPattern scopes crash-leftover temp files to one device so a seal on one
// device never removes another device's in-flight temp file.
func deviceTempPattern(id, prefix string) string {
	return prefix + id + "-"
}

// SealReport describes one completed prefix handoff into a sealed segment.
type SealReport struct {
	Device        string `json:"device"`
	Segment       int    `json:"segment"`
	SealedThrough int64  `json:"sealed_through"`
	Head          int64  `json:"head"`
	SegmentFile   string `json:"segment_file"`
	Frames        int64  `json:"frames"`
	SealedBytes   int64  `json:"sealed_bytes"`
	HotBytes      int64  `json:"hot_bytes"`
	PrefixDigest  string `json:"prefix_digest"`
}

func segmentName(id string, number int) string {
	return id + suffix + segPrefix + fmt.Sprintf("%0*d", segWidth, number)
}

func parseSegment(name, id string) (int, bool) {
	lead := id + suffix + segPrefix
	if !strings.HasPrefix(name, lead) {
		return 0, false
	}
	number, err := strconv.Atoi(strings.TrimPrefix(name, lead))
	if err != nil || number < 1 {
		return 0, false
	}
	return number, true
}

// listSegmentPaths returns the sealed segment files for a device in segment
// order. Temporary files left by an interrupted seal are ignored.
func listSegmentPaths(dir, id string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	byNumber := map[int]string{}
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, ".") || name == id+suffix {
			continue
		}
		number, ok := parseSegment(name, id)
		if !ok {
			return nil, fmt.Errorf("unexpected file %q in journal directory", name)
		}
		if !entry.Type().IsRegular() {
			return nil, fmt.Errorf("sealed segment %q is not a regular file", name)
		}
		if byNumber[number] != "" {
			return nil, fmt.Errorf("duplicate sealed segment number %d", number)
		}
		byNumber[number] = filepath.Join(dir, name)
	}
	numbers := make([]int, 0, len(byNumber))
	for number := range byNumber {
		numbers = append(numbers, number)
	}
	sort.Ints(numbers)
	paths := make([]string, 0, len(numbers))
	for index, number := range numbers {
		if number != index+1 {
			return nil, fmt.Errorf("sealed segments are not contiguous: missing segment %d", index+1)
		}
		paths = append(paths, byNumber[number])
	}
	return paths, nil
}

func (j *journal) loadSegments() error {
	dir := filepath.Dir(j.path)
	paths, err := listSegmentPaths(dir, j.id)
	if err != nil {
		return err
	}
	for index, path := range paths {
		if err := j.replaySegment(path, index+1); err != nil {
			return err
		}
	}
	return nil
}

// replaySegment validates one sealed segment and folds its frames into the
// journal state. Segments must be replayed in order starting at segment one.
func (j *journal) replaySegment(path string, expected int) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	reader := frames(file)
	first, err := reader.next()
	if err != nil {
		return fmt.Errorf("sealed segment %d has no header: %w", expected, err)
	}
	header, err := decodeHeader(first[:len(first)-1])
	if err != nil {
		return fmt.Errorf("sealed segment %d header: %w", expected, err)
	}
	if header.Device != j.id || header.Segment != expected ||
		header.Through <= j.sealedThrough || header.PreviousDigest != j.prefixDigest {
		return errors.New("sealed segment header does not follow the journal chain")
	}
	if j.seed.DeviceID != "" && header.SeedDigest != j.seedDigest() {
		return errors.New("sealed segment seed digest mismatch")
	}
	chain := sha256.New()
	if previous, err := hex.DecodeString(header.PreviousDigest); err == nil {
		chain.Write(previous)
	}
	var (
		frameCount int64
		frameBytes int64
		nextOrder  = j.sealedThrough + 1
	)
	for {
		line, err := reader.next()
		if errors.Is(err, io.EOF) {
			if len(line) > 0 {
				return fmt.Errorf("sealed segment %d has an incomplete trailing frame", expected)
			}
			break
		}
		if err != nil {
			return fmt.Errorf("sealed segment %d: %w", expected, err)
		}
		chain.Write(line)
		frameCount++
		frameBytes += int64(len(line))
		order, kind, err := frameOrder(line)
		if err != nil {
			return fmt.Errorf("sealed segment %d: %w", expected, err)
		}
		if kind == frameCommand {
			if order != nextOrder {
				return fmt.Errorf("sealed segment %d breaks command order at %d", expected, order)
			}
			nextOrder++
		} else if order < j.sealedThrough+1 || order > header.Through {
			return fmt.Errorf("sealed segment %d carries an out-of-range replay at order %d", expected, order)
		}
		if err := j.decode(line[:len(line)-1]); err != nil {
			return fmt.Errorf("sealed segment %d: %w", expected, err)
		}
	}
	if int64(len(j.receipts)) != header.Through || frameCount != header.Frames ||
		frameBytes != header.Bytes || hex.EncodeToString(chain.Sum(nil)) != header.PrefixDigest {
		return errors.New("sealed segment content does not match its header")
	}
	if j.seed.DeviceID != "" && header.InventoryDigest != j.inventoryDigest(header.Through) {
		return errors.New("sealed segment inventory digest mismatch")
	}
	j.prefixDigest = header.PrefixDigest
	j.sealedThrough = header.Through
	j.nextSegment = header.Segment + 1
	j.segments = append(j.segments, path)
	return nil
}

func decodeHeader(line []byte) (*segmentHeader, error) {
	digest, body, found := bytes.Cut(line, []byte{' '})
	if !found || string(digest) != model.Digest(body) {
		return nil, errors.New("segment header checksum mismatch")
	}
	var e entry
	if err := json.Unmarshal(body, &e); err != nil {
		return nil, err
	}
	if e.Version != 1 || e.Archive == nil || e.Seed != nil || e.Grant != nil ||
		e.Receipt != nil || e.Replay != nil || e.Seal != nil {
		return nil, errors.New("bad archive header frame")
	}
	h := e.Archive
	if h.Device == "" || h.Segment < 1 || h.Through < 1 || h.Frames < 1 || h.Bytes < 1 ||
		h.PrefixDigest == "" || h.SeedDigest == "" || h.InventoryDigest == "" {
		return nil, errors.New("incomplete archive header")
	}
	return h, nil
}

const (
	frameCommand = "command"
	frameReplay  = "replay"
)

// frameOrder inspects a raw frame and returns the command order it belongs to.
// The line may carry its trailing newline; the checksum covers the body only.
func frameOrder(line []byte) (int64, string, error) {
	line = bytes.TrimSuffix(line, []byte{'\n'})
	digest, body, found := bytes.Cut(line, []byte{' '})
	if !found || string(digest) != model.Digest(body) {
		return 0, "", errors.New("journal frame checksum mismatch")
	}
	var e entry
	if err := json.Unmarshal(body, &e); err != nil {
		return 0, "", err
	}
	if e.Grant != nil {
		return e.Grant.Order, frameCommand, nil
	}
	if e.Replay != nil {
		return e.Replay.Order, frameReplay, nil
	}
	return 0, "", errors.New("sealed frame is neither a command frame nor a replay frame")
}

func (j *journal) seedDigest() string {
	body, _ := json.Marshal(j.seed)
	return model.Digest(body)
}

// inventoryDigest reproduces the retained-inventory digest at a confirmed head.
func (j *journal) inventoryDigest(through int64) string {
	inventory := make([]model.Sample, 0, len(j.seed.Samples))
	for _, sample := range j.seed.Samples {
		if removed := j.removedAt[sample.ID]; removed == 0 || removed > through {
			inventory = append(inventory, sample)
		}
	}
	body, _ := json.Marshal(inventory)
	return model.Digest(body)
}

// chainedDigest extends the running prefix digest with raw frame lines.
func chainedDigest(previous string, lines ...[]byte) (string, error) {
	chain := sha256.New()
	if previous != "" {
		raw, err := hex.DecodeString(previous)
		if err != nil {
			return "", errors.New("corrupt prefix digest chain")
		}
		chain.Write(raw)
	}
	for _, line := range lines {
		chain.Write(line)
	}
	return hex.EncodeToString(chain.Sum(nil)), nil
}

type prefixSnapshot struct {
	through     int64
	splitAt     int64
	lines       [][]byte
	frameCount  int64
	frameBytes  int64
	digest      string
	segment     int
	fromThrough int64
}

// snapshotPrefix reads the hot journal frames belonging to orders up to
// through. The hot journal is append-only, so the returned split offset stays
// valid while later frames are appended outside the cell lock.
//
// Replay frames can arrive late (a duplicate grant may be re-sent long after
// later commands committed), so the whole hot journal is scanned: the prefix
// is only sealable when no frame with order <= through appears after a frame
// belonging to a later order. Otherwise the late replay would be stranded in
// the hot tail behind the seal marker.
func (j *journal) snapshotPrefix(through int64) (*prefixSnapshot, error) {
	file, err := os.Open(j.path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	reader := frames(file)
	seedLine, err := reader.next()
	if err != nil {
		return nil, err
	}
	if _, err := decodeSeed(seedLine[:len(seedLine)-1], j.id); err != nil {
		return nil, err
	}
	headerBytes := int64(len(seedLine))
	if j.sealedThrough > 0 {
		markerLine, err := reader.next()
		if err != nil {
			return nil, err
		}
		if _, err := decodeMarker(markerLine[:len(markerLine)-1], j.id); err != nil {
			return nil, err
		}
		headerBytes += int64(len(markerLine))
	}
	snap := &prefixSnapshot{
		through: through, segment: j.nextSegment, fromThrough: j.sealedThrough,
	}
	var (
		prefixBytes   int64
		sawLaterOrder bool
		firstOrder    int64
		coversThrough bool
	)
	for {
		line, err := reader.next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		order, kind, err := frameOrder(line)
		if err != nil {
			return nil, err
		}
		// A replay of an already-sealed command may legitimately land in the
		// hot tail long after sealing; it stays behind the new marker.
		if order <= j.sealedThrough {
			if kind != frameReplay {
				return nil, errors.New("hot journal contains a sealed command frame")
			}
			sawLaterOrder = true
			continue
		}
		if order <= through {
			if sawLaterOrder {
				return nil, model.Fail("conflict", "a late replay of the sealed prefix interleaves with later commands; retry once it settles")
			}
			copied := append([]byte(nil), line...)
			snap.lines = append(snap.lines, copied)
			snap.frameCount++
			prefixBytes += int64(len(line))
			if firstOrder == 0 {
				firstOrder = order
			}
			if kind == frameCommand && order == through {
				coversThrough = true
			}
			continue
		}
		sawLaterOrder = true
	}
	if len(snap.lines) == 0 {
		return nil, model.Fail("conflict", "no un-sealed confirmed frames reach that order")
	}
	if !coversThrough {
		return nil, model.Fail("invalid", "seal boundary must cover a confirmed command")
	}
	if firstOrder != j.sealedThrough+1 {
		return nil, errors.New("sealed prefix does not follow the existing segment chain")
	}
	digest, err := chainedDigest(j.prefixDigest, snap.lines...)
	if err != nil {
		return nil, err
	}
	snap.digest = digest
	snap.frameBytes = prefixBytes
	snap.splitAt = headerBytes + prefixBytes
	return snap, nil
}

func decodeSeed(line []byte, id string) (*model.Seed, error) {
	digest, body, found := bytes.Cut(line, []byte{' '})
	if !found || string(digest) != model.Digest(body) {
		return nil, errors.New("journal checksum mismatch")
	}
	var e entry
	if err := json.Unmarshal(body, &e); err != nil {
		return nil, err
	}
	if e.Version != 1 || e.Seed == nil || e.Grant != nil || e.Receipt != nil ||
		e.Replay != nil || e.Seal != nil || e.Archive != nil || e.Seed.DeviceID != id {
		return nil, errors.New("bad device seed frame")
	}
	if err := e.Seed.Validate(); err != nil {
		return nil, err
	}
	return e.Seed, nil
}

func decodeMarker(line []byte, id string) (*sealMarker, error) {
	digest, body, found := bytes.Cut(line, []byte{' '})
	if !found || string(digest) != model.Digest(body) {
		return nil, errors.New("journal checksum mismatch")
	}
	var e entry
	if err := json.Unmarshal(body, &e); err != nil {
		return nil, err
	}
	if e.Version != 1 || e.Seal == nil || e.Seed != nil || e.Grant != nil ||
		e.Receipt != nil || e.Replay != nil || e.Archive != nil {
		return nil, errors.New("bad seal marker frame")
	}
	return e.Seal, nil
}

// writeSegment materializes a sealed segment temp file with its header.
func (j *journal) writeSegment(dir string, snap *prefixSnapshot) (string, error) {
	header := segmentHeader{
		Device:          j.id,
		Segment:         snap.segment,
		Through:         snap.through,
		PreviousDigest:  j.prefixDigest,
		PrefixDigest:    snap.digest,
		SeedDigest:      j.seedDigest(),
		InventoryDigest: j.inventoryDigest(snap.through),
		Frames:          snap.frameCount,
		Bytes:           snap.frameBytes,
	}
	tmp, err := os.CreateTemp(dir, deviceTempPattern(j.id, segTempPref))
	if err != nil {
		return "", err
	}
	name := tmp.Name()
	abort := func(cause error) error {
		tmp.Close()
		os.Remove(name)
		return cause
	}
	headerLine, err := frame(entry{Version: 1, Archive: &header})
	if err != nil {
		return "", abort(err)
	}
	if _, err := tmp.Write(headerLine); err != nil {
		return "", abort(err)
	}
	for _, line := range snap.lines {
		if _, err := tmp.Write(line); err != nil {
			return "", abort(err)
		}
	}
	if err := tmp.Sync(); err != nil {
		return "", abort(err)
	}
	if err := tmp.Close(); err != nil {
		os.Remove(name)
		return "", err
	}
	return name, nil
}

// commitSeal publishes the segment and atomically rewrites the hot journal so
// it contains only the seed, the new seal marker and frames after the prefix.
func (j *journal) commitSeal(dir string, snap *prefixSnapshot, tempSegment string) (SealReport, error) {
	// Re-validate: another Seal call may have run between the two lock phases.
	if j.sealedThrough != snap.fromThrough || j.nextSegment != snap.segment {
		os.Remove(tempSegment)
		return SealReport{}, model.Fail("conflict", "seal boundary advanced concurrently; retry")
	}
	current, err := j.snapshotPrefix(snap.through)
	if err != nil {
		os.Remove(tempSegment)
		return SealReport{}, err
	}
	if current.splitAt != snap.splitAt || current.frameCount != snap.frameCount ||
		current.frameBytes != snap.frameBytes || current.digest != snap.digest {
		os.Remove(tempSegment)
		return SealReport{}, model.Fail("conflict", "sealed prefix changed while the segment was being written")
	}
	segmentPath := filepath.Join(dir, segmentName(j.id, snap.segment))
	if _, err := os.Stat(segmentPath); err == nil {
		os.Remove(tempSegment)
		return SealReport{}, fmt.Errorf("sealed segment %d already exists", snap.segment)
	}
	if err := os.Rename(tempSegment, segmentPath); err != nil {
		os.Remove(tempSegment)
		return SealReport{}, err
	}
	if err := syncDir(dir); err != nil {
		return SealReport{}, err
	}
	marker := sealMarker{
		Segment: snap.segment, Through: snap.through, PrefixDigest: snap.digest,
	}
	markerLine, err := frame(entry{Version: 1, Seal: &marker})
	if err != nil {
		return SealReport{}, err
	}
	hot, err := os.CreateTemp(dir, deviceTempPattern(j.id, hotTempPref))
	if err != nil {
		return SealReport{}, err
	}
	hotName := hot.Name()
	abort := func(cause error) (SealReport, error) {
		hot.Close()
		os.Remove(hotName)
		return SealReport{}, cause
	}
	old, err := os.Open(j.path)
	if err != nil {
		return abort(err)
	}
	seedLine, err := frames(old).next()
	if err != nil {
		old.Close()
		return abort(err)
	}
	if _, err := hot.Write(seedLine); err != nil {
		old.Close()
		return abort(err)
	}
	if _, err := hot.Write(markerLine); err != nil {
		old.Close()
		return abort(err)
	}
	if _, err := old.Seek(snap.splitAt, io.SeekStart); err != nil {
		old.Close()
		return abort(err)
	}
	tailBytes, err := io.Copy(hot, old)
	old.Close()
	if err != nil {
		return abort(err)
	}
	if err := hot.Sync(); err != nil {
		return abort(err)
	}
	if err := hot.Close(); err != nil {
		os.Remove(hotName)
		return SealReport{}, err
	}
	if err := j.file.Close(); err != nil {
		os.Remove(hotName)
		return SealReport{}, err
	}
	if err := os.Rename(hotName, j.path); err != nil {
		return SealReport{}, err
	}
	if err := syncDir(dir); err != nil {
		return SealReport{}, err
	}
	reopened, err := os.OpenFile(j.path, os.O_RDWR|os.O_APPEND, 0600)
	if err != nil {
		return SealReport{}, err
	}
	j.file = reopened
	j.sealedThrough = snap.through
	j.nextSegment = snap.segment + 1
	j.prefixDigest = snap.digest
	j.segments = append(j.segments, segmentPath)
	j.bytes = int64(len(seedLine)) + int64(len(markerLine)) + tailBytes
	digest, err := j.rebuildGlobalDigest()
	if err != nil {
		return SealReport{}, err
	}
	j.globalDigest = digest
	return SealReport{
		Device:        j.id,
		Segment:       snap.segment,
		SealedThrough: snap.through,
		Head:          int64(len(j.receipts)),
		SegmentFile:   filepath.Base(segmentPath),
		Frames:        snap.frameCount,
		SealedBytes:   snap.frameBytes,
		HotBytes:      j.bytes,
		PrefixDigest:  digest,
	}, nil
}

// rebuildGlobalDigest hashes the complete logical frame stream in the same
// order offline inspection reads it: the hot-journal seed frame, then each
// sealed segment's data frames (headers excluded), then the hot journal after
// its seed (marker and surviving tail).
func (j *journal) rebuildGlobalDigest() (string, error) {
	global := sha256.New()
	hot, err := os.ReadFile(j.path)
	if err != nil {
		return "", err
	}
	seedEnd := bytes.IndexByte(hot, '\n')
	if seedEnd < 0 {
		return "", errors.New("hot journal is missing its seed frame")
	}
	seedEnd++
	// Seed always leads the logical frame stream.
	global.Write(hot[:seedEnd])
	for _, segment := range j.segments {
		data, err := os.ReadFile(segment)
		if err != nil {
			return "", err
		}
		// The segment header is container metadata; only data frames belong to
		// the logical frame stream.
		if idx := bytes.IndexByte(data, '\n'); idx >= 0 {
			global.Write(data[idx+1:])
		}
	}
	// Hot marker and tail frames follow the sealed segments, seed excluded.
	global.Write(hot[seedEnd:])
	return hex.EncodeToString(global.Sum(nil)), nil
}

func syncDir(dir string) error {
	handle, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer handle.Close()
	return handle.Sync()
}

// completePendingSeal finishes a swap interrupted by a crash. The durable
// segment set has already been replayed into journal state. If the hot journal
// still starts with the seed followed by command frames (no seal marker), the
// rename of the rewritten hot file never happened, so the sealed prefix is
// physically duplicated there. Rebuild the hot file with a marker and only the
// frames after the sealed boundary.
func (j *journal) completePendingSeal() error {
	if j.sealedThrough == 0 {
		return nil
	}
	handle, err := os.Open(j.path)
	if err != nil {
		return err
	}
	reader := frames(handle)
	seedLine, err := reader.next()
	if err != nil {
		handle.Close()
		return err
	}
	second, err := reader.next()
	handle.Close()
	if err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	if err == nil {
		if _, markerErr := decodeMarker(second[:len(second)-1], j.id); markerErr == nil {
			return nil // hot journal already carries its marker; nothing pending
		}
	}
	// No valid marker: reconstruct the hot journal from segment metadata.
	lastSegment := len(j.segments)
	header, err := readSegmentHeader(j.segments[lastSegment-1])
	if err != nil {
		return err
	}
	if header.Through != j.sealedThrough || header.PrefixDigest != j.prefixDigest {
		return errors.New("pending seal does not match replayed segments")
	}
	dir := filepath.Dir(j.path)
	marker := sealMarker{
		Segment: header.Segment, Through: header.Through, PrefixDigest: header.PrefixDigest,
	}
	markerLine, err := frame(entry{Version: 1, Seal: &marker})
	if err != nil {
		return err
	}
	// Locate the byte offset where frames after the sealed prefix begin. Frames
	// at or before sealedThrough (plus their replays) are dropped; later frames
	// are copied verbatim.
	tail, partial, err := j.hotTailAfterSeal(seedLine, header)
	if err != nil {
		return err
	}
	if partial > 0 {
		j.tailRecovered = partial
	}
	tmp, err := os.CreateTemp(dir, deviceTempPattern(j.id, hotTempPref))
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	abort := func(cause error) error {
		tmp.Close()
		os.Remove(tmpName)
		return cause
	}
	if _, err := tmp.Write(seedLine); err != nil {
		return abort(err)
	}
	if _, err := tmp.Write(markerLine); err != nil {
		return abort(err)
	}
	if _, err := tmp.Write(tail); err != nil {
		return abort(err)
	}
	if err := tmp.Sync(); err != nil {
		return abort(err)
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpName)
		return err
	}
	if err := j.file.Close(); err != nil {
		os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, j.path); err != nil {
		return err
	}
	if err := syncDir(dir); err != nil {
		return err
	}
	reopened, err := os.OpenFile(j.path, os.O_RDWR|os.O_APPEND, 0600)
	if err != nil {
		return err
	}
	j.file = reopened
	return nil
}

// hotTailAfterSeal returns the raw hot-journal frames that belong strictly to
// commands after the segment's sealed through order. An incomplete trailing
// frame left by a crash is reported as a partial byte count and excluded.
func (j *journal) hotTailAfterSeal(seedLine []byte, header *segmentHeader) ([]byte, int64, error) {
	handle, err := os.Open(j.path)
	if err != nil {
		return nil, 0, err
	}
	defer handle.Close()
	reader := frames(handle)
	if _, err := reader.next(); err != nil { // seed
		return nil, 0, err
	}
	var tail bytes.Buffer
	for {
		line, err := reader.next()
		if errors.Is(err, io.EOF) {
			return tail.Bytes(), int64(len(line)), nil
		}
		if err != nil {
			return nil, 0, err
		}
		order, _, err := frameOrder(line)
		if err != nil {
			return nil, 0, err
		}
		// Only frames beyond the sealed boundary survive in the hot tail. Frames
		// at or below the boundary, including their replays, already live in the
		// segment, so keeping them would double-count them after recovery.
		if order > header.Through {
			tail.Write(line)
		}
	}
}

func readSegmentHeader(path string) (*segmentHeader, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	line, err := frames(file).next()
	if err != nil {
		return nil, err
	}
	return decodeHeader(line[:len(line)-1])
}

// removeStaleTemps cleans this device's crash-leftover temp files before
// starting a new seal. The device-scoped names leave other devices' in-flight
// temp files untouched.
func removeStaleTemps(dir, id string) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	segmentPattern := deviceTempPattern(id, segTempPref)
	hotPattern := deviceTempPattern(id, hotTempPref)
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, segmentPattern) || strings.HasPrefix(name, hotPattern) {
			_ = os.Remove(filepath.Join(dir, name))
		}
	}
}
