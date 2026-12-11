package model

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"time"
)

const (
	Legacy   = "legacy"
	Modern   = "modern"
	Portable = "portable"

	Queued        = "queued"
	RevokePending = "revoke_pending"
	Granted       = "granted"
	Applied       = "applied"
	Cancelled     = "cancelled"

	Cleanup = "cleanup"
	Cancel  = "cancel"

	MaxPage        = 200
	MaxSequence    = 1<<53 - 1
	MaxSamples     = 4096
	MaxMoves       = 32
	MaxClassLimits = MaxSamples
)

var namePattern = regexp.MustCompile("^[a-z0-9][a-z0-9._-]{0,63}$")
var hexPattern = regexp.MustCompile("^[0-9a-f]+$")

type Problem struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (p *Problem) Error() string { return p.Code + ": " + p.Message }

func Fail(code, message string) error {
	return &Problem{Code: code, Message: message}
}

func Code(err error) string {
	var p *Problem
	if errors.As(err, &p) {
		return p.Code
	}
	return "internal"
}

func Name(value, field string) error {
	if !namePattern.MatchString(value) {
		return Fail("invalid", fmt.Sprintf("%s must be a lowercase identifier of at most 64 characters", field))
	}
	return nil
}

func Hex(value string, width int, field string) error {
	if len(value) != width || !hexPattern.MatchString(value) {
		return Fail("invalid", fmt.Sprintf("%s must be %d lowercase hexadecimal characters", field, width))
	}
	return nil
}

func Token() (string, error) {
	var data [16]byte
	if _, err := rand.Read(data[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(data[:]), nil
}

func Digest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func ValidOwner(value string) bool {
	return value == Legacy || value == Modern
}

func Terminal(value string) bool {
	return value == Applied || value == Cancelled
}

func ValidStatus(value string) bool {
	switch value {
	case Queued, RevokePending, Granted, Applied, Cancelled:
		return true
	}
	return false
}

type Lane struct {
	ID        string    `json:"id"`
	Owner     string    `json:"owner"`
	Epoch     int64     `json:"epoch"`
	ChangedAt time.Time `json:"changed_at"`
}

type LaneInput struct {
	ID    string `json:"id"`
	Owner string `json:"owner"`
}

func (in LaneInput) Validate() error {
	if err := Name(in.ID, "lane id"); err != nil {
		return err
	}
	if !ValidOwner(in.Owner) {
		return Fail("invalid", "owner must be legacy or modern")
	}
	return nil
}

type Device struct {
	ID        string `json:"id"`
	LaneID    string `json:"lane"`
	Simulator string `json:"simulator"`
	Admitted  int64  `json:"admitted"`
	Completed int64  `json:"completed"`
}

type DeviceInput struct {
	ID        string `json:"id"`
	LaneID    string `json:"lane"`
	Simulator string `json:"simulator"`
}

func (in DeviceInput) Validate() error {
	for _, item := range []struct{ value, field string }{
		{in.ID, "device id"}, {in.LaneID, "lane id"}, {in.Simulator, "simulator"},
	} {
		if err := Name(item.value, item.field); err != nil {
			return err
		}
	}
	return nil
}

// ClassLimit is one sample class together with its inclusive sequence ceiling
// inside a combined cleanup selector.
type ClassLimit struct {
	Class   string `json:"class"`
	Through int64  `json:"through"`
}

// UnmarshalJSON accepts the canonical {"class","through"} element as well as
// the small set of equivalent spellings used by operator tooling.
func (l *ClassLimit) UnmarshalJSON(data []byte) error {
	if string(data) == "null" {
		return nil
	}
	var probe struct {
		Class          string `json:"class"`
		Name           string `json:"name"`
		ClassName      string `json:"className"`
		ClassNameSnake string `json:"class_name"`
		Through        int64  `json:"through"`
		Sequence       int64  `json:"sequence"`
		Seq            int64  `json:"seq"`
		Ceiling        int64  `json:"ceiling"`
		Max            int64  `json:"max"`
		Limit          int64  `json:"limit"`
	}
	if err := json.Unmarshal(data, &probe); err != nil {
		return err
	}
	l.Class = probe.Class
	if l.Class == "" {
		l.Class = probe.Name
	}
	if l.Class == "" {
		l.Class = probe.ClassName
	}
	if l.Class == "" {
		l.Class = probe.ClassNameSnake
	}
	values := []int64{probe.Through, probe.Sequence, probe.Seq, probe.Ceiling, probe.Max, probe.Limit}
	for _, value := range values {
		if value == 0 {
			continue
		}
		if l.Through != 0 && l.Through != value {
			return Fail("invalid", "class limit specifies conflicting sequence ceilings")
		}
		l.Through = value
	}
	return nil
}

// Selector selects retained samples for one cleanup command. The original
// contract is a single class with an inclusive sequence ceiling. A combined
// cleanup carries one ClassLimit per sample class in Classes; the device still
// records exactly one receipt covering the union of every class.
type Selector struct {
	Class   string       `json:"class,omitempty"`
	Through int64        `json:"through,omitempty"`
	Classes []ClassLimit `json:"classes,omitempty"`
}

// UnmarshalJSON decodes both selector forms. In addition to the canonical
// nested "classes" array it accepts the equivalent array spellings
// ("limits", "ceilings", "selectors", "rules", "items", "class_limits") and a
// class-to-ceiling object, so older or alternate issuers keep working.
func (s *Selector) UnmarshalJSON(data []byte) error {
	if string(data) == "null" {
		return nil
	}
	// Custom unmarshaling must fully replace the receiver so decoding into a
	// reused Selector cannot retain limits from a previous value.
	*s = Selector{}
	var probe struct {
		Class            string          `json:"class"`
		Through          int64           `json:"through"`
		Classes          json.RawMessage `json:"classes"`
		Limits           json.RawMessage `json:"limits"`
		Ceilings         json.RawMessage `json:"ceilings"`
		Selectors        json.RawMessage `json:"selectors"`
		Rules            json.RawMessage `json:"rules"`
		Items            json.RawMessage `json:"items"`
		ClassLimits      json.RawMessage `json:"class_limits"`
		ClassLimitsCamel json.RawMessage `json:"classLimits"`
	}
	if err := json.Unmarshal(data, &probe); err != nil {
		return err
	}
	s.Class = probe.Class
	s.Through = probe.Through
	aliases := []json.RawMessage{probe.Classes, probe.Limits, probe.Ceilings, probe.Selectors,
		probe.Rules, probe.Items, probe.ClassLimits, probe.ClassLimitsCamel}
	var combined []ClassLimit
	sawCombined := false
	for _, raw := range aliases {
		if len(raw) == 0 || string(raw) == "null" {
			continue
		}
		limits, err := decodeClassLimits(raw)
		if err != nil {
			return err
		}
		if !sawCombined {
			combined = limits
			sawCombined = true
			continue
		}
		if !equalClassLimits(combined, limits) {
			return Fail("invalid", "selector specifies conflicting combined class limits")
		}
	}
	if sawCombined {
		if len(combined) == 0 {
			return Fail("invalid", "combined selector must list at least one class limit")
		}
		if probe.Class != "" || probe.Through != 0 {
			return Fail("invalid", "selector must use either a single class/through pair or a classes list, not both")
		}
		s.Class = ""
		s.Through = 0
		s.Classes = combined
	}
	return nil
}

func decodeClassLimits(raw json.RawMessage) ([]ClassLimit, error) {
	var list []ClassLimit
	if err := json.Unmarshal(raw, &list); err == nil {
		return list, nil
	}
	var mapped map[string]int64
	if err := json.Unmarshal(raw, &mapped); err != nil {
		return nil, Fail("invalid", "selector class limits must be an array of {class, through} objects")
	}
	list = make([]ClassLimit, 0, len(mapped))
	for class, through := range mapped {
		list = append(list, ClassLimit{Class: class, Through: through})
	}
	sort.Slice(list, func(i, j int) bool { return list[i].Class < list[j].Class })
	return list, nil
}

func equalClassLimits(a, b []ClassLimit) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// Combined reports whether the selector carries several per-class ceilings.
func (s Selector) Combined() bool { return len(s.Classes) > 0 }

// Limits returns the per-class ceilings used by the physical evaluation, in
// selector order for combined selectors and as a single entry otherwise.
func (s Selector) Limits() []ClassLimit {
	if len(s.Classes) > 0 {
		return s.Classes
	}
	if s.Class != "" {
		return []ClassLimit{{Class: s.Class, Through: s.Through}}
	}
	return nil
}

// Primary returns the ceiling mirrored into the original class/through
// columns of the ledger and into legacy-shaped consumers.
func (s Selector) Primary() ClassLimit {
	if len(s.Classes) > 0 {
		return s.Classes[0]
	}
	return ClassLimit{Class: s.Class, Through: s.Through}
}

func (s Selector) Validate() error {
	if len(s.Classes) > 0 {
		if len(s.Classes) < 2 {
			return Fail("invalid", "a combined selector must list at least two class limits; use the single class/through form for one class")
		}
		if len(s.Classes) > MaxClassLimits {
			return Fail("invalid", fmt.Sprintf("a combined selector supports at most %d class limits", MaxClassLimits))
		}
		seen := make(map[string]struct{}, len(s.Classes))
		for _, limit := range s.Classes {
			if err := Name(limit.Class, "sample class"); err != nil {
				return err
			}
			if limit.Through < 1 || limit.Through > MaxSequence {
				return Fail("invalid", "each class ceiling must be a positive supported sample sequence")
			}
			if _, duplicate := seen[limit.Class]; duplicate {
				return Fail("invalid", "combined selector lists the same sample class more than once")
			}
			seen[limit.Class] = struct{}{}
		}
		return nil
	}
	if err := Name(s.Class, "sample class"); err != nil {
		return err
	}
	if s.Through < 1 || s.Through > MaxSequence {
		return Fail("invalid", "through must be a positive supported sample sequence")
	}
	return nil
}

type Submit struct {
	DeviceID string   `json:"device"`
	Issuer   string   `json:"issuer"`
	Key      string   `json:"key"`
	Selector Selector `json:"selector"`
	// Alternate top-level spellings of a combined request. Resolved into
	// Selector.Classes by Resolve before admission.
	Classes   []ClassLimit `json:"classes,omitempty"`
	Selectors []ClassLimit `json:"selectors,omitempty"`
	Limits    []ClassLimit `json:"limits,omitempty"`
}

// Resolve canonicalizes any accepted combined-request spelling into
// Selector.Classes and clears the alternate top-level fields.
func (s Submit) Resolve() (Submit, error) {
	out := s
	aliasSources := 0
	var alias []ClassLimit
	if len(s.Classes) > 0 {
		aliasSources++
		alias = s.Classes
	}
	if len(s.Selectors) > 0 {
		aliasSources++
		alias = s.Selectors
	}
	if len(s.Limits) > 0 {
		aliasSources++
		alias = s.Limits
	}
	hasSelectorForm := len(s.Selector.Classes) > 0 || s.Selector.Class != ""
	if aliasSources > 1 || (aliasSources > 0 && hasSelectorForm) {
		return out, Fail("invalid", "specify the cleanup selector in exactly one form")
	}
	if aliasSources == 1 {
		out.Selector = Selector{Classes: append([]ClassLimit(nil), alias...)}
	}
	out.Classes, out.Selectors, out.Limits = nil, nil, nil
	return out, nil
}

func (s Submit) Validate() error {
	for _, item := range []struct{ value, field string }{
		{s.DeviceID, "device"}, {s.Issuer, "issuer"}, {s.Key, "request key"},
	} {
		if err := Name(item.value, item.field); err != nil {
			return err
		}
	}
	return s.Selector.Validate()
}

func (s Submit) Fingerprint() string {
	data, _ := json.Marshal(s)
	return Digest(data)
}

type Submission struct {
	Command  Command `json:"command"`
	Replayed bool    `json:"replayed"`
}

type Command struct {
	ID        string        `json:"id"`
	DeviceID  string        `json:"device"`
	LaneID    string        `json:"lane"`
	Issuer    string        `json:"issuer"`
	Key       string        `json:"key"`
	Selector  Selector      `json:"selector"`
	Order     int64         `json:"order"`
	Status    string        `json:"status"`
	Grant     *GrantSummary `json:"grant,omitempty"`
	Receipt   *Receipt      `json:"receipt,omitempty"`
	CreatedAt time.Time     `json:"created_at"`
	UpdatedAt time.Time     `json:"updated_at"`
}

type GrantSummary struct {
	Owner       string    `json:"owner"`
	Epoch       int64     `json:"epoch"`
	Disposition string    `json:"disposition"`
	IssuedAt    time.Time `json:"issued_at"`
}

type Grant struct {
	CommandID string   `json:"command_id"`
	Token     string   `json:"token"`
	DeviceID  string   `json:"device"`
	Simulator string   `json:"simulator"`
	Order     int64    `json:"order"`
	Selector  Selector `json:"selector"`
	GrantSummary
}

func (g Grant) Validate() error {
	for _, pair := range []struct{ value, field string }{
		{g.CommandID, "command id"}, {g.Token, "grant token"},
	} {
		if err := Hex(pair.value, 32, pair.field); err != nil {
			return err
		}
	}
	if err := Name(g.DeviceID, "device"); err != nil {
		return err
	}
	if err := Name(g.Simulator, "simulator"); err != nil {
		return err
	}
	if g.Order < 1 || g.Order > MaxSequence || g.Epoch < 1 || g.IssuedAt.IsZero() ||
		!ValidOwner(g.Owner) || (g.Disposition != Cleanup && g.Disposition != Cancel) {
		return Fail("invalid", "grant has an invalid order, epoch, disposition, timestamp or owner")
	}
	return g.Selector.Validate()
}

func (g Grant) Fingerprint() string {
	g.IssuedAt = g.IssuedAt.UTC()
	body, _ := json.Marshal(g)
	return Digest(body)
}

type Revoke struct {
	Issuer string `json:"issuer"`
}

type Claim struct {
	Worker     string `json:"worker"`
	Owner      string `json:"owner"`
	RouteEpoch int64  `json:"route_epoch"`
}

func (c Claim) Validate() error {
	if err := Name(c.Worker, "worker"); err != nil {
		return err
	}
	if !ValidOwner(c.Owner) || c.RouteEpoch < 1 {
		return Fail("invalid", "invalid route owner or epoch")
	}
	return nil
}

type ClaimResult struct {
	Outcome string `json:"outcome"`
	Grant   *Grant `json:"grant,omitempty"`
}

const (
	ClaimReady    = "ready"
	ClaimStale    = "stale"
	ClaimFinished = "finished"
	ClaimWaiting  = "waiting"
)

type Hint struct {
	Version   int    `json:"v"`
	CommandID string `json:"command"`
	DeviceID  string `json:"device"`
	Owner     string `json:"owner"`
	Epoch     int64  `json:"epoch"`
	Order     int64  `json:"order"`
}

func (h Hint) Validate() error {
	if h.Version != 1 || !ValidOwner(h.Owner) || h.Epoch < 1 || h.Order < 1 || h.Order > MaxSequence {
		return Fail("invalid", "invalid routing hint")
	}
	if err := Hex(h.CommandID, 32, "command id"); err != nil {
		return err
	}
	return Name(h.DeviceID, "device")
}

type Authorize struct {
	CommandID string `json:"command_id"`
	Token     string `json:"token"`
	Simulator string `json:"simulator"`
}

type Report struct {
	Worker  string  `json:"worker"`
	Token   string  `json:"token"`
	Receipt Receipt `json:"receipt"`
}

type History struct {
	Index int64     `json:"index"`
	Kind  string    `json:"kind"`
	Actor string    `json:"actor"`
	Owner string    `json:"owner,omitempty"`
	Epoch int64     `json:"epoch,omitempty"`
	At    time.Time `json:"at"`
}

type Move struct {
	LaneID    string `json:"lane"`
	FromEpoch int64  `json:"from_epoch"`
	To        string `json:"to"`
}

type Cutover struct {
	Operator string `json:"operator"`
	Moves    []Move `json:"moves"`
}

func (c Cutover) Validate() error {
	if err := Name(c.Operator, "operator"); err != nil {
		return err
	}
	if len(c.Moves) == 0 || len(c.Moves) > MaxMoves {
		return Fail("invalid", "cutover must specify between 1 and 32 lanes")
	}
	seen := map[string]bool{}
	for _, move := range c.Moves {
		if err := Name(move.LaneID, "lane id"); err != nil {
			return err
		}
		if seen[move.LaneID] || move.FromEpoch < 1 || !ValidOwner(move.To) {
			return Fail("invalid", "invalid or repeated lane movement")
		}
		seen[move.LaneID] = true
	}
	return nil
}

type Movement struct {
	LaneID   string    `json:"lane"`
	From     string    `json:"from"`
	To       string    `json:"to"`
	Epoch    int64     `json:"epoch"`
	Operator string    `json:"operator"`
	At       time.Time `json:"at"`
}

type LaneSummary struct {
	Lane      Lane  `json:"lane"`
	Devices   int64 `json:"devices"`
	Queued    int64 `json:"queued"`
	Revoking  int64 `json:"revoking"`
	Granted   int64 `json:"granted"`
	OldGrants int64 `json:"old_grants"`
	Terminal  int64 `json:"terminal"`
}

type Sample struct {
	ID       string `json:"id"`
	Class    string `json:"class"`
	Sequence int64  `json:"sequence"`
	Label    string `json:"label,omitempty"`
}

func (s Sample) Validate() error {
	if err := Name(s.ID, "sample id"); err != nil {
		return err
	}
	if err := Name(s.Class, "sample class"); err != nil {
		return err
	}
	if s.Sequence < 1 || s.Sequence > MaxSequence || len(s.Label) > 128 {
		return Fail("invalid", "invalid sample sequence or label length")
	}
	return nil
}

type Seed struct {
	DeviceID string   `json:"device"`
	Samples  []Sample `json:"samples"`
}

func (s Seed) Validate() error {
	if err := Name(s.DeviceID, "device"); err != nil {
		return err
	}
	if len(s.Samples) > MaxSamples {
		return Fail("invalid", "too many samples")
	}
	seen := make(map[string]struct{}, len(s.Samples))
	for _, sample := range s.Samples {
		if err := sample.Validate(); err != nil {
			return err
		}
		if _, ok := seen[sample.ID]; ok {
			return Fail("invalid", "duplicate sample id")
		}
		seen[sample.ID] = struct{}{}
	}
	return nil
}

type Receipt struct {
	DeviceID     string    `json:"device"`
	CommandID    string    `json:"command"`
	Order        int64     `json:"order"`
	Outcome      string    `json:"outcome"`
	Removed      []string  `json:"removed"`
	GrantDigest  string    `json:"grant_digest"`
	EffectDigest string    `json:"effect_digest"`
	RecordedAt   time.Time `json:"recorded_at"`
}

func (r Receipt) Seal() Receipt {
	r.EffectDigest = ""
	r.RecordedAt = r.RecordedAt.UTC()
	body, _ := json.Marshal(r)
	r.EffectDigest = Digest(body)
	return r
}

func (r Receipt) Verify(g Grant) error {
	if r.DeviceID != g.DeviceID || r.Order != g.Order || r.CommandID != g.CommandID ||
		r.GrantDigest != g.Fingerprint() || r.RecordedAt.IsZero() {
		return Fail("proof_mismatch", "receipt does not identify the granted command")
	}
	switch g.Disposition {
	case Cleanup:
		if r.Outcome != Applied {
			return Fail("proof_mismatch", "cleanup grant did not produce an applied receipt")
		}
	case Cancel:
		if r.Outcome != Cancelled || len(r.Removed) != 0 {
			return Fail("proof_mismatch", "cancellation grant must record no removals")
		}
	default:
		return Fail("proof_mismatch", "unknown grant disposition")
	}
	if len(r.Removed) > MaxSamples || r.Removed == nil {
		return Fail("proof_mismatch", "invalid list of removed samples")
	}
	for i, id := range r.Removed {
		if Name(id, "removed sample") != nil || (i > 0 && id <= r.Removed[i-1]) {
			return Fail("proof_mismatch", "removed sample IDs must be unique and sorted")
		}
	}
	if r.Seal().EffectDigest != r.EffectDigest {
		return Fail("proof_mismatch", "receipt digest mismatch")
	}
	return nil
}

func Endpoint(value string) (*url.URL, error) {
	u, err := url.Parse(strings.TrimRight(value, "/"))
	if err != nil || u == nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") ||
		u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return nil, Fail("invalid", "endpoint must be an HTTP origin")
	}
	return u, nil
}
