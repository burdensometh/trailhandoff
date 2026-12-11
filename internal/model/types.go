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
	"strings"
	"time"
)

const (
	Legacy = "legacy"
	Modern = "modern"

	Queued        = "queued"
	RevokePending = "revoke_pending"
	Granted       = "granted"
	Applied       = "applied"
	Cancelled     = "cancelled"

	Cleanup = "cleanup"
	Cancel  = "cancel"

	MaxPage     = 200
	MaxSequence = 1<<53 - 1
	MaxSamples  = 4096
	MaxMoves    = 32
	MaxReason   = 256

	// Authority roles describe the relationship a presented issuer has to
	// the dispatch namespace resolved for a request.
	AuthorityActive      = "active"      // current holder of a group's dispatch authority
	AuthoritySuperseded  = "superseded"  // former seat of a group, fenced from new work
	AuthorityIndependent = "independent" // no group handover: the issuer is its own channel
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

type Selector struct {
	Class   string `json:"class"`
	Through int64  `json:"through"`
}

func (s Selector) Validate() error {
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
	Group    string   `json:"group,omitempty"`
	GroupID  string   `json:"group_id,omitempty"`
	Selector Selector `json:"selector"`
}

func (s Submit) Validate() error {
	for _, item := range []struct{ value, field string }{
		{s.DeviceID, "device"}, {s.Issuer, "issuer"}, {s.Key, "request key"},
	} {
		if err := Name(item.value, item.field); err != nil {
			return err
		}
	}
	if s.Group != "" {
		if err := Name(s.Group, "group id"); err != nil {
			return err
		}
	}
	if s.GroupID != "" {
		if err := Name(s.GroupID, "group id"); err != nil {
			return err
		}
	}
	if s.Group != "" && s.GroupID != "" && s.Group != s.GroupID {
		return Fail("invalid", "group and group_id must name the same dispatch group")
	}
	return s.Selector.Validate()
}

// RequestGroup returns the explicitly named dispatch group, if any.
func (s Submit) RequestGroup() string {
	if s.Group != "" {
		return s.Group
	}
	return s.GroupID
}

func (s Submit) Fingerprint() string {
	data, _ := json.Marshal(s)
	return Digest(data)
}

// RequestFingerprint identifies the cleanup request independently of which
// duty seat presents it. A group handover changes the issuer identity but
// not the logical request, so retries across a handover must compare equal
// canonical fingerprints while a changed device or selector still conflicts.
func (s Submit) RequestFingerprint() string {
	canonical := struct {
		DeviceID string   `json:"device"`
		Key      string   `json:"key"`
		Selector Selector `json:"selector"`
	}{s.DeviceID, s.Key, s.Selector}
	data, _ := json.Marshal(canonical)
	return Digest(data)
}

type Submission struct {
	Command        Command `json:"command"`
	Replayed       bool    `json:"replayed"`
	Group          string  `json:"group,omitempty"`
	Authority      string  `json:"authority,omitempty"`
	ResolvedIssuer string  `json:"resolved_issuer,omitempty"`
}

type Command struct {
	ID        string        `json:"id"`
	DeviceID  string        `json:"device"`
	LaneID    string        `json:"lane"`
	Issuer    string        `json:"issuer"`
	GroupID   string        `json:"group,omitempty"`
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
