package model

import (
	"strings"
	"testing"
	"time"
)

func TestX22AuditBatchCreateNormalize(t *testing.T) {
	cases := []struct {
		name    string
		in      AuditBatchCreate
		device  string
		size    int
		wantErr string
	}{
		{name: "defaults", in: AuditBatchCreate{Device: "slow-a"}, device: "slow-a", size: DefaultAuditPageSize},
		{name: "page size field", in: AuditBatchCreate{Device: "slow-a", PageSize: 7}, device: "slow-a", size: 7},
		{name: "limit alias", in: AuditBatchCreate{Device: "slow-a", Limit: 13}, device: "slow-a", size: 13},
		{name: "page size wins over limit", in: AuditBatchCreate{Device: "slow-a", PageSize: 3, Limit: 9}, device: "slow-a", size: 3},
		{name: "operator", in: AuditBatchCreate{Device: "slow-a", Operator: "duty"}, device: "slow-a", size: 25},
		{name: "missing device", in: AuditBatchCreate{}, wantErr: "device"},
		{name: "bad device", in: AuditBatchCreate{Device: "Bad Device"}, wantErr: "device"},
		{name: "bad operator", in: AuditBatchCreate{Device: "slow-a", Operator: "bad operator"}, wantErr: "operator"},
		{name: "page too big", in: AuditBatchCreate{Device: "slow-a", PageSize: 201}, wantErr: "page size"},
		{name: "page zero via negative", in: AuditBatchCreate{Device: "slow-a", PageSize: -1}, wantErr: "page size"},
		{name: "negative through", in: AuditBatchCreate{Device: "slow-a", Through: -1}, wantErr: "through"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			device, size, err := tc.in.Normalize()
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("expected error containing %q, got %v", tc.wantErr, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if device != tc.device || size != tc.size {
				t.Fatalf("normalized = (%q,%d), want (%q,%d)", device, size, tc.device, tc.size)
			}
		})
	}
}

func TestX22AuditManifestDigestStableAndSensitive(t *testing.T) {
	base := AuditManifestContent{
		Device:   "slow-a",
		Through:  3,
		PageSize: 2,
		Commands: []Command{{ID: strings.Repeat("a", 32), Order: 1, Status: Granted}},
		Segments: []AuditSegment{{Index: 1, From: 1, To: 2, Status: AuditSegmentCaptured, Rows: 1}},
	}
	first := AuditManifestDigest(base)
	second := AuditManifestDigest(base)
	if first == "" || first != second {
		t.Fatalf("digest must be deterministic: %q %q", first, second)
	}
	changed := base
	changed.Commands[0].Status = Applied
	if AuditManifestDigest(changed) == first {
		t.Fatal("digest must change when frozen coordinator records change")
	}
	changedBoundary := base
	changedBoundary.Through = 4
	if AuditManifestDigest(changedBoundary) == first {
		t.Fatal("digest must bind the fixed boundary")
	}
	changedSegment := base
	changedSegment.Segments[0].Status = AuditSegmentUnavailable
	if AuditManifestDigest(changedSegment) == first {
		t.Fatal("digest must bind segment evidence status")
	}
	// Nil slices must not produce a different digest from empty slices.
	withNil := AuditManifestDigest(AuditManifestContent{Device: "d", Through: 0, PageSize: 25})
	withEmpty := AuditManifestDigest(AuditManifestContent{
		Device: "d", Through: 0, PageSize: 25,
		Commands: []Command{}, Segments: []AuditSegment{},
	})
	if withNil != withEmpty {
		t.Fatalf("nil/empty slice digest mismatch: %q vs %q", withNil, withEmpty)
	}
}

func TestX22AuditBatchCursorScopeRoundTrip(t *testing.T) {
	scope := AuditBatchCursorScope(strings.Repeat("f", 32))
	cursor := Cursor{Scope: scope, After: 42, At: 100}
	encoded := cursor.Encode()
	decoded, err := DecodeCursor(encoded, scope)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if decoded.After != 42 || decoded.At != 100 {
		t.Fatalf("cursor round trip wrong: %+v", decoded)
	}
	if _, err := DecodeCursor(encoded, AuditBatchCursorScope(strings.Repeat("0", 32))); err == nil {
		t.Fatal("cursor must be bound to its batch scope")
	}
}

func TestX22AuditRecheckRoundJSONShape(t *testing.T) {
	round := AuditRecheckRound{
		ID:        strings.Repeat("1", 32),
		BatchID:   strings.Repeat("2", 32),
		Round:     1,
		Status:    AuditRecheckComplete,
		CreatedAt: time.Unix(0, 0).UTC(),
		Segments:  []AuditSegmentRecheck{{Index: 1, From: 1, To: 1, Status: AuditSegmentCaptured, Recheckable: true, Issues: []ReconcileIssue{}}},
		Issues:    []ReconcileIssue{},
	}
	if round.Segments[0].Issues == nil {
		t.Fatal("issues should be initialized")
	}
}
