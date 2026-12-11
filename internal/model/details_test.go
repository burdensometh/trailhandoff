package model

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
)

func bigReceipt(n int, idLen int) Receipt {
	ids := make([]string, n)
	for i := range ids {
		// Keep within the Name() alphabet and max 64 chars.
		ids[i] = fmt.Sprintf("s%0*d-%04d", max(0, idLen-6), idLen-6, i)
		if len(ids[i]) > 64 {
			ids[i] = ids[i][:64]
		}
	}
	r := Receipt{
		DeviceID: "big-device", CommandID: "00000000000000000000000000000001", Order: 1,
		Outcome: Applied, Removed: ids,
		GrantDigest: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		RecordedAt:  time.Now().UTC(),
	}
	return r.Seal()
}

func TestDetailDigestStableAndCanonical(t *testing.T) {
	ids := []string{"a-1", "b-2", "c-3"}
	d1 := DetailDigest(ids)
	d2 := DetailDigest(append([]string(nil), ids...))
	if d1 != d2 || len(d1) != 64 {
		t.Fatalf("digest not stable: %q %q", d1, d2)
	}
	// Python-compatible compact canonical JSON.
	body, _ := json.Marshal(ids)
	if DetailDigest(ids) != Digest(body) {
		t.Fatal("DetailDigest must be sha256 of compact JSON array")
	}
	// Order matters: the receipt guarantees sorted order.
	if DetailDigest([]string{"a-1", "c-3", "b-2"}) == d1 {
		t.Fatal("digest must commit to the ordered list")
	}
}

func TestDetailPagesReassembleCompleteList(t *testing.T) {
	r := bigReceipt(4096, 14)
	scope := CommandDetailScope(r.CommandID)
	cursor := ""
	var got []string
	pages := 0
	var last Detail
	for {
		page, err := DetailPage(r, scope, cursor, 100, ReportBudget)
		if err != nil {
			t.Fatalf("page %d: %v", pages, err)
		}
		pages++
		if page.Count != 4096 || page.Digest != DetailDigest(r.Removed) || page.ID != page.Digest {
			t.Fatalf("manifest header wrong: %+v", page)
		}
		if len(page.Rows) > 100 {
			t.Fatalf("page returned %d rows", len(page.Rows))
		}
		got = append(got, page.Rows...)
		last = page
		if page.Next == "" {
			break
		}
		if page.Next == cursor {
			t.Fatal("cursor did not advance")
		}
		cursor = page.Next
		if pages > 100 {
			t.Fatal("pagination did not terminate")
		}
	}
	if len(got) != len(r.Removed) {
		t.Fatalf("reassembled %d ids, want %d", len(got), len(r.Removed))
	}
	for i := range got {
		if got[i] != r.Removed[i] {
			t.Fatalf("page stream changed order at %d", i)
		}
	}
	if err := last.VerifyDetail(got, r.EffectDigest); err != nil {
		t.Fatalf("verify assembled detail: %v", err)
	}
}

func TestDetailPagesAlwaysUnderBudget(t *testing.T) {
	for _, n := range []int{1, 63, 64, 65, 200, 1000, 4096} {
		r := bigReceipt(n, 64)
		scope := JournalDetailScope("dev", r.CommandID)
		cursor := ""
		for pageNo := 0; ; pageNo++ {
			page, err := DetailPage(r, scope, cursor, MaxPage, ReportBudget)
			if err != nil {
				t.Fatalf("n=%d page=%d: %v", n, pageNo, err)
			}
			encoded := encodedDetailSize(page)
			if encoded > ReportBudget {
				t.Fatalf("n=%d page=%d encoded %d bytes exceeds %d budget", n, pageNo, encoded, ReportBudget)
			}
			// Also verify the actual HTTP envelope (encoder newline included).
			raw, _ := json.Marshal(page)
			if len(raw)+1 > ReportBudget {
				t.Fatalf("n=%d wire page %d over budget", n, len(raw)+1)
			}
			if page.Next == "" {
				break
			}
			cursor = page.Next
			if pageNo > 64 {
				t.Fatal("too many pages")
			}
		}
	}
}

func TestDetailCursorValidation(t *testing.T) {
	r := bigReceipt(10, 10)
	scope := CommandDetailScope(r.CommandID)
	// A cursor issued for another scope is rejected.
	other := Cursor{Scope: CommandDetailScope("00000000000000000000000000000002"), After: 0}.Encode()
	if _, err := DetailPage(r, scope, other, 3, ReportBudget); Code(err) != "invalid" {
		t.Fatalf("cross-scope cursor must be rejected, got %v", err)
	}
	// A cursor issued for this scope works.
	page, err := DetailPage(r, scope, "", 3, ReportBudget)
	if err != nil || len(page.Rows) != 3 || page.Next == "" {
		t.Fatalf("first page: %+v %v", page, err)
	}
	if _, err := DetailPage(r, scope, page.Next, 3, ReportBudget); err != nil {
		t.Fatalf("follow cursor: %v", err)
	}
	// Tampered offset beyond the list.
	bad := Cursor{Scope: scope, After: 999}.Encode()
	if _, err := DetailPage(r, scope, bad, 3, ReportBudget); Code(err) != "invalid" {
		t.Fatalf("expected invalid cursor, got %v", err)
	}
	// Garbage cursor.
	if _, err := DetailPage(r, scope, "not-base64!", 3, ReportBudget); Code(err) != "invalid" {
		t.Fatalf("expected invalid cursor, got %v", err)
	}
	if _, err := ParseDetailOffset("4097"); Code(err) != "invalid" {
		t.Fatal("offset above MaxSamples must be rejected")
	}
}

func TestDetailEmptyCancellationPage(t *testing.T) {
	r := Receipt{
		DeviceID: "dev", CommandID: "0000000000000000000000000000000a", Order: 1,
		Outcome: Cancelled, Removed: []string{},
		GrantDigest: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		RecordedAt:  time.Now().UTC(),
	}.Seal()
	page, err := DetailPage(r, CommandDetailScope(r.CommandID), "", DetailDefaultLimit, ReportBudget)
	if err != nil {
		t.Fatal(err)
	}
	if page.Count != 0 || page.Next != "" || page.Rows == nil || len(page.Rows) != 0 {
		t.Fatalf("empty cancellation page wrong: %+v", page)
	}
	raw, err := json.Marshal(page)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `"rows":[]`) {
		t.Fatalf("empty rows must encode as [], got %s", raw)
	}
	if page.Digest != DetailDigest([]string{}) || page.ID != page.Digest {
		t.Fatal("empty-list digest must be the canonical sha256 of []")
	}
	if err := page.VerifyDetail(nil, r.EffectDigest); err != nil {
		t.Fatalf("verify empty assembly: %v", err)
	}
}

func TestDetailStableAcrossRepeatedReceipts(t *testing.T) {
	r := bigReceipt(500, 12)
	first := DetailManifest(r)
	// Simulate a late report / retry carrying the same persisted receipt.
	again := DetailManifest(r)
	if first.ID != again.ID || first.Digest != again.Digest || first.Path != again.Path {
		t.Fatal("manifest identity changed for the same receipt")
	}
	// The digest is bound to the sealed terminal proof.
	if len(r.EffectDigest) != 64 {
		t.Fatalf("effect digest malformed: %q", r.EffectDigest)
	}
}
