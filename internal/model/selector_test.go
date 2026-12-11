package model

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestSelectorSingleContractIsUnchanged(t *testing.T) {
	var s Selector
	if err := json.Unmarshal([]byte(`{"class":"cache","through":100}`), &s); err != nil {
		t.Fatal(err)
	}
	if s.Class != "cache" || s.Through != 100 || len(s.Classes) != 0 || s.Combined() {
		t.Fatalf("single selector decoded wrong: %+v", s)
	}
	if err := s.Validate(); err != nil {
		t.Fatalf("single selector must validate: %v", err)
	}
	body, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	if string(body) != `{"class":"cache","through":100}` {
		t.Fatalf("canonical single selector JSON changed: %s", body)
	}
	if got := s.Limits(); len(got) != 1 || got[0] != (ClassLimit{Class: "cache", Through: 100}) {
		t.Fatalf("limits = %+v", got)
	}
	if p := s.Primary(); p != (ClassLimit{Class: "cache", Through: 100}) {
		t.Fatalf("primary mirror = %+v", p)
	}
}

func TestSelectorCombinedCanonicalRoundTrip(t *testing.T) {
	raw := `{"classes":[{"class":"cache","through":100},{"class":"archive","through":5}]}`
	var s Selector
	if err := json.Unmarshal([]byte(raw), &s); err != nil {
		t.Fatal(err)
	}
	if !s.Combined() || s.Class != "" || s.Through != 0 {
		t.Fatalf("combined selector normalized wrong: %+v", s)
	}
	if err := s.Validate(); err != nil {
		t.Fatalf("combined selector must validate: %v", err)
	}
	want := []ClassLimit{{Class: "cache", Through: 100}, {Class: "archive", Through: 5}}
	if len(s.Classes) != 2 || s.Classes[0] != want[0] || s.Classes[1] != want[1] {
		t.Fatalf("classes = %+v", s.Classes)
	}
	body, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	if string(body) != raw {
		t.Fatalf("canonical combined JSON mismatch:\n got %s\nwant %s", body, raw)
	}
	if p := s.Primary(); p != want[0] {
		t.Fatalf("primary mirror should be first limit: %+v", p)
	}
}

func TestSelectorAcceptsEquivalentWireSpellings(t *testing.T) {
	cases := []string{
		`{"limits":[{"class":"cache","through":100},{"class":"archive","through":5}]}`,
		`{"ceilings":[{"class":"cache","sequence":100},{"class":"archive","ceiling":5}]}`,
		`{"selectors":[{"name":"cache","max":100},{"name":"archive","limit":5}]}`,
		`{"rules":[{"class":"cache","through":100},{"class":"archive","through":5}]}`,
		`{"class_limits":[{"class":"cache","through":100},{"class":"archive","through":5}]}`,
		`{"classes":{"cache":100,"archive":5}}`,
	}
	for _, raw := range cases {
		var s Selector
		if err := json.Unmarshal([]byte(raw), &s); err != nil {
			t.Errorf("decode %s: %v", raw, err)
			continue
		}
		if err := s.Validate(); err != nil {
			t.Errorf("validate %s: %v", raw, err)
		}
		limits := s.Limits()
		if len(limits) != 2 {
			t.Errorf("%s: got %+v", raw, limits)
			continue
		}
		byClass := map[string]int64{}
		for _, limit := range limits {
			byClass[limit.Class] = limit.Through
		}
		if byClass["cache"] != 100 || byClass["archive"] != 5 {
			t.Errorf("%s: ceilings = %+v", raw, byClass)
		}
		// Every accepted spelling canonicalizes to the same contract bytes.
		body, _ := json.Marshal(s)
		if !strings.Contains(string(body), `"classes":[`) {
			t.Errorf("%s did not canonicalize to classes: %s", raw, body)
		}
	}
}

func TestSelectorRejectsMalformedCombined(t *testing.T) {
	cases := []string{
		`{"classes":[]}`,
		`{"classes":[{"class":"cache","through":100}]}`,
		`{"classes":[{"class":"cache","through":0}]}`,
		`{"classes":[{"class":"cache","through":100},{"class":"cache","through":5}]}`,
		`{"classes":[{"class":"Bad Class","through":100}]}`,
		`{"class":"cache","through":100,"classes":[{"class":"archive","through":5}]}`,
		`{"classes":[{"class":"cache","through":100}],"limits":[{"class":"archive","through":5}]}`,
	}
	for _, raw := range cases {
		var s Selector
		if err := json.Unmarshal([]byte(raw), &s); err == nil {
			if err := s.Validate(); err == nil {
				t.Errorf("expected rejection for %s", raw)
			}
		}
	}
}

func TestSubmitCombinedRequestThroughStrictDecoder(t *testing.T) {
	raw := `{"device":"dev-1","issuer":"crew-a","key":"k-1",
		"selector":{"classes":[{"class":"cache","through":100},{"class":"archive","through":7}]}}`
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.DisallowUnknownFields()
	var in Submit
	if err := dec.Decode(&in); err != nil {
		t.Fatalf("strict decode failed: %v", err)
	}
	resolved, err := in.Resolve()
	if err != nil {
		t.Fatal(err)
	}
	if err := resolved.Validate(); err != nil {
		t.Fatal(err)
	}
	if !resolved.Selector.Combined() || len(resolved.Selector.Classes) != 2 {
		t.Fatalf("resolved selector: %+v", resolved.Selector)
	}
	// Replaying the identical request yields the identical logical fingerprint.
	again, err := json.Marshal(resolved)
	if err != nil {
		t.Fatal(err)
	}
	var second Submit
	if err := json.Unmarshal(again, &second); err != nil {
		t.Fatal(err)
	}
	resolved2, _ := second.Resolve()
	if resolved.Fingerprint() != resolved2.Fingerprint() {
		t.Fatal("combined request fingerprint is not stable across round trip")
	}
}

func TestGrantCombinedSurvivesJSONHopWithSameFingerprint(t *testing.T) {
	issued := testCombinedGrant()
	// The coordinator serializes the claim grant; the worker decodes it and
	// posts it to the simulator; the simulator compares its fingerprint with
	// the freshly authorized grant from the coordinator.
	body, err := json.Marshal(issued)
	if err != nil {
		t.Fatal(err)
	}
	var overWire Grant
	if err := json.Unmarshal(body, &overWire); err != nil {
		t.Fatal(err)
	}
	if !overWire.Selector.Combined() || len(overWire.Selector.Classes) != 2 {
		t.Fatalf("grant selector lost its limits over JSON: %+v", overWire.Selector)
	}
	if issued.Fingerprint() != overWire.Fingerprint() {
		t.Fatal("grant fingerprint changed across the JSON contract hop")
	}
	receipt := Receipt{
		DeviceID: issued.DeviceID, CommandID: issued.CommandID, Order: issued.Order,
		Outcome: Applied, Removed: []string{"a-1", "c-1"}, GrantDigest: issued.Fingerprint(),
		RecordedAt: time.Now(),
	}.Seal()
	if err := receipt.Verify(overWire); err != nil {
		t.Fatalf("receipt built from the original grant does not verify against the wire grant: %v", err)
	}
}

func testCombinedGrant() Grant {
	return Grant{
		CommandID: "0000000000000000000000000000000a",
		Token:     "0000000000000000000000000000000b",
		DeviceID:  "d1",
		Simulator: "alpha",
		Order:     1,
		Selector: Selector{Classes: []ClassLimit{
			{Class: "cache", Through: 5},
			{Class: "archive", Through: 9},
		}},
		GrantSummary: GrantSummary{Owner: Modern, Epoch: 2, Disposition: Cleanup, IssuedAt: time.Now()},
	}
}

func TestSubmitTopLevelAliasResolves(t *testing.T) {
	var in Submit
	raw := `{"device":"d","issuer":"i","key":"k","selectors":[{"class":"cache","through":3},{"class":"log","through":9}]}`
	if err := json.Unmarshal([]byte(raw), &in); err != nil {
		t.Fatal(err)
	}
	resolved, err := in.Resolve()
	if err != nil {
		t.Fatal(err)
	}
	if len(resolved.Selector.Classes) != 2 || len(resolved.Selectors) != 0 {
		t.Fatalf("alias not canonicalized: %+v", resolved)
	}
	if err := resolved.Validate(); err != nil {
		t.Fatal(err)
	}
	if _, err := (Submit{
		DeviceID: "d", Issuer: "i", Key: "k",
		Selector: Selector{Class: "cache", Through: 1},
		Classes:  []ClassLimit{{Class: "archive", Through: 2}},
	}).Resolve(); err == nil {
		t.Fatal("mixed selector forms must be rejected")
	}
}
