package model

import "testing"

func TestHandoverInputValidation(t *testing.T) {
	valid := HandoverInput{Operator: "lead", From: "duty-day", To: "duty-night"}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid handover rejected: %v", err)
	}
	for _, tc := range []struct {
		name string
		mut  func(*HandoverInput)
	}{
		{"missing operator", func(h *HandoverInput) { h.Operator = "" }},
		{"bad from", func(h *HandoverInput) { h.From = "Bad Name" }},
		{"same seat", func(h *HandoverInput) { h.To = h.From }},
		{"reason too long", func(h *HandoverInput) { h.Reason = string(make([]byte, MaxReason+1)) }},
		{"bad idempotency key", func(h *HandoverInput) { h.IdempotencyKey = "UPPER" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := valid
			tc.mut(&in)
			if err := in.Validate(); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}
}

func TestGroupInputValidation(t *testing.T) {
	if err := (GroupInput{ID: "duty", Issuer: "duty-day", Operator: "lead"}).Validate(); err != nil {
		t.Fatalf("valid group input rejected: %v", err)
	}
	if err := (GroupInput{ID: "duty", Issuer: "duty-day"}).Validate(); err != nil {
		t.Fatalf("operator should be optional: %v", err)
	}
	if err := (GroupInput{ID: "bad id", Issuer: "duty-day"}).Validate(); err == nil {
		t.Fatal("expected invalid group id to fail")
	}
}

func TestRequestFingerprintCrossesHandover(t *testing.T) {
	old := Submit{DeviceID: "slow-a", Issuer: "duty-day", Key: "retry-1",
		Selector: Selector{Class: "cache", Through: 100}}
	next := Submit{DeviceID: "slow-a", Issuer: "duty-night", Key: "retry-1",
		Selector: Selector{Class: "cache", Through: 100}}
	if old.RequestFingerprint() != next.RequestFingerprint() {
		t.Fatal("canonical fingerprint must be stable across an issuer handover")
	}
	if old.Fingerprint() == next.Fingerprint() {
		t.Fatal("full submit fingerprint should still include the presenting issuer")
	}
	changedSelector := next
	changedSelector.Selector.Through = 101
	if old.RequestFingerprint() == changedSelector.RequestFingerprint() {
		t.Fatal("selector change must change the canonical fingerprint")
	}
	changedDevice := next
	changedDevice.DeviceID = "slow-b"
	if old.RequestFingerprint() == changedDevice.RequestFingerprint() {
		t.Fatal("device change must change the canonical fingerprint")
	}
	changedKey := next
	changedKey.Key = "other"
	if old.RequestFingerprint() == changedKey.RequestFingerprint() {
		t.Fatal("request key change must change the canonical fingerprint")
	}
}
