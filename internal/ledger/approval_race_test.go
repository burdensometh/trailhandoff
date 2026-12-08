package ledger

import (
	"context"
	"strconv"
	"sync"
	"testing"

	"trailhandoff/internal/model"
)

// TestApprovalConcurrentAdmissionRace proves the serializable commit cannot
// silently include a device admitted concurrently with the cutover. Either the
// commit sees the stable manifest and moves the lanes, or it rejects the batch
// with manifest_drift; a partial batch is impossible.
func TestApprovalConcurrentAdmissionRace(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	seedLanesAndDevices(t, ctx, s)
	approval, err := s.BindApproval(ctx, draft())
	if err != nil {
		t.Fatal(err)
	}

	const rounds = 20
	var wg sync.WaitGroup
	submitCodes := make(chan string, rounds)
	admissionFailures := make(chan string, rounds)
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < rounds; i++ {
			_, err := s.SubmitApproval(ctx, approval.ID)
			submitCodes <- model.Code(err)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < rounds; i++ {
			// Distinct ids make every committed admission a real membership
			// change; races between admissions are unrelated to the approval.
			if _, err := s.RegisterDevice(ctx, model.DeviceInput{
				ID: "race" + strconv.Itoa(i), LaneID: "north", Simulator: "alpha",
			}); err != nil {
				admissionFailures <- model.Code(err)
			}
		}
	}()
	wg.Wait()
	close(submitCodes)
	close(admissionFailures)

	successes := 0
	for code := range submitCodes {
		switch code {
		case "":
			successes++
		case "manifest_drift", "conflict":
			// Drift was detected, or the serializable retry budget was spent
			// under contention. Both leave the batch safely unapplied.
		default:
			t.Fatalf("submit returned an unexpected code %q", code)
		}
	}
	for code := range admissionFailures {
		// Admission contention is outside the approval contract; only verify
		// it never surfaces as a partial cutover below.
		t.Logf("concurrent admission reported %s", code)
	}

	moved, err := s.Lane(ctx, "north")
	if err != nil {
		t.Fatal(err)
	}
	south, err := s.Lane(ctx, "south")
	if err != nil {
		t.Fatal(err)
	}
	switch successes {
	case 0:
		if moved.Epoch != 1 || south.Epoch != 1 {
			t.Fatalf("a fully rejected batch must leave both lanes at epoch 1: %+v %+v", moved, south)
		}
	case 1:
		// Exactly one submit can win, and only while the manifest matched; the
		// whole batch then moves together by exactly one epoch.
		if moved.Owner != model.Modern || moved.Epoch != 2 ||
			south.Owner != model.Modern || south.Epoch != 2 {
			t.Fatalf("the winning commit must move the whole batch exactly once: %+v %+v", moved, south)
		}
	default:
		t.Fatalf("at most one submit may succeed, got %d", successes)
	}
}
