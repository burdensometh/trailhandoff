package api

import (
	"testing"
	"time"

	"trailhandoff/internal/model"
)

// x22SealedReceipt builds a properly sealed synthetic physical receipt for
// the local frozen-batch tests. The x22 prefix keeps these helpers unique if
// the evaluation adds its own test files to this package.
func x22SealedReceipt(order int64, commandID string, outcome string, removed []string) model.Receipt {
	return x22SealedReceiptDevice("dev-a", order, commandID, outcome, removed)
}

func x22SealedReceiptDevice(device string, order int64, commandID string, outcome string, removed []string) model.Receipt {
	return model.Receipt{
		DeviceID:   device,
		CommandID:  commandID,
		Order:      order,
		Outcome:    outcome,
		Removed:    removed,
		RecordedAt: time.Now().UTC(),
	}.Seal()
}

func x22RepeatHex(ch string, n int) string {
	out := make([]byte, n)
	for i := range out {
		out[i] = ch[0]
	}
	return string(out)
}

// TestX22FrozenWindowLateReportStability reproduces the reported incident: at
// the same continuation window, a late coordinator report used to change the
// live audit's verdict. The frozen engine only sees the pinned command
// snapshot, so repeated assembly is identical.
func TestX22FrozenWindowLateReportStability(t *testing.T) {
	cmd1ID := x22RepeatHex("a", 32)
	cmd2ID := x22RepeatHex("b", 32)

	physical1 := x22SealedReceipt(1, cmd1ID, model.Applied, []string{"c-old"})
	physical2 := x22SealedReceipt(2, cmd2ID, model.Applied, []string{"c-future"})

	frozenCommands := []model.Command{
		{ID: cmd1ID, DeviceID: "dev-a", Order: 1, Status: model.Granted,
			Grant: &model.GrantSummary{Owner: model.Legacy, Epoch: 1, Disposition: model.Cleanup, IssuedAt: time.Now().UTC()}},
		{ID: cmd2ID, DeviceID: "dev-a", Order: 2, Status: model.Applied, Receipt: &physical2},
	}

	first := frozenWindowIssues(1, 2, frozenCommands,
		map[int64]model.Receipt{1: physical1, 2: physical2}, nil)
	if len(first) != 1 || first[0].Order != 1 || first[0].Kind != "awaiting_report" {
		t.Fatalf("expected one awaiting_report at order 1, got %+v", first)
	}
	again := frozenWindowIssues(1, 2, frozenCommands,
		map[int64]model.Receipt{1: physical1, 2: physical2}, nil)
	if len(again) != len(first) || again[0] != first[0] {
		t.Fatalf("frozen page is not reproducible: %+v vs %+v", again, first)
	}

	// A late report arriving AFTER the freeze updates live state; the batch's
	// pinned slice is untouched.
	updated := []model.Command{
		{ID: cmd1ID, DeviceID: "dev-a", Order: 1, Status: model.Applied, Receipt: &physical1},
		{ID: cmd2ID, DeviceID: "dev-a", Order: 2, Status: model.Applied, Receipt: &physical2},
	}
	live := buildAuditIssues(1, 2, updated, map[int64]model.Receipt{1: physical1, 2: physical2})
	if len(live) != 0 {
		t.Fatalf("late report should make the live window clean, got %+v", live)
	}
	stillFrozen := frozenWindowIssues(1, 2, frozenCommands,
		map[int64]model.Receipt{1: physical1, 2: physical2}, nil)
	if len(stillFrozen) != 1 || stillFrozen[0].Kind != "awaiting_report" {
		t.Fatalf("old batch must retain its original differences, got %+v", stillFrozen)
	}
}

func TestX22FrozenWindowUnavailableSegment(t *testing.T) {
	commands := []model.Command{
		{ID: x22RepeatHex("c", 32), DeviceID: "dev-b", Order: 1, Status: model.Queued},
		{ID: x22RepeatHex("d", 32), DeviceID: "dev-b", Order: 2, Status: model.Queued},
		{ID: x22RepeatHex("e", 32), DeviceID: "dev-b", Order: 3, Status: model.Queued},
	}
	segments := []model.AuditSegment{
		{Index: 1, From: 1, To: 2, Status: model.AuditSegmentUnavailable, Detail: "internal: dial tcp: connection refused"},
		{Index: 2, From: 3, To: 3, Status: model.AuditSegmentCaptured},
	}
	issues := frozenWindowIssues(1, 3, commands, map[int64]model.Receipt{}, segments)
	if len(issues) != 1 {
		t.Fatalf("expected exactly one availability marker, got %+v", issues)
	}
	if issues[0].Order != 1 || issues[0].Kind != model.AuditEvidenceUnavailable {
		t.Fatalf("unexpected marker: %+v", issues[0])
	}

	tail := frozenWindowIssues(2, 2, commands[1:2], map[int64]model.Receipt{}, segments)
	if len(tail) != 1 || tail[0].Order != 2 || tail[0].Kind != model.AuditEvidenceUnavailable {
		t.Fatalf("tail window marker wrong: %+v", tail)
	}

	clean := frozenWindowIssues(3, 3, commands[2:], map[int64]model.Receipt{}, segments)
	if len(clean) != 0 {
		t.Fatalf("captured in-flight segment should be clean, got %+v", clean)
	}
}

func TestX22BuildAuditIssuesKnownKinds(t *testing.T) {
	cmdID := x22RepeatHex("f", 32)
	good := x22SealedReceipt(1, cmdID, model.Applied, []string{"x"})
	oldEffect := x22SealedReceipt(1, cmdID, model.Applied, []string{"old"})
	cases := []struct {
		name     string
		command  model.Command
		receipt  model.Receipt
		present  bool
		wantKind string
	}{
		{name: "missing physical receipt with coordinator receipt",
			command: model.Command{ID: cmdID, DeviceID: "dev-a", Order: 1, Status: model.Applied, Receipt: &good},
			present: false, wantKind: "missing_physical_receipt"},
		{name: "different command",
			command: model.Command{ID: cmdID, DeviceID: "dev-a", Order: 1},
			receipt: x22SealedReceipt(1, x22RepeatHex("9", 32), model.Applied, nil), present: true,
			wantKind: "different_command"},
		{name: "damaged proof",
			command: model.Command{ID: cmdID, DeviceID: "dev-a", Order: 1, Grant: &model.GrantSummary{Epoch: 1}},
			receipt: func() model.Receipt {
				r := x22SealedReceipt(1, cmdID, model.Applied, nil)
				r.EffectDigest = "deadbeef"
				return r
			}(), present: true, wantKind: "damaged_physical_proof"},
		{name: "authorization not observed",
			command: model.Command{ID: cmdID, DeviceID: "dev-a", Order: 1},
			receipt: x22SealedReceipt(1, cmdID, model.Applied, nil), present: true,
			wantKind: "authorization_not_observed"},
		{name: "different effect",
			command: model.Command{ID: cmdID, DeviceID: "dev-a", Order: 1, Receipt: &oldEffect},
			receipt: x22SealedReceipt(1, cmdID, model.Applied, []string{"new"}), present: true,
			wantKind: "different_effect"},
		{name: "clean",
			command: model.Command{ID: cmdID, DeviceID: "dev-a", Order: 1, Status: model.Applied, Receipt: &good},
			receipt: good, present: true, wantKind: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			physical := map[int64]model.Receipt{}
			if tc.present {
				physical[tc.command.Order] = tc.receipt
			}
			issues := buildAuditIssues(1, 1, []model.Command{tc.command}, physical)
			if tc.wantKind == "" {
				if len(issues) != 0 {
					t.Fatalf("expected no issues, got %+v", issues)
				}
				return
			}
			if len(issues) != 1 || issues[0].Kind != tc.wantKind {
				t.Fatalf("want kind %q, got %+v", tc.wantKind, issues)
			}
		})
	}
}

func TestX22BuildAuditIssuesUnknownPhysicalEffect(t *testing.T) {
	issues := buildAuditIssues(1, 2, nil, map[int64]model.Receipt{
		2: x22SealedReceipt(2, x22RepeatHex("7", 32), model.Applied, nil),
	})
	if len(issues) != 1 || issues[0].Kind != "unknown_physical_effect" || issues[0].Order != 2 {
		t.Fatalf("expected unknown_physical_effect at order 2, got %+v", issues)
	}
}
