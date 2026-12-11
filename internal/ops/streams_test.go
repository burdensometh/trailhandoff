package ops

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"trailhandoff/internal/api"
	"trailhandoff/internal/model"
)

// The NDJSON importer must canonicalize top-level combined-selector aliases
// before its client-side validation, matching the server-side Resolve path.
func TestImportLineResolvesCombinedAlias(t *testing.T) {
	var received model.Submit
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		if err := json.Unmarshal(body, &received); err != nil {
			t.Errorf("server decoded request: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(model.Submission{
			Command: model.Command{ID: strings.Repeat("a", 32), Status: model.Queued},
		})
	}))
	defer srv.Close()

	client, err := api.NewClient(srv.URL, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	c := cli{ctx: context.Background(), api: client, out: io.Discard, err: io.Discard}

	line := `{"device":"d1","issuer":"i1","key":"k1",` +
		`"selectors":[{"class":"cache","through":5},{"class":"archive","through":9}]}`
	result, err := c.importLine(line)
	if err != nil {
		t.Fatalf("alias import line rejected: %v", err)
	}
	if result.Command.ID != strings.Repeat("a", 32) {
		t.Fatalf("unexpected submission result: %+v", result)
	}
	if len(received.Selector.Classes) != 2 {
		t.Fatalf("server received non-canonical selector: %+v", received.Selector)
	}
	if len(received.Selectors) != 0 || len(received.Classes) != 0 || len(received.Limits) != 0 {
		t.Fatalf("top-level aliases were not cleared: %+v", received)
	}
	if received.Selector.Classes[0] != (model.ClassLimit{Class: "cache", Through: 5}) ||
		received.Selector.Classes[1] != (model.ClassLimit{Class: "archive", Through: 9}) {
		t.Fatalf("canonical limits wrong: %+v", received.Selector.Classes)
	}

	// A one-element combined list is not a valid multi-class cleanup.
	single := `{"device":"d1","issuer":"i1","key":"k2",` +
		`"selector":{"classes":[{"class":"cache","through":1}]}}`
	if _, err := c.importLine(single); err == nil {
		t.Fatal("one-element classes list must be rejected")
	}

	// The original single-class NDJSON shape still imports unchanged.
	classic := `{"device":"d1","issuer":"i1","key":"k3","selector":{"class":"cache","through":100}}`
	if _, err := c.importLine(classic); err != nil {
		t.Fatalf("classic import line rejected: %v", err)
	}
	if received.Selector.Class != "cache" || received.Selector.Through != 100 || len(received.Selector.Classes) != 0 {
		t.Fatalf("classic selector altered: %+v", received.Selector)
	}
}
