package api

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"trailhandoff/internal/device"
	"trailhandoff/internal/model"
)

func newDetailTestServer(t *testing.T, deviceID string, samples []model.Sample, grant model.Grant) (*DeviceServer, *device.Store, model.Receipt) {
	t.Helper()
	dir := t.TempDir()
	store, err := device.Open("alpha", dir, false, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if _, err := store.Seed(model.Seed{DeviceID: deviceID, Samples: samples}); err != nil {
		t.Fatal(err)
	}
	receipt, err := store.Apply(context.Background(), grant)
	if err != nil {
		t.Fatalf("apply grant: %v", err)
	}
	server := &DeviceServer{Store: store, Log: slog.New(slog.NewTextHandler(io.Discard, nil)), Key: "test-key"}
	return server, store, receipt
}

func bigSamples(n int) []model.Sample {
	samples := make([]model.Sample, n)
	for i := 0; i < n; i++ {
		// Long enough identifiers to make the inline receipt exceed 64 KiB.
		id := fmt.Sprintf("bulk-sample-%06d-%s", i, strings.Repeat("q", 28))
		if len(id) > 64 {
			id = id[:64]
		}
		samples[i] = model.Sample{ID: id, Class: "cache", Sequence: int64(i + 1)}
	}
	return samples
}

func testGrant(deviceID, commandID string, order int64, class string, through int64) model.Grant {
	return model.Grant{
		CommandID:    commandID,
		Token:        "00000000000000000000000000000002",
		DeviceID:     deviceID,
		Simulator:    "alpha",
		Order:        order,
		Selector:     model.Selector{Class: class, Through: through},
		GrantSummary: model.GrantSummary{Owner: model.Legacy, Epoch: 1, Disposition: model.Cleanup, IssuedAt: time.Now().UTC()},
	}
}

func getJSON(t *testing.T, handler http.Handler, path string, target any) (int, []byte) {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	handler.ServeHTTP(rec, req)
	body := rec.Body.Bytes()
	if target != nil && rec.Code == http.StatusOK {
		if err := json.Unmarshal(body, target); err != nil {
			t.Fatalf("decode %s: %v\nbody prefix: %s", path, err, body[:min(len(body), 400)])
		}
	}
	return rec.Code, body
}

func TestDeviceBoundedReceiptAndDetailPages(t *testing.T) {
	const deviceID = "bigdev"
	samples := bigSamples(4096)
	grant := testGrant(deviceID, "00000000000000000000000000000001", 1, "cache", 4096)
	server, _, receipt := newDetailTestServer(t, deviceID, samples, grant)
	handler := server.Routes()

	if len(receipt.Removed) != 4096 {
		t.Fatalf("expected 4096 removed, got %d", len(receipt.Removed))
	}
	inline, _ := encodeJSON(receipt)
	if len(inline) <= model.ReportBudget {
		t.Fatalf("test setup must produce an over-budget receipt, got %d bytes", len(inline))
	}

	// The ordinary single-receipt report is bounded and carries the manifest.
	path := "/v1/journals/" + deviceID + "/receipts/" + receipt.CommandID
	code, body := getJSON(t, handler, path, nil)
	if code != http.StatusOK {
		t.Fatalf("single receipt status %d body %s", code, body)
	}
	if len(body) > model.ReportBudget {
		t.Fatalf("bounded receipt response is %d bytes, over 64 KiB", len(body))
	}
	var view ReceiptView
	if err := json.Unmarshal(body, &view); err != nil {
		t.Fatal(err)
	}
	if len(view.Removed) != 0 || view.Details == nil {
		t.Fatalf("expected externalized empty removed list with details: removed=%d details=%v", len(view.Removed), view.Details != nil)
	}
	if view.Details.Count != 4096 || view.Details.Digest != model.DetailDigest(receipt.Removed) ||
		view.Details.ID != view.Details.Digest || view.Details.EffectDigest != receipt.EffectDigest {
		t.Fatalf("manifest mismatch: %+v", view.Details)
	}
	if len(view.Details.Rows) == 0 || view.Details.Next == "" {
		t.Fatalf("embedded first page must carry rows and a cursor: %+v", view.Details)
	}

	// full=1 retains the authoritative complete receipt for internal callers.
	code, fullBody := getJSON(t, handler, path+"?full=1", nil)
	if code != 200 || len(fullBody) <= model.ReportBudget {
		t.Fatalf("full receipt: code=%d len=%d", code, len(fullBody))
	}
	var full model.Receipt
	if err := json.Unmarshal(fullBody, &full); err != nil || len(full.Removed) != 4096 {
		t.Fatalf("full receipt decode: %v removed=%d", err, len(full.Removed))
	}

	// Page through the physical detail resource and reassemble the original.
	cursor := ""
	var assembled []string
	pages := 0
	for {
		pagePath := path + "/details?limit=200"
		if cursor != "" {
			pagePath += "&cursor=" + cursor
		}
		var page model.Detail
		code, pageBody := getJSON(t, handler, pagePath, &page)
		if code != 200 {
			t.Fatalf("detail page status %d: %s", code, pageBody)
		}
		if len(pageBody) > model.ReportBudget {
			t.Fatalf("detail page %d is %d bytes", pages, len(pageBody))
		}
		if page.Count != 4096 || page.Digest != model.DetailDigest(receipt.Removed) ||
			page.EffectDigest != receipt.EffectDigest {
			t.Fatalf("page manifest wrong: %+v", page)
		}
		assembled = append(assembled, page.Rows...)
		pages++
		if page.Next == "" {
			break
		}
		cursor = page.Next
		if pages > 40 {
			t.Fatal("detail pagination did not terminate")
		}
	}
	if len(assembled) != len(receipt.Removed) {
		t.Fatalf("assembled %d ids, want %d", len(assembled), len(receipt.Removed))
	}
	for i := range assembled {
		if assembled[i] != receipt.Removed[i] {
			t.Fatalf("detail stream differs at %d", i)
		}
	}
	if model.DetailDigest(assembled) != model.DetailDigest(receipt.Removed) {
		t.Fatal("reassembled detail digest mismatch")
	}

	// The receipt window list is also bounded and points at the manifest.
	code, listBody := getJSON(t, handler, "/v1/journals/"+deviceID+"/receipts?limit=20", nil)
	if code != 200 || len(listBody) > model.ReportBudget {
		t.Fatalf("receipt list code=%d len=%d", code, len(listBody))
	}
	var listPage model.Page[ReceiptView]
	if err := json.Unmarshal(listBody, &listPage); err != nil {
		t.Fatal(err)
	}
	if len(listPage.Rows) != 1 || listPage.Rows[0].Details == nil || listPage.Rows[0].Details.Count != 4096 {
		t.Fatalf(" bounded receipt list wrong: %+v", listPage.Rows)
	}
}

func TestDeviceShortReceiptStaysInlineAndCompatible(t *testing.T) {
	const deviceID = "slow-a"
	samples := []model.Sample{
		{ID: "c-old", Class: "cache", Sequence: 1},
		{ID: "c-future", Class: "cache", Sequence: 150},
		{ID: "a-retained", Class: "archive", Sequence: 1},
	}
	grant := testGrant(deviceID, "00000000000000000000000000000003", 1, "cache", 100)
	server, _, receipt := newDetailTestServer(t, deviceID, samples, grant)
	handler := server.Routes()

	if len(receipt.Removed) != 1 || receipt.Removed[0] != "c-old" {
		t.Fatalf("unexpected physical effect: %+v", receipt.Removed)
	}

	// Default single-receipt report must be the exact legacy full envelope.
	path := "/v1/journals/" + deviceID + "/receipts/" + receipt.CommandID
	code, body := getJSON(t, handler, path, nil)
	if code != 200 {
		t.Fatalf("status %d: %s", code, body)
	}
	expected, err := encodeJSON(receipt)
	if err != nil {
		t.Fatal(err)
	}
	if string(body) != string(expected) {
		t.Fatalf("short report changed shape:\n got %s\nwant %s", body, expected)
	}
	var decoded model.Receipt
	if err := json.Unmarshal(body, &decoded); err != nil || len(decoded.Removed) != 1 {
		t.Fatalf("inline receipt decode: %v", err)
	}

	// The detail resource still serves the complete one-element list.
	var page model.Detail
	code, pageBody := getJSON(t, handler, path+"/details", &page)
	if code != 200 {
		t.Fatalf("details status %d: %s", code, pageBody)
	}
	if page.Count != 1 || len(page.Rows) != 1 || page.Rows[0] != "c-old" || page.Next != "" {
		t.Fatalf("short detail page wrong: %+v", page)
	}

	// The window list keeps the legacy shape with inline removed lists.
	code, listBody := getJSON(t, handler, "/v1/journals/"+deviceID+"/receipts", nil)
	if code != 200 {
		t.Fatalf("list status %d: %s", code, listBody)
	}
	var list model.Page[model.Receipt]
	if err := json.Unmarshal(listBody, &list); err != nil || len(list.Rows) != 1 ||
		len(list.Rows[0].Removed) != 1 || list.Rows[0].Removed[0] != "c-old" {
		t.Fatalf("legacy receipt window shape changed: %+v %v", list, err)
	}
}

func TestDeviceDetailErrors(t *testing.T) {
	server, _, _ := newDetailTestServer(t, "dev", []model.Sample{{ID: "x", Class: "cache", Sequence: 1}},
		testGrant("dev", "00000000000000000000000000000009", 1, "cache", 1))
	handler := server.Routes()

	// Unknown command -> 404.
	code, body := getJSON(t, handler, "/v1/journals/dev/receipts/"+strings.Repeat("a", 32)+"/details", nil)
	if code != http.StatusNotFound {
		t.Fatalf("unknown detail should 404, got %d %s", code, body)
	}
	// Bad page size -> 400.
	code, body = getJSON(t, handler, "/v1/journals/dev/receipts/00000000000000000000000000000009/details?limit=9999", nil)
	if code != http.StatusBadRequest {
		t.Fatalf("bad limit should 400, got %d %s", code, body)
	}
	// Bad cursor -> 400.
	code, body = getJSON(t, handler, "/v1/journals/dev/receipts/00000000000000000000000000000009/details?cursor=!!!", nil)
	if code != http.StatusBadRequest {
		t.Fatalf("bad cursor should 400, got %d %s", code, body)
	}
}
