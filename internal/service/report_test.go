package service

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/controlplane"
	"github.com/cedar2025/xboard-node/internal/tracker"
	"github.com/google/uuid"
)

func TestReportRetryKeepsTheTrafficBatchAndSeparatesNewUsage(t *testing.T) {
	type report struct {
		ID          string           `json:"report_id"`
		ConfirmedID string           `json:"confirmed_report_id"`
		Traffic     map[int][2]int64 `json:"traffic"`
	}
	var mu sync.Mutex
	var reports []report
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v2/server/report" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
		var received report
		if err := json.NewDecoder(r.Body).Decode(&received); err != nil {
			t.Errorf("decode report: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		reports = append(reports, received)
		if len(reports) == 1 {
			// The panel received the batch, but the node did not get a success response.
			w.WriteHeader(http.StatusGatewayTimeout)
		}
	}))
	defer server.Close()

	s := newTestService(&fakeKernel{running: true})
	s.tracker = tracker.New()
	panel := controlplane.NewPanelControlPlane(config.PanelConfig{URL: server.URL, NodeID: 1}, config.WSConfig{}, config.KernelConfig{})
	s.source = panel
	s.sink = panel

	s.tracker.Process(map[int][2]int64{1: {100, 200}}, nil, 0)
	s.pushReportSync()
	s.tracker.Process(map[int][2]int64{1: {130, 240}}, nil, 0)
	s.pushReportSync()

	mu.Lock()
	defer mu.Unlock()
	if len(reports) != 3 {
		t.Fatalf("expected initial report, retry and new batch, got %+v", reports)
	}
	if _, err := uuid.Parse(reports[0].ID); err != nil {
		t.Fatalf("invalid report ID %q: %v", reports[0].ID, err)
	}
	if reports[0].ID != reports[1].ID || reports[0].Traffic[1] != [2]int64{100, 200} || reports[1].Traffic[1] != [2]int64{100, 200} {
		t.Fatalf("retry changed the original batch: %+v", reports[:2])
	}
	if _, err := uuid.Parse(reports[2].ID); err != nil || reports[2].ID == reports[0].ID || reports[2].Traffic[1] != [2]int64{30, 40} {
		t.Fatalf("new usage did not get an independent batch: %+v", reports[2])
	}
	if reports[0].ConfirmedID != "" || reports[1].ConfirmedID != "" || reports[2].ConfirmedID != reports[0].ID {
		t.Fatalf("unexpected acknowledgement of a traffic batch: %+v", reports)
	}
}
