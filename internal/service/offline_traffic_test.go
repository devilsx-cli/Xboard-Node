//go:build linux

package service

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
)

type usageKernel struct {
	fakeKernel
	counts [2]int64
}

func (k *usageKernel) GetUserTraffic(context.Context) (map[int][2]int64, map[int]map[string]bool, int, error) {
	return map[int][2]int64{12: k.counts}, nil, 0, nil
}

type usageBatch struct {
	ID        string           `json:"report_id"`
	Confirmed string           `json:"confirmed_report_id"`
	Traffic   map[int][2]int64 `json:"traffic"`
}

func meterFixture(t *testing.T, c config.Config) (*Service, *usageKernel) {
	t.Helper()
	s := New(&c)
	k := &usageKernel{}
	s.kernel = k
	if err := s.enableOffline(); err != nil {
		t.Fatal(err)
	}
	if err := s.initialSetup(t.Context()); err != nil {
		s.closeOffline()
		t.Fatal(err)
	}
	return s, k
}
func TestDurableBatchSurvivesLostAckAndRestart(t *testing.T) {
	var mu sync.Mutex
	var batches []usageBatch
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v2/server/report" {
			fixtureJSON(w, r)
			return
		}
		var b usageBatch
		if err := json.NewDecoder(r.Body).Decode(&b); err != nil {
			t.Error(err)
		}
		mu.Lock()
		defer mu.Unlock()
		batches = append(batches, b)
		if len(batches) == 1 {
			w.WriteHeader(504)
			return
		}
		w.WriteHeader(204)
	}))
	defer srv.Close()
	c := protectedFixture(t, srv.URL)
	s, k := meterFixture(t, c)
	k.counts = [2]int64{100, 200}
	s.trackAndEnforce(t.Context())
	s.pushReportSync()
	k.counts = [2]int64{115, 220}
	s.trackAndEnforce(t.Context())
	s.trackAndEnforce(t.Context())
	s.closeOffline() // crash: no final push
	s, k = meterFixture(t, c)
	k.counts = [2]int64{35, 45}
	s.trackAndEnforce(t.Context())
	s.pushReportSync()
	s.closeOffline()
	s, _ = meterFixture(t, c)
	s.pushReportSync()
	s.closeOffline()
	mu.Lock()
	defer mu.Unlock()
	if len(batches) != 4 {
		t.Fatalf("expected lost ACK, retry, queued, heartbeat: got %d requests", len(batches))
	}
	a, b, d, last := batches[0], batches[1], batches[2], batches[3]
	if a.ID == "" || a.ID != b.ID || a.Traffic[12] != [2]int64{100, 200} || b.Traffic[12] != a.Traffic[12] {
		t.Error("retry mutated batch")
	}
	if d.ID == a.ID || d.ID == "" || d.Confirmed != a.ID || d.Traffic[12] != [2]int64{50, 65} || len(last.Traffic) != 0 || last.Confirmed != d.ID {
		t.Error("lost/repeated usage or confirmation across restart")
	}
}
func TestDurableLegacyUncertainTrafficIsNotReplayed(t *testing.T) {
	var mu sync.Mutex
	submitted := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/server/handshake":
			w.WriteHeader(404)
		case "/api/v1/server/UniProxy/push":
			mu.Lock()
			submitted++
			mu.Unlock()
			w.WriteHeader(504)
		default:
			fixtureJSON(w, r)
		}
	}))
	defer srv.Close()
	c := protectedFixture(t, srv.URL)
	s, k := meterFixture(t, c)
	k.counts = [2]int64{10, 20}
	s.trackAndEnforce(t.Context())
	s.pushReportSync()
	s.pushReportSync()
	s.closeOffline()
	s, _ = meterFixture(t, c)
	s.pushReportSync()
	s.closeOffline()
	mu.Lock()
	defer mu.Unlock()
	if submitted != 1 {
		t.Fatalf("legacy ambiguous batch submitted %d times", submitted)
	}
}

func TestDurableDynamicHold(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/server/UniProxy/config" {
			w.Write([]byte(`{"protocol":"vless","server_port":32100,"dynamic_limit":{"enabled":true,"trigger_time":1,"trigger_speed":5,"speed":2,"time":60}}`))
			return
		}
		fixtureJSON(w, r)
	}))
	defer srv.Close()
	c := protectedFixture(t, srv.URL)
	s, k := meterFixture(t, c)
	if err := s.saveAuthority(); err != nil {
		t.Fatal(err)
	}
	start := time.Now().Add(-3 * time.Second)
	s.speedTracker.Observe(start, map[int][2]int64{12: {0, 0}})
	k.counts = [2]int64{4000000, 0}
	s.trackAndEnforce(t.Context())
	if s.speedTracker.GetLimiter(fixtureUUID).Limit() != 250000 {
		t.Fatal("dynamic limit not triggered")
	}
	s.closeOffline()
	srv.Close()
	restored, _ := meterFixture(t, c)
	defer restored.closeOffline()
	if restored.speedTracker.GetLimiter(fixtureUUID).Limit() != 250000 {
		t.Fatal("restart silently relaxed the active dynamic limit")
	}
	restored.speedTracker.Observe(time.Now().Add(61*time.Second), nil)
	if restored.speedTracker.GetLimiter(fixtureUUID).Limit() != 1000000 {
		t.Fatal("dynamic limit did not expire")
	}
}
