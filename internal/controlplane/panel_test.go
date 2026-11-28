package controlplane

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/cedar2025/xboard-node/internal/config"
	panelapi "github.com/cedar2025/xboard-node/internal/panel"
)

func TestPanelControlPlaneUsesLegacyRoutesWithoutReplayingTraffic(t *testing.T) {
	var trafficCalls atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/server/UniProxy/config", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"server_port":8388,"base_config":{"push_interval":25,"pull_interval":30}}`))
	})
	mux.HandleFunc("GET /api/v1/server/UniProxy/user", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"users":[{"id":1,"uuid":"11111111-1111-1111-1111-111111111111"}]}`))
	})
	mux.HandleFunc("POST /api/v1/server/UniProxy/push", func(w http.ResponseWriter, r *http.Request) {
		trafficCalls.Add(1)
		if r.URL.Query().Get("token") != "fixture" || r.URL.Query().Get("node_type") != "shadowsocks" {
			t.Error("missing legacy authentication or node type")
		}
		var body map[string][2]int64
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || len(body) != 1 || body["1"] != [2]int64{12, 34} {
			t.Errorf("unexpected legacy traffic body %v, error %v", body, err)
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /api/v1/server/UniProxy/status", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	cp := NewPanelControlPlane(config.PanelConfig{URL: server.URL, Token: "fixture", NodeID: 1, NodeType: "shadowsocks"}, config.WSConfig{}, config.KernelConfig{Type: "singbox"})
	boot, err := cp.Initial(context.Background(), nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if boot.Push != nil || boot.PushInterval != 25 || boot.PullInterval != 30 || len(boot.Users) != 1 || boot.Config.Protocol != "shadowsocks" {
		t.Fatalf("unexpected legacy bootstrap: %+v", boot)
	}
	if _, err := cp.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := cp.Report(ReportPayload{ReportID: "fixture-batch", Traffic: map[int][2]int64{1: {12, 34}}, Alive: map[int][]string{1: {"192.0.2.1"}}}); err != nil {
		t.Fatalf("auxiliary endpoints must not cause a traffic retry: %v", err)
	}
	if trafficCalls.Load() != 1 {
		t.Fatalf("expected one accepted batch, got %d", trafficCalls.Load())
	}
}

func TestPanelControlPlaneDoesNotTreatAuthErrorsAsLegacy(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v2/server/handshake" {
			t.Error("authentication failure triggered a fallback")
		}
		w.WriteHeader(http.StatusForbidden)
	}))
	defer server.Close()
	cp := NewPanelControlPlane(config.PanelConfig{URL: server.URL, Token: "fixture", NodeID: 1}, config.WSConfig{}, config.KernelConfig{Type: "singbox"})
	if _, err := cp.Initial(context.Background(), nil, nil, nil); err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("expected an explicit authorization failure, got %v", err)
	}
}

func TestPanelControlPlaneInitialRejectsInvalidCustomOutbounds(t *testing.T) {
	server := newPanelTestServer(`{"protocol":"shadowsocks","server_port":8388,"custom_outbounds":[{"tag":"proxy","protocol":"socks","proxy_tag":"missing","settings":{"server":"2.2.2.2","server_port":1080}}]}`)
	defer server.Close()

	cp := NewPanelControlPlane(config.PanelConfig{URL: server.URL, Token: "token", NodeID: 1}, config.WSConfig{}, config.KernelConfig{Type: "singbox"})
	_, err := cp.Initial(context.Background(), nil, nil, nil)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if !strings.Contains(err.Error(), `initial config normalize: validate custom outbounds: custom_outbounds[0].proxy_tag references unknown outbound "missing"`) {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestPanelControlPlanePollRejectsInvalidCustomOutbounds(t *testing.T) {
	server := newPanelTestServer(`{"protocol":"shadowsocks","server_port":8388,"custom_outbounds":[{"tag":"proxy","protocol":"socks","proxy_tag":"missing","settings":{"server":"2.2.2.2","server_port":1080}}]}`)
	defer server.Close()

	cp := NewPanelControlPlane(config.PanelConfig{URL: server.URL, Token: "token", NodeID: 1}, config.WSConfig{}, config.KernelConfig{Type: "singbox"})
	_, err := cp.Poll(context.Background())
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if !strings.Contains(err.Error(), `poll config normalize: validate custom outbounds: custom_outbounds[0].proxy_tag references unknown outbound "missing"`) {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestTranslateWSEventRejectsInvalidCustomOutbounds(t *testing.T) {
	_, err := TranslateWSEvent(panelapi.WSEvent{
		Type: panelapi.WSEventSyncConfig,
		Config: &panelapi.NodeConfig{
			Protocol:   "shadowsocks",
			ServerPort: 8388,
			CustomOutbounds: []panelapi.OutboundConfig{
				{Tag: "proxy", Protocol: "socks", ProxyTag: "missing", Settings: map[string]any{"server": "2.2.2.2", "server_port": 1080}},
			},
		},
	}, config.KernelConfig{Type: "singbox"})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if !strings.Contains(err.Error(), `translate node config: validate custom outbounds: custom_outbounds[0].proxy_tag references unknown outbound "missing"`) {
		t.Fatalf("unexpected error: %v", err)
	}
}

func newPanelTestServer(configBody string) *httptest.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v2/server/handshake", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"websocket":{"enabled":false},"settings":{"push_interval":60,"pull_interval":60}}`))
	})
	mux.HandleFunc("/api/v1/server/UniProxy/config", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(configBody))
	})
	mux.HandleFunc("/api/v1/server/UniProxy/user", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"users":[{"id":1,"uuid":"11111111-1111-1111-1111-111111111111"}]}`))
	})
	return httptest.NewServer(mux)
}

func TestTranslateWSEventRejectsUnsupportedProtocolForKernel(t *testing.T) {
	_, err := TranslateWSEvent(panelapi.WSEvent{
		Type: panelapi.WSEventSyncConfig,
		Config: &panelapi.NodeConfig{
			Protocol:   "shadowsocks",
			ServerPort: 8388,
			CustomOutbounds: []panelapi.OutboundConfig{
				{Tag: "hy2", Protocol: "hysteria2", Settings: map[string]any{"server": "2.2.2.2", "server_port": 8443}},
			},
		},
	}, config.KernelConfig{Type: "xray"})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if !strings.Contains(err.Error(), `translate node config: validate custom outbounds: custom_outbounds[0].protocol "hysteria2" is not supported by kernel "xray"`) {
		t.Fatalf("unexpected error: %v", err)
	}
}
