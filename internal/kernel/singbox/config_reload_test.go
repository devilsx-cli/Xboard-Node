package singbox

import (
	"context"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/cert"
	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing/service"
)

func TestReloadAppliesProtocolAndOutboundTogether(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	listener.Close()
	certs := cert.NewManager(config.CertConfig{CertMode: "self", Domain: "example.test", CertDir: t.TempDir()})
	if err := certs.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	initial := &model.NodeSpec{Protocol: "anytls", ServerPort: port}
	users := []model.UserSpec{{ID: 1, UUID: "1cd2508f-c2af-4cd0-919f-f28c7b4fb57b"}}
	s := New(config.KernelConfig{Type: "singbox", LogLevel: "error"})
	if err := s.Start(initial, users, certs.TLSCert()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Stop)
	oldTracker := s.connTracker
	next := *initial
	next.Protocol = "vless"
	next.CustomOutbounds = []model.OutboundConfig{{
		Tag: "relay", Protocol: "socks", ProxyTag: "direct",
		Settings: map[string]any{"server": "192.0.2.3", "server_port": 1080},
	}}
	next.Routes = []model.RouteRule{{Match: []string{"example.test"}, Action: "dns", ActionValue: "192.0.2.53"}}
	if err := s.Reload(&next, users, kernel.TLSCert{}); err != nil {
		t.Fatal(err)
	}
	manager := service.FromContext[adapter.OutboundManager](s.ctx)
	if _, ok := manager.Outbound("relay"); !ok || s.nodeConfig.Protocol != "vless" || s.connTracker != oldTracker {
		t.Fatal("replacement did not apply the new protocol and outbound while preserving counters")
	}
	invalid := next
	invalid.CustomOutbounds = []model.OutboundConfig{{Tag: "invalid", Protocol: "unknown"}}
	if err := s.Reload(&invalid, users, kernel.TLSCert{}); err == nil || s.nodeConfig != &next {
		t.Fatal("invalid replacement did not retain the last working configuration")
	}
}

func TestReloadRestoresOriginalListenerAfterBindFailure(t *testing.T) {
	udp, err := net.ListenPacket("udp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	defer udp.Close()
	port := udp.LocalAddr().(*net.UDPAddr).Port
	initial := &model.NodeSpec{Protocol: "vless", ServerPort: port}
	users := []model.UserSpec{{ID: 1, UUID: "1cd2508f-c2af-4cd0-919f-f28c7b4fb57b"}}
	s := New(config.KernelConfig{Type: "singbox", LogLevel: "error"})
	if err := s.Start(initial, users, kernel.TLSCert{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Stop)
	next := &model.NodeSpec{Protocol: "shadowsocks", ServerPort: port, Cipher: "aes-128-gcm"}
	if err := s.Reload(next, users, kernel.TLSCert{}); err == nil || s.nodeConfig != initial {
		t.Fatal("failed replacement should retain the original config")
	}
	conn, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)), time.Second)
	if err != nil {
		t.Fatalf("old listener was not restored: %v", err)
	}
	conn.Close()
}
