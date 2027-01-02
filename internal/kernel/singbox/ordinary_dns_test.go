package singbox

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/miekg/dns"
	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing/service"
)

func fixtureDNS(t *testing.T, ip string) string {
	t.Helper()
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &dns.Server{PacketConn: pc, Handler: dns.HandlerFunc(func(w dns.ResponseWriter, r *dns.Msg) {
		resp := new(dns.Msg).SetReply(r)
		if len(r.Question) == 1 && r.Question[0].Qtype == dns.TypeA {
			resp.Answer = []dns.RR{&dns.A{Hdr: dns.RR_Header{Name: r.Question[0].Name, Rrtype: dns.TypeA, Class: dns.ClassINET}, A: net.ParseIP(ip)}}
		}
		_ = w.WriteMsg(resp)
	})}
	go srv.ActivateAndServe()
	t.Cleanup(func() { srv.Shutdown(); pc.Close() })
	return "udp://" + pc.LocalAddr().String()
}

func TestOrdinaryDNSSnapshot(t *testing.T) {
	h := httptest.NewServer(http.NotFoundHandler())
	defer h.Close()
	c := &config.Config{Panel: config.PanelConfig{URL: h.URL, NodeID: 1, NodeType: "shadowsocks", Token: "fixture"}}
	dir := t.TempDir()
	path := filepath.Join(dir, "custom.json")
	c.Kernel = config.KernelConfig{Type: "singbox", ConfigDir: dir, CustomConfig: path, LogLevel: "error"}
	write := func(s string) {
		if err := os.WriteFile(path, []byte(s), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(fmt.Sprintf(`{"dns":{"servers":[{"tag":"base","address":%q},{"tag":"split","address":%q}],"rules":[{"domain_suffix":["demo.test"],"server":"split"}],"strategy":"ipv4_only"}}`, fixtureDNS(t, "192.0.2.1"), fixtureDNS(t, "192.0.2.2")))
	s := New(c.Kernel)
	s.AttachShared(c, nil)
	if s.shared == nil {
		t.Fatal("DNS-only snapshot denied")
	}
	write(`{"route":{"final":"unapproved"}}`)
	other := New(c.Kernel)
	other.AttachShared(c, nil)
	if other.shared != nil {
		t.Fatal("new service accepted mixed configuration")
	}
	// A new non-eligible service still uses the normal custom merger.
	panel := &model.NodeSpec{Protocol: "socks", Routes: []model.RouteRule{{Action: "dns", ActionValue: "192.0.2.10", Match: []string{"domain:extra.test"}}}}
	if other.buildConfig(panel, nil, kernel.TLSCert{})["route"].(M)["final"] != "unapproved" {
		t.Fatal("ordinary custom route lost")
	}
	for range 2 {
		dnsConfig := s.buildConfig(panel, nil, kernel.TLSCert{})["dns"].(M)
		if count := len(dnsConfig["servers"].([]M)); count != 4 {
			t.Fatalf("panel DNS merge changed snapshot: %d servers", count)
		}
	}
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	n := &model.NodeSpec{Protocol: "shadowsocks", Cipher: "2022-blake3-aes-128-gcm", ServerKey: "MDEyMzQ1Njc4OWFiY2RlZg==", ServerPort: ln.Addr().(*net.TCPAddr).Port}
	ln.Close()
	users := []model.UserSpec{{ID: 1, UUID: "d00b2e00-4444-4111-8888-000000000001"}}
	if err := s.Start(n, users, kernel.TLSCert{}); err != nil {
		t.Fatalf("start reread replaced file: %v", err)
	}
	defer s.Stop()
	check := func() {
		router := service.FromContext[adapter.DNSRouter](s.ctx)
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		for host, want := range map[string]string{"other.test": "192.0.2.1", "sub.demo.test": "192.0.2.2"} {
			ips, err := router.Lookup(ctx, host, adapter.DNSQueryOptions{DisableCache: true})
			if err != nil || len(ips) != 1 || ips[0].String() != want {
				t.Fatalf("DNS %s: got %v %v want %s", host, ips, err, want)
			}
		}
	}
	check()
	write(`{"dns":{"strategy":"not-a-strategy"}}`)
	users = append(users, model.UserSpec{ID: 2, UUID: "d00b2e00-4444-4111-8888-000000000002"})
	if _, _, err := s.UpdateUsers(users); err != nil {
		t.Fatal(err)
	}
	if err := s.Reload(n, users, kernel.TLSCert{}); err != nil {
		t.Fatal(err)
	}
	check()
}
