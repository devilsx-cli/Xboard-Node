package singbox

import (
	"context"
	"fmt"
	"github.com/cedar2025/xboard-node/internal/cert"
	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing/service"
	"net"
	"testing"
)

func hotFixture(t testing.TB, proto string, count int) (*SingBox, []model.UserSpec) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	users := make([]model.UserSpec, count)
	for i := range users {
		users[i] = model.UserSpec{ID: i + 1, UUID: fmt.Sprintf("%08x-1111-4444-8888-000000000001", i+1)}
	}
	s := New(config.KernelConfig{Type: "singbox", LogLevel: "error"})
	nc := &model.NodeSpec{Protocol: proto, ServerPort: port, Cipher: "2022-blake3-aes-128-gcm", ServerKey: "YWJjZGVmZ2hpamtsbW5vcA=="}
	var tc kernel.TLSCert
	if proto == "anytls" {
		cm := cert.NewManager(config.CertConfig{CertMode: "self", Domain: "example.test", CertDir: t.TempDir()})
		if err := cm.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		tc = cm.TLSCert()
	}
	if err = s.Start(nc, users, tc); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Stop)
	return s, users
}
func TestHotUsersNoUnrelatedReparse(t *testing.T) {
	for _, proto := range []string{"vless", "shadowsocks", "anytls"} {
		t.Run(proto, func(t *testing.T) {
			s, _ := hotFixture(t, proto, 2)
			im := service.FromContext[adapter.InboundManager](s.ctx)
			before, _ := im.Get(proto + "-in")
			// Non-serializable sentinel catches attempts to marshal unrelated outbound settings.
			s.cfg.CustomOutbound = []map[string]any{{"tag": "unused", "sentinel": make(chan int)}}
			extra := []model.UserSpec{{ID: 99, UUID: "ffffffff-1111-4444-8888-000000000001"}}
			if n, err := s.AddUsers(extra); err != nil || n != 1 {
				t.Fatalf("add %d: %v", n, err)
			}
			if n, err := s.RemoveUsers(extra); err != nil || n != 1 {
				t.Fatalf("remove %d: %v", n, err)
			}
			after, _ := im.Get(proto + "-in")
			if before == nil || before != after {
				t.Fatal("recreated listener")
			}
		})
	}
}
func BenchmarkHotUsers(b *testing.B) {
	for _, proto := range []string{"vless", "shadowsocks", "anytls"} {
		b.Run(proto, func(b *testing.B) {
			s, users := hotFixture(b, proto, 10000)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				s.mu.Lock()
				err := s.reloadInboundsLocked(users)
				s.mu.Unlock()
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
