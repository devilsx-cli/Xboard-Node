//go:build nodebench

package kernel_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"fmt"
	at "github.com/anytls/sing-anytls"
	"github.com/cedar2025/xboard-node/internal/cert"
	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/cedar2025/xboard-node/internal/tracker"
	ss "github.com/sagernet/sing-shadowsocks/shadowaead_2022"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	"net"
	"os"
	"runtime"
	"testing"
	"time"
)

func TestProtocolStability(t *testing.T) {
	duration, e := time.ParseDuration(os.Getenv("PROTOCOL_SOAK"))
	if e != nil || duration <= 0 || duration > 8*time.Hour {
		t.Fatal("set PROTOCOL_SOAK to a duration up to 8h")
	}
	for _, tc := range []struct {
		kind string
		size int
	}{{"singbox", 0}, {"singbox", 16}, {"singbox", 32}, {"xray", 16}, {"xray", 32}} {
		name := "anytls"
		if tc.size > 0 {
			name = fmt.Sprintf("ss2022-%d", 8*tc.size)
		}
		t.Run(tc.kind+"-"+name, func(t *testing.T) {
			var certPair kernel.TLSCert
			var srvKey, cipher string
			l := configuredLab(t, tc.kind, false, 0, func(n *model.NodeSpec) kernel.TLSCert {
				if tc.size == 0 {
					n.Protocol = "anytls"
					n.ServerName = "example.test"
					n.TLSSettings = map[string]any{"alpn": []string{"h2", "http/1.1"}}
					cm := cert.NewManager(config.CertConfig{CertMode: "self", Domain: n.ServerName, CertDir: t.TempDir()})
					if e := cm.Start(t.Context()); e != nil {
						t.Fatal(e)
					}
					certPair = cm.TLSCert()
				} else {
					n.Protocol = "shadowsocks"
					cipher = fmt.Sprintf("2022-blake3-aes-%d-gcm", tc.size*8)
					srvKey = base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{51}, tc.size))
					n.Cipher = cipher
					n.ServerKey = srvKey
				}
				return certPair
			})
			dest := M.ParseSocksaddrHostPort("127.0.0.1", uint16(l.port))
			makeDial := func(uid string) func() (net.Conn, error) {
				if tc.size == 0 {
					pool := x509.NewCertPool()
					if !pool.AppendCertsFromPEM(certPair.CertPEM) {
						t.Fatal("test CA")
					}
					d := tls.Dialer{NetDialer: &net.Dialer{Timeout: 5 * time.Second}, Config: &tls.Config{RootCAs: pool, ServerName: "example.test", NextProtos: []string{"h2"}}}
					cl, e := at.NewClient(t.Context(), at.ClientConfig{Password: uid, Logger: logger.NOP(), IdleSessionCheckInterval: time.Minute, IdleSessionTimeout: time.Minute, DialOut: func(ctx context.Context) (net.Conn, error) { return d.DialContext(ctx, "tcp4", l.addr) }})
					if e != nil {
						t.Fatal(e)
					}
					t.Cleanup(func() { cl.Close() })
					return func() (net.Conn, error) { return cl.CreateProxy(t.Context(), dest) }
				}
				m, e := ss.NewWithPassword(cipher, srvKey+":"+base64.StdEncoding.EncodeToString([]byte(uid[:tc.size])), time.Now)
				if e != nil {
					t.Fatal(e)
				}
				return func() (net.Conn, error) {
					c, e := net.DialTimeout("tcp4", l.addr, 5*time.Second)
					if e != nil {
						return nil, e
					}
					c.SetDeadline(time.Now().Add(8 * time.Second))
					v, e := m.DialConn(c, dest)
					if e != nil {
						c.Close()
					}
					return v, e
				}
			}
			dial := makeDial(id)
			extra := []model.UserSpec{{ID: 102, UUID: "dd781ef2-4444-4111-8888-000000000002"}}
			other := makeDial(extra[0].UUID)
			c, e := dial()
			if e != nil {
				t.Fatal(e)
			}
			defer c.Close()
			if e = l.send(c, 1, 4096); e != nil {
				t.Fatal(e)
			}
			want := int64(4096)
			start := time.Now()
			last := start.Add(-time.Hour)
			var added int64
			account := tracker.New()
			total := map[int][2]int64{}
			for i := 0; ; i++ {
				if i%6 == 0 {
					if n, e := l.k.AddUsers(extra); e != nil || n != 1 {
						t.Fatal("add", e, n)
					}
					v, e := other()
					if e != nil {
						t.Fatal(e)
					}
					if e = l.send(v, 1, 512); e != nil {
						v.Close()
						t.Fatal("added", e)
					}
					v.Close()
					added += 512
					if n, e := l.k.RemoveUsers(extra); e != nil || n != 1 {
						t.Fatal("remove", e, n)
					}
					v, e = dial()
					if e != nil {
						t.Fatal(e)
					}
					if e = l.send(v, 1, 512); e != nil {
						v.Close()
						t.Fatal("new", e)
					}
					v.Close()
					want += 512
				}
				if e = l.send(c, 1, 4096); e != nil {
					t.Fatal("persistent", e)
				}
				want += 4096
				done := time.Since(start) >= duration
				if i == 0 || done || time.Since(last) >= 15*time.Minute {
					time.Sleep(150 * time.Millisecond)
					raw, alive, count, e := l.k.GetUserTraffic(t.Context())
					if e != nil {
						t.Fatal(e)
					}
					account.Process(raw, alive, count)
					for uid, v := range account.FlushTraffic() {
						x := total[uid]
						total[uid] = [2]int64{x[0] + v[0], x[1] + v[1]}
					}
					m := total
					if e != nil || m[101] != [2]int64{want, want} || m[102] != [2]int64{added, added} {
						t.Fatalf("bytes got %v %v want %d %d error=%v", m[101], m[102], want, added, e)
					}
					var ms runtime.MemStats
					runtime.ReadMemStats(&ms)
					fds, _ := os.ReadDir("/proc/self/fd")
					t.Logf("elapsed=%s cycles=%d main=%d secondary=%d heap=%d goroutines=%d fds=%d", time.Since(start), i+1, want, added, ms.HeapAlloc, runtime.NumGoroutine(), len(fds))
					last = time.Now()
				}
				if done {
					return
				}
				time.Sleep(min(5*time.Second, time.Until(start.Add(duration))))
			}
		})
	}
}
