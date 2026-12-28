//go:build nodebench

// Run only in a network namespace with no non-loopback interfaces.
package kernel_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/kernel/singbox"
	"github.com/cedar2025/xboard-node/internal/kernel/xray"
	"github.com/cedar2025/xboard-node/internal/limiter"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/google/uuid"
	"io"
	"net"
	"os"
	"runtime"
	"sync"
	"testing"
	"time"
)

const id = "ae7035ed-b493-4773-9777-5b679c630d89"

func isolated(t *testing.T) {
	ifs, err := net.Interfaces()
	if err != nil || len(ifs) != 1 || ifs[0].Flags&net.FlagLoopback == 0 {
		t.Fatal("requires isolated loopback namespace")
	}
}

type lab struct {
	k    kernel.Kernel
	addr string
	port int
	udp  bool
}

func newLab(t *testing.T, kind string, udp bool, capMbps int) *lab {
	return configuredLab(t, kind, udp, capMbps, nil)
}
func configuredLab(t *testing.T, kind string, udp bool, capMbps int, setup func(*model.NodeSpec) kernel.TLSCert) *lab {
	t.Helper()
	isolated(t)
	var port int
	if udp {
		l, err := net.ListenPacket("udp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { l.Close() })
		port = l.LocalAddr().(*net.UDPAddr).Port
		go func() {
			p := make([]byte, 4096)
			for {
				n, a, e := l.ReadFrom(p)
				if e != nil {
					return
				}
				l.WriteTo(p[:n], a)
			}
		}()
	} else {
		l, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { l.Close() })
		port = l.Addr().(*net.TCPAddr).Port
		go func() {
			for {
				c, e := l.Accept()
				if e != nil {
					return
				}
				go func() { defer c.Close(); io.Copy(c, c) }()
			}
		}()
	}
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	n := &model.NodeSpec{Protocol: "vless", Network: "tcp", ListenIP: "127.0.0.1", ServerPort: ln.Addr().(*net.TCPAddr).Port}
	addr := ln.Addr().String()
	ln.Close()
	cfg := config.KernelConfig{Type: kind, LogLevel: "error", ConfigDir: t.TempDir()}
	var k kernel.Kernel
	if kind == "xray" {
		cfg.CustomRoute = []map[string]any{{"type": "field", "ip": []string{"127.0.0.1/32"}, "port": port, "outboundTag": "direct"}}
		k = xray.New(cfg)
	} else {
		cfg.CustomRoute = []map[string]any{{"ip_cidr": []string{"127.0.0.1/32"}, "port": port, "outbound": "direct"}}
		k = singbox.New(cfg)
	}
	users := []model.UserSpec{{ID: 101, UUID: id, SpeedLimit: capMbps}}
	lim := limiter.New()
	lim.UpdateUsers(users)
	st := limiter.NewSpeedTracker(lim)
	st.UpdateBuckets()
	k.SetSpeedLimitFunc(st.GetLimiter)
	var tc kernel.TLSCert
	if setup != nil {
		tc = setup(n)
	}
	if err = k.Start(n, users, tc); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(k.Stop)
	return &lab{k, addr, port, udp}
}
func (l *lab) dial() (net.Conn, error) {
	c, e := net.DialTimeout("tcp4", l.addr, 5*time.Second)
	if e != nil {
		return nil, e
	}
	c.SetDeadline(time.Now().Add(30 * time.Second))
	u := uuid.MustParse(id)
	h := append([]byte{0}, u[:]...)
	cmd := byte(1)
	if l.udp {
		cmd = 2
	}
	h = append(h, 0, cmd, byte(l.port>>8), byte(l.port), 1, 127, 0, 0, 1)
	if l.udp {
		h = append(h, 0, 1)
	}
	h = append(h, 42)
	if _, e = c.Write(h); e == nil {
		want := []byte{0, 0, 42}
		if l.udp {
			want = []byte{0, 0, 0, 1, 42}
		}
		b := make([]byte, len(want))
		if _, e = io.ReadFull(c, b); e == nil && !bytes.Equal(want, b) {
			e = fmt.Errorf("bad handshake")
		}
	}
	if e != nil {
		c.Close()
		return nil, e
	}
	return c, nil
}
func (l *lab) send(c net.Conn, n, size int) error {
	p := bytes.Repeat([]byte{77}, size)
	if l.udp {
		p = binary.BigEndian.AppendUint16(nil, uint16(size))
		p = append(p, bytes.Repeat([]byte{77}, size)...)
	}
	got := make([]byte, len(p))
	c.SetDeadline(time.Now().Add(30 * time.Second))
	for i := 0; i < n; i++ {
		p[len(p)-1] = byte(i)
		if _, e := c.Write(p); e != nil {
			return e
		}
		if _, e := io.ReadFull(c, got); e != nil {
			return e
		}
		if !bytes.Equal(p, got) {
			return fmt.Errorf("payload mismatch")
		}
	}
	return nil
}
func (l *lab) usage(t *testing.T) [2]int64 {
	m, _, _, err := l.k.GetUserTraffic(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return m[101]
}
func TestTransfer(t *testing.T) {
	for _, kind := range []string{"singbox", "xray"} {
		for _, mode := range []string{"tcp", "udp", "limit"} {
			t.Run(kind+"/"+mode, func(t *testing.T) {
				capMbps, n, size := 0, 512, 32768
				if mode == "udp" {
					n, size = 1000, 1200
				}
				if mode == "limit" {
					capMbps, n, size = 8, 192, 16384
				}
				l := newLab(t, kind, mode == "udp", capMbps)
				c, err := l.dial()
				if err != nil {
					t.Fatal(err)
				}
				defer c.Close()
				if capMbps > 0 {
					if err = l.send(c, 64, 16384); err != nil {
						t.Fatal(err)
					}
				}
				time.Sleep(40 * time.Millisecond)
				before := l.usage(t)
				start := time.Now()
				if err = l.send(c, n, size); err != nil {
					t.Fatal(err)
				}
				d := time.Since(start).Seconds()
				time.Sleep(60 * time.Millisecond)
				after := l.usage(t)
				up, down := after[0]-before[0], after[1]-before[1]
				s := int64(n * size)
				mbps := float64(s) * 16 / d / 1e6
				t.Logf("payload=%d up=%d down=%d aggregate_Mbps=%.2f elapsed=%.3f", s, up, down, mbps, d)
				if up != s || down != s {
					t.Errorf("payload accounting differs")
				}
				if capMbps > 0 && (mbps < 7.2 || mbps > 8.8) {
					t.Error("aggregate cap out of range")
				}
			})
		}
	}
}
func TestCapacity(t *testing.T) {
	for _, kind := range []string{"singbox", "xray"} {
		t.Run(kind, func(t *testing.T) {
			l := newLab(t, kind, false, 0)
			var all []net.Conn
			defer func() {
				for _, c := range all {
					if c != nil {
						c.Close()
					}
				}
			}()
			for _, count := range []int{100, 500, 1000, 5000, 10000} {
				if count > 500 && os.Getenv("NODEBENCH_LARGE") != "yes" {
					break
				}
				start := len(all)
				all = append(all, make([]net.Conn, count-start)...)
				var wg sync.WaitGroup
				sem := make(chan struct{}, 32)
				errs := make(chan error, count)
				for i := start; i < count; i++ {
					sem <- struct{}{}
					wg.Go(func() {
						defer func() { <-sem }()
						c, err := l.dial()
						if err != nil {
							errs <- err
							return
						}
						all[i] = c
					})
				}
				wg.Wait()
				if len(errs) > 0 {
					t.Fatalf("count=%d failed=%d first=%v", count, len(errs), <-errs)
				}
				for _, c := range all {
					if err := l.send(c, 1, 32); err != nil {
						t.Fatal(err)
					}
				}
				var m runtime.MemStats
				runtime.ReadMemStats(&m)
				t.Logf("verified=%d heapMiB=%d goroutines=%d", count, m.HeapAlloc>>20, runtime.NumGoroutine())
			}
		})
	}
}

// Keep a TCP stream alive across repeated hot changes, also exercise new
// sessions. Long runs are opt-in, always bounded and loopback only.
func TestSoak(t *testing.T) {
	duration, err := time.ParseDuration(os.Getenv("NODEBENCH_SOAK"))
	if err != nil || duration <= 0 || duration > 72*time.Hour {
		t.Skip("set NODEBENCH_SOAK (up to 72h)")
	}
	for _, kind := range []string{"singbox", "xray"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			l := newLab(t, kind, false, 0)
			c, err := l.dial()
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			start := time.Now()
			last := start.Add(-time.Hour)
			var n int64
			extra := []model.UserSpec{{ID: 102, UUID: "dd781ef2-4444-4111-8888-000000000002"}}
			for time.Since(start) < duration {
				if n%6 == 0 {
					if added, err := l.k.AddUsers(extra); err != nil || added != 1 {
						t.Fatalf("hot add %d %v", added, err)
					}
					fresh, err := l.dial()
					if err != nil {
						t.Fatal(err)
					}
					fresh.Close()
					if removed, err := l.k.RemoveUsers(extra); err != nil || removed != 1 {
						t.Fatalf("hot remove %d %v", removed, err)
					}
				}
				if err := l.send(c, 1, 4096); err != nil {
					t.Fatal(err)
				}
				n++
				if time.Since(last) >= 15*time.Minute || time.Since(start)+5*time.Second >= duration {
					time.Sleep(100 * time.Millisecond)
					got := l.usage(t)
					want := int64(1) + 4096*n + (n+5)/6
					if got != [2]int64{want, want} {
						t.Fatalf("accounting at %d: got %v want %d", n, got, want)
					}
					var ms runtime.MemStats
					runtime.ReadMemStats(&ms)
					fds, _ := os.ReadDir("/proc/self/fd")
					t.Logf("elapsed=%s cycles=%d bytesPerDir=%d heap=%d goroutines=%d fds=%d", time.Since(start).Round(time.Second), n, want, ms.HeapAlloc, runtime.NumGoroutine(), len(fds))
					last = time.Now()
				}
				time.Sleep(5 * time.Second)
			}
		})
	}
}
