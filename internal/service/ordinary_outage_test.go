//go:build linux && nodebench

package service

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/panel"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
)

// This fixture models an idempotent v2 server, not a guarantee about a remote
// deployment. All credentials are generated locally inside a loopback netns.
type outagePanel struct {
	mu                                                   sync.Mutex
	t                                                    *testing.T
	port                                                 int
	down, restored                                       bool
	ws                                                   *websocket.Conn
	upgrades, wsFails, restFails, reportFails, refreshed int
	users                                                []panel.User
	frozen, lost                                         usageBatch
	retried                                              bool
	accepted                                             map[string]usageBatch
}

func sameBatch(a, b usageBatch) bool {
	return a.ID == b.ID && a.Confirmed == b.Confirmed && maps.Equal(a.Traffic, b.Traffic)
}
func (p *outagePanel) report(w http.ResponseWriter, r *http.Request) {
	var b usageBatch
	if err := json.NewDecoder(r.Body).Decode(&b); err != nil {
		p.t.Error(err)
		w.WriteHeader(400)
		return
	}
	if len(b.Traffic) > 0 && b.ID == "" {
		p.t.Error("unkeyed panel report")
	}
	if p.down {
		if b.ID != "" {
			if p.frozen.ID == "" {
				p.frozen = b
			}
			if !sameBatch(p.frozen, b) {
				p.t.Error("mutated unacknowledged batch")
			}
			p.reportFails++
		}
		w.WriteHeader(503)
		return
	}
	if b.ID != "" {
		if prev, ok := p.accepted[b.ID]; ok {
			if !sameBatch(prev, b) || b.ID != p.lost.ID {
				p.t.Error("unexpected replay")
			}
			p.retried = true
		} else {
			p.accepted[b.ID] = b
			if p.restored && p.lost.ID == "" {
				if !sameBatch(p.frozen, b) {
					p.t.Error("restart changed pending identity or traffic")
				}
				p.lost = b
				w.WriteHeader(504)
				return // accepted by fixture; ACK lost in gateway
			}
		}
	}
	w.WriteHeader(204)
}
func (p *outagePanel) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	if r.URL.Path == "/ws" && !p.down {
		up := websocket.Upgrader{}
		c, e := up.Upgrade(w, r, nil)
		if e != nil {
			p.mu.Unlock()
			return
		}
		if e = c.WriteJSON(map[string]any{"event": "auth.success"}); e != nil {
			c.Close()
			p.mu.Unlock()
			return
		}
		p.ws = c
		p.upgrades++
		p.mu.Unlock()
		defer c.Close()
		for {
			if _, _, e = c.ReadMessage(); e != nil {
				return
			}
		}
	}
	defer p.mu.Unlock()
	if r.URL.Path == "/api/v2/server/report" {
		p.report(w, r)
		return
	}
	if p.down {
		switch r.URL.Path {
		case "/ws":
			p.wsFails++
		case "/api/v1/server/UniProxy/user":
			p.restFails++
		}
		w.WriteHeader(503)
		return
	}
	switch r.URL.Path {
	case "/api/v2/server/handshake":
		json.NewEncoder(w).Encode(map[string]any{"websocket": map[string]any{"enabled": true, "ws_url": "ws://" + r.Host + "/ws"}})
	case "/api/v1/server/UniProxy/config":
		json.NewEncoder(w).Encode(panel.NodeConfig{Protocol: "vless", NodeID: 7, ListenIP: "127.0.0.1", Network: "tcp", ServerPort: p.port})
	case "/api/v1/server/UniProxy/user":
		if p.restored {
			p.refreshed++
		}
		json.NewEncoder(w).Encode(panel.UsersResponse{Users: p.users})
	default:
		p.t.Errorf("unexpected panel endpoint: %s", r.URL.Path)
		w.WriteHeader(404)
	}
}

func (p *outagePanel) wait(timeout time.Duration, name string, ok func() bool) {
	p.t.Helper()
	end := time.Now().Add(timeout)
	for time.Now().Before(end) {
		p.mu.Lock()
		ready := ok()
		p.mu.Unlock()
		if ready {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	p.t.Fatal("timed out: " + name)
}

type echoProbe struct {
	t       *testing.T
	kind    string
	addr    string
	target  int
	main    string
	payload int64
}

func (e *echoProbe) dial(id, src string) (net.Conn, error) {
	d := net.Dialer{Timeout: time.Second, LocalAddr: &net.TCPAddr{IP: net.ParseIP(src)}}
	c, err := d.Dial("tcp4", e.addr)
	if err != nil {
		return nil, err
	}
	c.SetDeadline(time.Now().Add(time.Second))
	key := uuid.MustParse(id)
	h := append([]byte{0}, key[:]...)
	h = append(h, 0, 1, byte(e.target>>8), byte(e.target), 1, 127, 0, 0, 1, 42)
	if _, err = c.Write(h); err == nil {
		var b [3]byte
		_, err = io.ReadFull(c, b[:])
		if err == nil && b != [3]byte{0, 0, 42} {
			err = fmt.Errorf("bad handshake echo")
		}
	}
	if err != nil {
		c.Close()
		return nil, err
	}
	if id == e.main {
		e.payload++
	}
	return c, nil
}
func (e *echoProbe) connect(id string) net.Conn {
	e.t.Helper()
	c, err := e.dial(id, "127.0.0.1")
	if err != nil {
		e.t.Fatal("authorized client:", err)
	}
	return c
}
func (e *echoProbe) reject(id, src string) {
	e.t.Helper()
	c, err := e.dial(id, src)
	if err == nil {
		c.Close()
		e.t.Fatal("invalid or over-limit connection admitted")
	}
}
func (e *echoProbe) send(c net.Conn, rounds int) {
	e.t.Helper()
	c.SetDeadline(time.Now().Add(8 * time.Second))
	b := bytes.Repeat([]byte{19}, 16384)
	read := make([]byte, len(b))
	for i := 0; i < rounds; i++ {
		b[0] = byte(i)
		if _, err := c.Write(b); err != nil {
			e.t.Fatal(err)
		}
		if _, err := io.ReadFull(c, read); err != nil || !bytes.Equal(read, b) {
			e.t.Fatal("echo payload mismatch", err)
		}
		e.payload += int64(len(b))
	}
}
func (e *echoProbe) speed(c net.Conn) {
	e.t.Helper()
	e.send(c, 36)
	before := e.payload
	start := time.Now()
	e.send(c, 48)
	mbps := float64(e.payload-before) * 16 / time.Since(start).Seconds() / 1e6
	e.t.Logf("LIMIT kernel=%s cap=8 Mbps measured_up_plus_down=%.3f Mbps", e.kind, mbps)
	if mbps < 7.2 || mbps > 8.8 {
		e.t.Fatal("aggregate cap outside tolerance")
	}
}
func launchOrdinary(t *testing.T, c config.Config) (*Service, func()) {
	t.Helper()
	s := New(&c)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			if err := <-done; err != nil {
				t.Error(err)
			}
		})
	}
	t.Cleanup(stop)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if s.kernel.IsRunning() {
			return s, stop
		}
		time.Sleep(10 * time.Millisecond)
	}
	stop()
	t.Fatal("listener never started")
	return nil, nil
}
func echoTarget(t *testing.T) int {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() { defer c.Close(); io.Copy(c, c) }()
		}
	}()
	return ln.Addr().(*net.TCPAddr).Port
}

func TestOrdinaryOutage(t *testing.T) {
	if os.Getenv("NODE_OUTAGE") == "" {
		t.Skip("set NODE_OUTAGE to enable the isolated outage probe")
	}
	d, err := time.ParseDuration(os.Getenv("NODE_OUTAGE"))
	if err != nil || d <= 0 || d >= 24*time.Hour {
		t.Fatal("set 0 < NODE_OUTAGE < 24h")
	}
	if ifs, err := net.Interfaces(); err != nil || len(ifs) != 1 || ifs[0].Name != "lo" || ifs[0].Flags&net.FlagLoopback == 0 {
		t.Fatal("private loopback netns required")
	}
	for _, kind := range []string{"singbox", "xray"} {
		t.Run(kind, func(t *testing.T) { t.Parallel(); ordinaryOutage(t, kind, d) })
	}
}
func ordinaryOutage(t *testing.T, kind string, d time.Duration) {
	users := []panel.User{{ID: 12, UUID: uuid.NewString(), SpeedLimit: 8, DeviceLimit: 1}, {ID: 13, UUID: uuid.NewString(), DeviceLimit: 1}, {ID: 14, UUID: uuid.NewString()}}
	primary, secondary, revoked, unknown := users[0].UUID, users[1].UUID, users[2].UUID, uuid.NewString()
	e := &echoProbe{t: t, kind: kind, target: echoTarget(t), main: primary}
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	e.addr = ln.Addr().String()
	p := &outagePanel{t: t, port: ln.Addr().(*net.TCPAddr).Port, users: users, accepted: make(map[string]usageBatch)}
	srv := httptest.NewServer(p)
	t.Cleanup(srv.Close)
	ln.Close()
	c := protectedFixture(t, srv.URL)
	c.Kernel.Type = kind
	if kind == "xray" {
		c.Kernel.CustomRoute = []map[string]any{{"type": "field", "ip": []string{"127.0.0.1/32"}, "port": e.target, "outboundTag": "direct"}}
	} else {
		c.Kernel.CustomRoute = []map[string]any{{"ip_cidr": []string{"127.0.0.1/32"}, "port": e.target, "outbound": "direct"}}
	}
	s, stop := launchOrdinary(t, c)
	p.wait(4*time.Second, "real WS auth", func() bool { return p.ws != nil })
	long := e.connect(primary)
	defer long.Close()
	previous := e.connect(revoked)
	defer previous.Close()
	p.mu.Lock()
	p.users = users[:2]
	ws := p.ws
	p.mu.Unlock()
	if err = ws.WriteJSON(map[string]any{"event": "sync.user.delta", "timestamp": time.Now().Unix(), "data": map[string]any{"node_id": 7, "action": "remove", "users": []map[string]int{{"id": 14}}}}); err != nil {
		t.Fatal(err)
	}
	assertClosed(t, previous)
	e.reject(revoked, "127.0.0.1")
	e.reject(unknown, "127.0.0.1")
	e.send(long, 1)
	p.mu.Lock()
	p.down = true
	p.ws.Close()
	p.mu.Unlock()
	p.wait(6*time.Second, "both WS and REST have failed", func() bool { return p.restFails > 0 && p.wsFails > 0 })
	start := time.Now()
	t.Logf("OUTAGE_START kernel=%s utc=%s requested=%s (observed WS+REST 503)", kind, start.UTC().Format(time.RFC3339Nano), d)
	e.speed(long)
	period := min(30*time.Second, max(500*time.Millisecond, d/4))
	nextLimit := start.Add(5 * time.Minute)
	var secondaryBytes int64
	for i := 1; ; i++ {
		if !time.Now().Before(nextLimit) {
			e.speed(long)
			nextLimit = time.Now().Add(5 * time.Minute)
		}
		e.send(long, 1)
		re := e.connect(primary)
		e.send(re, 1)
		re.Close()
		aux := e.connect(secondary)
		secondaryBytes++
		e.reject(secondary, "127.0.0.2")
		aux.Close()
		e.reject(revoked, "127.0.0.1")
		e.reject(unknown, "127.0.0.1")
		p.mu.Lock()
		w, r, f := p.wsFails, p.restFails, p.reportFails
		stillDown := p.down && p.upgrades == 1
		p.mu.Unlock()
		if !stillDown {
			t.Fatal("unexpected control-plane recovery")
		}
		t.Logf("OUTAGE_TICK kernel=%s elapsed=%s pass=%d ws503=%d rest503=%d report503=%d old+new=ok device+revoked+unknown=denied payload_each_way=%d", kind, time.Since(start), i, w, r, f, e.payload)
		if time.Since(start) >= d {
			break
		}
		time.Sleep(min(period, time.Until(start.Add(d))))
	}
	p.wait(12*time.Second, "durable pending report", func() bool { return p.reportFails > 0 })
	long.Close()
	stop()
	t.Logf("CONTINUOUS_CONNECTION_DONE kernel=%s duration=%s restarting service while offline", kind, time.Since(start))
	s, stop = launchOrdinary(t, c)
	after := e.connect(primary)
	defer after.Close()
	e.speed(after)
	e.reject(revoked, "127.0.0.1")
	other := e.connect(secondary)
	secondaryBytes++
	defer other.Close()
	e.reject(secondary, "127.0.0.2")
	p.mu.Lock()
	p.users = users[:1]
	p.restored = true
	p.down = false
	p.mu.Unlock()
	t.Logf("OUTAGE_END kernel=%s utc=%s dual_failure=%s", kind, time.Now().UTC().Format(time.RFC3339Nano), time.Since(start))
	p.wait(12*time.Second, "WS reconnect and fresh REST roster", func() bool {
		_, ok := s.limiter.GetDeviceLimitByUUID(secondary)
		return p.upgrades >= 2 && p.refreshed > 0 && !ok
	})
	assertClosed(t, other)
	e.reject(secondary, "127.0.0.1")
	e.send(after, 1)
	e.connect(primary).Close()
	after.Close()
	p.wait(32*time.Second, "lost ACK and identical retransmission", func() bool { return p.retried })
	stop()
	p.mu.Lock()
	defer p.mu.Unlock()
	var total, secondaryUsage, revokedUsage [2]int64
	var confirmed bool
	for _, batch := range p.accepted {
		for dir := range 2 {
			secondaryUsage[dir] += batch.Traffic[13][dir]
			revokedUsage[dir] += batch.Traffic[14][dir]
		}
		d := batch.Traffic[12]
		total[0] += d[0]
		total[1] += d[1]
		if batch.Confirmed == p.lost.ID {
			confirmed = true
		}
	}
	t.Logf("RECOVERY kernel=%s accepted_batches=%d same_id_retry=%v confirmed=%v primary_payload_each_way=%d billed=%v", kind, len(p.accepted), p.retried, confirmed, e.payload, total)
	t.Logf("REVOKED_USAGE kernel=%s secondary=%v expected_each_way=%d hot_removed=%v expected_each_way=1", kind, secondaryUsage, secondaryBytes, revokedUsage)
	if secondaryUsage != [2]int64{secondaryBytes, secondaryBytes} || revokedUsage != [2]int64{1, 1} {
		t.Error("revoked user usage lost or repeated")
	}
	if total != [2]int64{e.payload, e.payload} || !confirmed {
		t.Fatal("usage lost, duplicated or unconfirmed")
	}
}

func assertClosed(t *testing.T, c net.Conn) {
	t.Helper()
	c.SetReadDeadline(time.Now().Add(3 * time.Second))
	var b [1]byte
	_, err := c.Read(b[:])
	if err == nil || os.IsTimeout(err) {
		t.Fatal("revocation did not terminate live connection")
	}
}
