package dedicated

import (
	"bufio"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"
)

func TestProbeHTTPAuthRefusal(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	_ = a.SetDeadline(time.Now().Add(time.Second))
	go func() {
		_, _ = http.ReadRequest(bufio.NewReader(b))
		_, _ = b.Write([]byte("HTTP/1.1 407 Proxy Authentication Required\r\nContent-Length: 0\r\n\r\n"))
	}()
	_, err := handshake(a, binding{Protocol: "http"}, M.ParseSocksaddr("11.23.45.67:443"))
	if err == nil || err == rejected {
		t.Fatal("no distinct auth refusal")
	}
}

func TestProbePrivateRejectedWhileServiceRuns(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	result := make(chan string, 1)
	running := make(chan struct{})
	grant := strings.Repeat("1", 32)
	lease := strings.Repeat("2", 32)
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req map[string]any
		if json.NewDecoder(r.Body).Decode(&req) != nil {
			t.Error("bad payload")
			return
		}
		out := map[string]any{"version": 1}
		switch r.URL.Path {
		case "/api/v1/dedicated-exit/machine/report":
			out = map[string]any{"version": 1, "nonce": req["nonce"], "state": "authorized", "mode": "v4", "grant": grant, "gateway_id": 8, "probe_pending": true}
		case "/api/v1/dedicated-exit/machine/probe":
			if req["node_id"] != float64(8) || req["grant"] != grant || req["gateway_id"] != float64(8) {
				t.Error("bad authority")
				return
			}
			if req["op"] == "pull" {
				out = map[string]any{"version": 1, "nonce": req["nonce"], "lease": lease, "expires": time.Now().Unix() + 12, "profile": map[string]any{"protocol": "http", "host": "127.0.0.1", "port": 80, "username": "", "password": ""}}
			} else {
				if req["op"] != "finish" || req["lease"] != lease || req["observed_ip"] != nil {
					t.Error("unexpected receipt")
				}
				result <- req["status"].(string)
			}
		default:
			t.Error("unexpected route")
		}
		_ = json.NewEncoder(w).Encode(out)
	}))
	defer srv.Close()
	saved := usageClient
	usageClient = srv.Client()
	defer func() { usageClient = saved }()
	m := Machine{base: srv.URL, mid: 108, node: 8, proto: "shadowsocks", role: "fixed", token: strings.Repeat("x", 32), dir: t.TempDir() + "/device-test"}
	done := make(chan struct{})
	go func() {
		defer close(done)
		m.supervise(ctx, 24008, func(child context.Context, d decision, key string) { close(running); <-child.Done() })
	}()
	defer func() { cancel(); <-done }()
	select {
	case <-running:
	case <-ctx.Done():
		t.Fatal("normal service never started")
	}
	select {
	case status := <-result:
		if status != "blocked" {
			t.Error("private address not blocked")
		}
	case <-ctx.Done():
		t.Error("no bounded probe receipt while authorized")
	}
}

func TestProbePendingDoesNotBreakConsent(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req map[string]any
		if json.NewDecoder(r.Body).Decode(&req) != nil {
			t.Error("bad report")
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"version": 1, "nonce": req["nonce"], "state": "authorized", "mode": "v4", "grant": strings.Repeat("1", 32), "gateway_id": 8, "probe_pending": true})
	}))
	defer srv.Close()
	m := Machine{base: srv.URL, mid: 108, node: 8, proto: "shadowsocks", role: "fixed", token: strings.Repeat("x", 32)}
	if _, err := m.report(context.Background(), 24008, strings.Repeat("a", 64)); err != nil {
		t.Fatal("pending manual test interrupted authorized report")
	}
}

func TestProbeCapabilityLegacyResponse(t *testing.T) {
	received := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received <- r.Header.Get("X-Dedicated-Probe")
		var req map[string]any
		if json.NewDecoder(r.Body).Decode(&req) != nil || len(req) != 10 {
			t.Error("changed legacy report")
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"version": 1, "nonce": req["nonce"], "state": "authorized", "mode": "v4", "grant": strings.Repeat("1", 32), "gateway_id": 8})
	}))
	defer srv.Close()
	m := Machine{base: srv.URL, mid: 108, node: 8, proto: "shadowsocks", role: "fixed", token: strings.Repeat("x", 32)}
	if _, err := m.report(context.Background(), 24008, strings.Repeat("a", 64)); err != nil {
		t.Fatal("old response must remain accepted")
	}
	if <-received != "v1" {
		t.Fatal("no inventory probe capability on report")
	}
}

func TestProbeAddressPolicy(t *testing.T) {
	for _, s := range []string{"127.0.0.1", "0.0.0.0", "10.0.0.1", "172.20.0.1", "192.168.0.1", "169.254.169.254", "100.100.100.200", "168.63.129.16", "224.0.0.1", "198.18.0.1", "192.0.2.19", "::", "::1", "fd00::1", "fe80::1%lo", "::ffff:127.0.0.1", "::ffff:11.23.45.67", "2002:7f00:1::1", "2001:db8::1", "64:ff9b::a00:1", "3fff::1"} {
		if ip, err := pinnedPublic(context.Background(), s); err != blockedAddress || ip.IsValid() {
			t.Errorf("nonpublic address was accepted: %s", s)
		}
	}
	for _, s := range []string{"11.23.45.67", "2606:4700::1111"} {
		if ip, err := pinnedPublic(context.Background(), s); err != nil || ip.String() != s {
			t.Error("public address rejected")
		}
	}
}

func TestProbeSlotLimitsAndCancellation(t *testing.T) {
	arrived := make(chan struct{}, 8)
	release := make(chan struct{})
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		arrived <- struct{}{}
		<-release
		w.WriteHeader(409)
	}))
	defer srv.Close()
	saved := usageClient
	usageClient = srv.Client()
	defer func() { usageClient = saved }()
	ctx, cancel := context.WithCancel(context.Background())
	m := Machine{base: srv.URL, node: 8, mid: 108, role: "fixed"}
	d := decision{ProbePending: true, Gateway: 8}
	var workers [5]healthWorker
	defer func() {
		cancel()
		close(release)
		for i := range workers {
			workers[i].wg.Wait()
		}
	}()
	if cap(probeSlots) != 4 || len(probeSlots) != 0 {
		t.Fatal("incorrect global budget")
	}
	for i := range workers {
		w := &workers[i]
		w.running = make(chan struct{}, 1)
		w.offer(ctx, &m, d, "synthetic")
		w.offer(ctx, &m, d, "synthetic")
		want := 1
		if i == 4 {
			want = 0
		}
		if len(w.running) != want {
			t.Fatal("wrong per-role/overall capacity")
		}
	}
	deadline := time.After(3 * time.Second)
	for i := 0; i < 4; i++ {
		select {
		case <-arrived:
		case <-deadline:
			t.Fatal("missing authorized worker")
		}
	}
	cancel()
	for i := range workers {
		workers[i].wg.Wait()
		workers[i].offer(ctx, &m, d, "synthetic")
	}
	if len(probeSlots) != 0 || len(arrived) != 0 {
		t.Fatal("unreleased slot or cancelled role re-used")
	}
}

func TestProbeExpiredOrMalformedOffer(t *testing.T) {
	var calls atomic.Int32
	nonce := strings.Repeat("a", 32)
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var in map[string]any
		if json.NewDecoder(r.Body).Decode(&in) != nil || in["op"] != "pull" {
			t.Error("unexpected receipt for unusable offer")
			return
		}
		out := map[string]any{"version": 1, "nonce": nonce, "lease": strings.Repeat("b", 32), "expires": time.Now().Unix() + 12, "profile": map[string]any{"protocol": "http", "host": "127.0.0.1", "port": 80}}
		switch calls.Add(1) {
		case 1:
			out["expires"] = time.Now().Unix() - 1
		case 2:
			out["expires"] = time.Now().Unix() + 100
		case 3:
			out["nonce"] = "other"
		case 4:
			out["target"] = "invalid.test"
		case 5:
			out["lease"] = ""
		}
		_ = json.NewEncoder(w).Encode(out)
	}))
	defer srv.Close()
	saved := usageClient
	usageClient = srv.Client()
	defer func() { usageClient = saved }()
	m := Machine{base: srv.URL, node: 8, mid: 108, role: "fixed"}
	for i := 0; i < 5; i++ {
		m.checkInventory(context.Background(), decision{Gateway: 8, Nonce: nonce}, "synthetic")
	}
	if calls.Load() != 5 {
		t.Fatal("expected five distinct offers")
	}
}
