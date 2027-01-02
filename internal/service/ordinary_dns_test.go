//go:build linux && nodebench && ordinary_dns_lab

package service

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	at "github.com/anytls/sing-anytls"
	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/panel"
	"github.com/google/uuid"
	stls "github.com/sagernet/sing-box/common/tls"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
)

// Run inside a private network namespace with only lo, with the documentation
// address 192.0.2.77/32 assigned to lo. Do not weaken the private-IP blocks.
func TestOrdinaryDNSMultiPanelECH(t *testing.T) {
	if ifs, err := net.Interfaces(); err != nil || len(ifs) != 1 || ifs[0].Name != "lo" {
		t.Fatal("private loopback netns required")
	}
	target, err := net.Listen("tcp4", "192.0.2.77:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { target.Close() })
	go func() {
		for {
			conn, err := target.Accept()
			if err != nil {
				return
			}
			go func() { defer conn.Close(); io.Copy(conn, conn) }()
		}
	}()
	dest := M.ParseSocksaddrHostPort("192.0.2.77", uint16(target.Addr().(*net.TCPAddr).Port))
	// The synthetic exit terminates CONNECT locally. It never dials a target.
	var exits atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "CONNECT" || r.Host != dest.String() {
			t.Error("wrong dedicated destination")
			w.WriteHeader(403)
			return
		}
		conn, rw, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		exits.Add(1)
		fmt.Fprint(conn, "HTTP/1.1 200 OK\r\n\r\n")
		io.Copy(conn, rw.Reader)
	}))
	t.Cleanup(proxy.Close)
	const dxBytes = 1024
	dxID := uuid.NewString()
	period := strings.Repeat("d", 32) + ":" + strings.Repeat("e", 32)
	var dxUp, dxDown int64
	staged := make(map[string][2]int64)
	type instance struct {
		name, tenant                    string
		code, status                    int
		cfg                             config.Config
		node                            panel.NodeConfig
		user                            panel.User
		ech                             []byte
		svc                             *Service
		stream                          net.Conn
		device, pub                     string
		proofs, configs, rosters, syncs int
		up, down                        int64
	}
	nodes := []*instance{
		{name: "A1", tenant: "/a", code: 1, status: 200},
		{name: "B1", tenant: "/b", code: 1, status: 404},
		{name: "C1", tenant: "/a", code: 1, status: 503},
		{name: "A11", tenant: "/a", code: 11, status: 200},
	}
	var mu sync.Mutex
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		tenant, path, ok := strings.Cut(r.URL.Path, "/api/")
		if !ok {
			t.Error("bad path")
			w.WriteHeader(400)
			return
		}
		var b struct {
			Node                                                       int              `json:"node_id"`
			Token                                                      string           `json:"token"`
			Traffic                                                    map[int][2]int64 `json:"traffic"`
			Selector                                                   int              `json:"selector"`
			URL                                                        string           `json:"panel_url"`
			Port                                                       int              `json:"listen_port"`
			Protocol, Role, Device, Nonce, Capability, Delivery, Phase string
			Event                                                      string `json:"event_id"`
			Up                                                         int64  `json:"upload_bytes"`
			Down                                                       int64  `json:"download_bytes"`
			UID                                                        int    `json:"user_id"`
			Binding                                                    int    `json:"binding_id"`
			Period                                                     string `json:"period_id"`
			Issued                                                     int64  `json:"issued_at"`
		}
		if r.Method == "GET" {
			b.Node, _ = strconv.Atoi(r.URL.Query().Get("node_id"))
			b.Token = r.URL.Query().Get("token")
		} else if json.NewDecoder(r.Body).Decode(&b) != nil {
			t.Error("malformed request")
			w.WriteHeader(400)
			return
		}
		base := "http://" + r.Host + tenant
		// Only A1 receives an explicit synthetic grant. Its selector (1)
		// is not the primary key (101); all other V4 requests are errors.
		if path == "v1/dedicated-exit/v4/usage/900/101" {
			x := nodes[0]
			bearer := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			if base != strings.TrimRight(x.cfg.Panel.URL, "/") ||
				fmt.Sprintf("%x", sha256.Sum256([]byte(bearer))) != x.device ||
				b.UID != x.user.ID || b.Binding != 15 || b.Period != period {
				t.Error("wrong dedicated usage scope")
				w.WriteHeader(403)
				return
			}
			// Only a matching commit, not the staging call, is billable.
			left := 0
			payload := [2]int64{b.Up, b.Down}
			switch b.Phase {
			case "batch":
				staged[b.Event] = payload
			case "":
				if v, ok := staged[b.Event]; !ok || v != payload {
					t.Error("unmatched usage commit")
				}
				delete(staged, b.Event)
				dxUp += b.Up
				dxDown += b.Down
				left = 8 << 20
			case "drain":
			default:
				t.Error("unexpected usage phase")
			}
			json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"accepted": true, "remaining_bytes": left}})
			return
		}
		if path == "v1/dedicated-exit/v4/sync/900/101" {
			x := nodes[0]
			bearer := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			if base != strings.TrimRight(x.cfg.Panel.URL, "/") || b.URL != base || b.Port != x.node.ServerPort ||
				b.Capability != "anytls-ech" || b.Delivery != "postwrite-v1" ||
				fmt.Sprintf("%x", sha256.Sum256([]byte(bearer))) != x.device {
				t.Error("cross-scope V4 request")
				w.WriteHeader(403)
				return
			}
			x.syncs++
			now := time.Now().Unix()
			json.NewEncoder(w).Encode(map[string]any{"version": 4, "node_id": 900, "front_id": 101, "delivery": b.Delivery,
				"nonce": b.Nonce, "issued_at": now, "expires_at": now + 12,
				"bindings": []any{map[string]any{
					"binding_id": 15, "user_id": x.user.ID, "uuid": dxID, "expires_at": now + 60,
					"protocol": "http", "host": "127.0.0.1", "port": proxy.Listener.Addr().(*net.TCPAddr).Port,
					"speed_mbps": 0, "remaining_bytes": 8 << 20, "period_id": period,
				}}, "retire": []any{}})
			return
		}
		proof := path == "v1/dedicated-exit/ordinary/report"
		code := b.Node
		if proof {
			code = b.Selector
		}
		var n *instance
		for _, x := range nodes {
			if strings.TrimRight(x.cfg.Panel.URL, "/") == base && x.code == code {
				n = x
			}
		}
		if n == nil || (!proof && b.Token != n.cfg.Panel.Token) {
			t.Errorf("unexpected panel scope or endpoint: %s", path)
			w.WriteHeader(400)
			return
		}
		enc := json.NewEncoder(w)
		switch path {
		case "v2/server/handshake":
			enc.Encode(map[string]any{})
		case "v1/server/UniProxy/config":
			n.configs++
			// Replace the validated path after attachment, before REST normalization.
			if n.name == "B1" && n.configs == 1 {
				if err := os.WriteFile(n.cfg.Kernel.CustomConfig, []byte(`{"route":`), 0600); err != nil {
					t.Error(err)
				}
			}
			enc.Encode(n.node)
		case "v1/server/UniProxy/user":
			n.rosters++
			enc.Encode(panel.UsersResponse{Users: []panel.User{n.user}})
		case "v2/server/report":
			for id, v := range b.Traffic {
				if id != n.user.ID {
					t.Error("cross-instance traffic")
				}
				n.up += v[0]
				n.down += v[1]
			}
			w.WriteHeader(204)
		case "v1/dedicated-exit/ordinary/report":
			pub := r.Header.Get("X-Dedicated-Public")
			key, _ := hex.DecodeString(pub)
			sig := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			raw, _ := hex.DecodeString(sig)
			mac := hmac.New(sha256.New, []byte(n.cfg.Panel.Token))
			fmt.Fprintf(mac, "dx-apply-v1\n%s\n%s", pub, sig)
			msg := fmt.Sprintf("dx-ordinary-v1\n%s\n%d\nfront\nanytls-ech\n%d\n%s\n%d\n%s", base, code, n.node.ServerPort, b.Device, b.Issued, b.Nonce)
			if b.Token != "" || r.URL.RawQuery != "" || b.URL != base ||
				b.Protocol != "anytls-ech" || b.Role != "front" || b.Port != n.node.ServerPort ||
				len(key) != 32 || len(b.Device) != 64 || !ed25519.Verify(key, []byte(msg), raw) ||
				r.Header.Get("X-Dedicated-Auth") != hex.EncodeToString(mac.Sum(nil)) {
				t.Errorf("%s invalid signed scope", n.name)
				w.WriteHeader(403)
				return
			}
			if n.proofs != 0 && (n.device != b.Device || n.pub != pub) {
				t.Error("unstable identity")
			}
			n.device, n.pub = b.Device, pub
			n.proofs++
			if n.status != 200 {
				w.WriteHeader(n.status)
				return
			}
			if n.name == "A1" {
				enc.Encode(map[string]any{"version": 1, "nonce": b.Nonce, "state": "authorized", "mode": "v4",
					"gateway_id": 900, "front_id": n.node.NodeID, "grant": strings.Repeat("a", 32)})
			} else {
				enc.Encode(map[string]any{"version": 1, "nonce": b.Nonce, "state": "pending"})
			}
		default:
			t.Errorf("unauthorized endpoint: %s", path)
			w.WriteHeader(403)
		}
	})
	a, b := httptest.NewServer(handler), httptest.NewServer(handler)
	t.Cleanup(a.Close)
	t.Cleanup(b.Close)
	var configs []*config.Config
	var listeners []net.Listener
	for i, n := range nodes {
		base := a.URL
		if n.name == "C1" {
			base = b.URL
		}
		n.cfg = config.Config{
			InstanceID: n.name,
			Panel:      config.PanelConfig{URL: base + n.tenant + "/", NodeID: n.code, Token: "fixture-" + base + n.tenant},
			Kernel:     config.KernelConfig{Type: "singbox", LogLevel: "error", ConfigDir: t.TempDir()},
			Node:       config.NodeConfig{PushInterval: 5, PullInterval: 2, TrackInterval: 1, DeviceReportInterval: 3},
			WS:         config.WSConfig{DiscoveryInterval: 60},
			Cert:       config.CertConfig{CertMode: "self", Domain: "inner.test", CertDir: t.TempDir()},
		}
		if i%2 == 0 {
			n.cfg.Panel.NodeType = "anytls"
		}
		n.cfg.Kernel.CustomConfig = filepath.Join(n.cfg.Kernel.ConfigDir, "custom.json")
		if err := os.WriteFile(n.cfg.Kernel.CustomConfig, []byte(`{"dns":{"servers":[
 {"tag":"base","address":"127.0.0.1"},
 {"tag":"split","address":"https://resolver.test/dns-query","address_resolver":"base"}],
 "rules":[{"domain_suffix":["demo.test"],"server":"split"}],"strategy":"prefer_ipv4"}}`), 0600); err != nil {
			t.Fatal(err)
		}
		conf, key, err := stls.ECHKeygenDefault("outer.test")
		if err != nil {
			t.Fatal(err)
		}
		block, _ := pem.Decode([]byte(conf))
		n.ech = block.Bytes
		l, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners = append(listeners, l)
		n.node = panel.NodeConfig{Protocol: "anytls", NodeID: 101 + i, ListenIP: "127.0.0.1", Network: "tcp",
			ServerPort: l.Addr().(*net.TCPAddr).Port, ServerName: "inner.test",
			TLSSettings: map[string]any{"ech": map[string]any{"enabled": true, "key": key}},
		}
		n.user = panel.User{ID: 41 + i, UUID: uuid.NewString()}
		configs = append(configs, &n.cfg)
	}
	if err := config.ValidateStartupLayout(configs); err != nil {
		t.Fatal(err)
	}
	for i, n := range nodes {
		listeners[i].Close()
		n.svc, _ = launchOrdinary(t, n.cfg)
	}
	dial := func(n *instance, password string, ech bool) net.Conn {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(n.svc.cert.TLSCert().CertPEM) {
			t.Fatal("test CA")
		}
		tc := &tls.Config{RootCAs: pool, ServerName: "inner.test", MinVersion: tls.VersionTLS13}
		if ech {
			tc.EncryptedClientHelloConfigList = n.ech
		}
		d := tls.Dialer{NetDialer: &net.Dialer{Timeout: 3 * time.Second}, Config: tc}
		cl, err := at.NewClient(t.Context(), at.ClientConfig{Password: password, Logger: logger.NOP(),
			IdleSessionCheckInterval: time.Minute, IdleSessionTimeout: time.Minute,
			DialOut: func(ctx context.Context) (net.Conn, error) {
				conn, err := d.DialContext(ctx, "tcp4", fmt.Sprintf("127.0.0.1:%d", n.node.ServerPort))
				if err == nil && conn.(*tls.Conn).ConnectionState().ECHAccepted != ech {
					t.Error("ECH negotiation mismatch")
				}
				return conn, err
			}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { cl.Close() })
		conn, err := cl.CreateProxy(t.Context(), dest)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		return conn
	}
	round := func(c net.Conn, size int) error {
		c.SetDeadline(time.Now().Add(3 * time.Second))
		data := bytes.Repeat([]byte("x"), size)
		if _, err := c.Write(data); err != nil {
			return err
		}
		got := make([]byte, size)
		if _, err := io.ReadFull(c, got); err != nil {
			return err
		}
		if !bytes.Equal(data, got) {
			return fmt.Errorf("echo mismatch")
		}
		return nil
	}
	for i, n := range nodes {
		n.stream = dial(n, n.user.UUID, true)
		if err := round(n.stream, 4096+i); err != nil {
			t.Fatalf("%s ECH: %v", n.name, err)
		}
		if err := round(dial(n, n.user.UUID, false), 256); err != nil {
			t.Fatalf("%s ordinary TLS: %v", n.name, err)
		}
	}
	// Let the first V4 poll install the roster before attempting ECH-only access.
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		ready := nodes[0].syncs >= 2
		mu.Unlock()
		if ready {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if err := round(dial(nodes[0], dxID, true), dxBytes); err != nil {
		t.Fatalf("A1 dedicated ECH: %v", err)
	}
	if err := round(dial(nodes[0], dxID, false), 64); err == nil {
		t.Fatal("dedicated accepted without ECH")
	}
	deadline = time.Now().Add(14 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		ready := dxUp == dxBytes && dxDown == dxBytes
		for _, n := range nodes {
			ready = ready && n.proofs >= 2 && n.up > 0 && n.down > 0
		}
		mu.Unlock()
		if ready {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	t.Logf("A1 dedicated ECH exits=%d dedicated=%d/%d", exits.Load(), dxUp, dxDown)
	if exits.Load() != 1 || len(staged) != 0 || dxUp != dxBytes || dxDown != dxBytes {
		t.Error("dedicated routing or debit mismatch")
	}
	devices, pubs := map[string]bool{}, map[string]bool{}
	for i, n := range nodes {
		t.Logf("pid=%d %s plugin=%d signed=%d v4=%d config=%d users=%d ordinary=%d/%d",
			os.Getpid(), n.name, n.status, n.proofs, n.syncs, n.configs, n.rosters, n.up, n.down)
		// V4 postwrite usage must not be duplicated in ordinary REST reports.
		want := int64(4352 + i)
		if n.proofs < 2 || n.configs < 2 || n.rosters < 2 || n.up != want || n.down != n.up || devices[n.device] || pubs[n.pub] {
			t.Errorf("%s: missing or shared state/traffic", n.name)
		}
		devices[n.device], pubs[n.pub] = true, true
		scope := fmt.Sprintf("dx-ordinary-v1\n%s\n%d", strings.TrimRight(n.cfg.Panel.URL, "/"), n.code)
		state := filepath.Join(n.cfg.Kernel.ConfigDir, fmt.Sprintf("dx-ordinary-%x", sha256.Sum256([]byte(scope))))
		for _, p := range []string{"device", "signing/device"} {
			if info, err := os.Lstat(filepath.Join(state, p)); err != nil || info.Mode() != 0600 {
				t.Errorf("%s invalid scoped state", n.name)
			}
		}
		_, err := os.Stat(filepath.Join(state, "v4"))
		if n.name == "A1" {
			if n.syncs < 2 || err != nil {
				t.Error("missing A1 V4 sync")
			}
		} else if n.syncs != 0 || !os.IsNotExist(err) {
			t.Errorf("%s unauthorized V4 state", n.name)
		}
		if err := round(n.stream, 512); err != nil {
			t.Errorf("%s long stream: %v", n.name, err)
		}
	}
}
