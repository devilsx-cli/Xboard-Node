//go:build native_lab && with_utls

package native_test

import (
	"crypto/ecdh"
	"crypto/rand"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"github.com/google/uuid"
	boxTLS "github.com/sagernet/sing-box/common/tls"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing-vmess/vless"
	M "github.com/sagernet/sing/common/metadata"
	"io"
	stdlog "log"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestShared(t *testing.T)             { mixedReality(t, "") }
func TestRejectSharedVision(t *testing.T) { mixedReality(t, "xtls-rprx-vision") }
func mixedReality(t *testing.T, flow string) {
	d := t.TempDir()
	a, b, direct := addr(t), addr(t), addr(t)
	target := direct.Addr().String()
	var ah, bh, dh atomic.Int64
	marker(t, a, 'A', target, &ah)
	marker(t, b, 'B', target, &bh)
	marker(t, direct, 'D', target, &dh)
	hs := httptest.NewUnstartedServer(http.NotFoundHandler())
	hs.Config.ErrorLog = stdlog.New(io.Discard, "", 0)
	hs.TLS = &tls.Config{MinVersion: tls.VersionTLS13, CurvePreferences: []tls.CurveID{tls.X25519}}
	hs.EnableHTTP2 = true
	hs.StartTLS()
	defer hs.Close()
	priv, e := ecdh.X25519().GenerateKey(rand.Reader)
	must(t, e)
	idA, idB, ordinary := uuid.NewString(), uuid.NewString(), uuid.NewString()
	server := base64.StdEncoding.EncodeToString([]byte(uuid.NewString()[:16]))
	key, pair := uuid.NewString(), uuid.NewString()
	listen := fmt.Sprintf("127.0.0.1:%d", free(t))
	local, front := free(t), free(t)
	var phase, wrong, rev, frontPoll, fixPoll, ordinaryPoll atomic.Int64
	var mu sync.Mutex
	paid := map[int][2]int{}
	seen := map[string]bool{}
	account := func(id string, bid, up, down int) {
		mu.Lock()
		defer mu.Unlock()
		if id == "" || seen[id] {
			wrong.Add(1)
			return
		}
		seen[id] = true
		v := paid[bid]
		v[0] += up
		v[1] += down
		paid[bid] = v
	}
	panel := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		now := time.Now().Unix()
		reply := func(x any) { json.NewEncoder(w).Encode(x) }
		switch r.URL.Path {
		case "/api/v1/dedicated-exit/snapshot/7":
			if auth != "Bearer "+key {
				wrong.Add(1)
				w.WriteHeader(403)
				return
			}
			fixPoll.Add(1)
			row := func(i int, id, proto string, l net.Listener) obj {
				return obj{"binding_id": i, "user_id": 101, "uuid": id, "expires_at": now + 90, "protocol": proto, "host": "127.0.0.1", "port": port(l), "username": "", "password": "", "speed_mbps": 8, "remaining_bytes": 1000000, "period_id": "win"}
			}
			reply(obj{"node_id": 7, "version": 2, "expires_at": now + 60, "bindings": []obj{row(11, idA, "http", a), row(22, idB, "socks", b)}})
		case "/api/v1/dedicated-exit/usage/7":
			var x obj
			if auth != "Bearer "+key || json.NewDecoder(r.Body).Decode(&x) != nil || len(x) != 6 || x["user_id"] != float64(101) {
				wrong.Add(1)
				w.WriteHeader(400)
				return
			}
			account(x["event_id"].(string), int(x["binding_id"].(float64)), int(x["upload_bytes"].(float64)), int(x["download_bytes"].(float64)))
			fmt.Fprint(w, `{"data":{"accepted":true,"remaining_bytes":999900}}`)
		case "/api/v1/dedicated-exit/front/7/42":
			if auth != "Bearer "+pair || r.Header.Get("X-Dedicated-Capability") != "shared-reality-dual-v2" || r.Header.Get("X-Dedicated-Connections") == "" {
				wrong.Add(1)
				w.WriteHeader(403)
				return
			}
			p := phase.Load()
			frontPoll.Add(1)
			row := func(bid int, id string) obj {
				return obj{"binding_id": bid, "user_id": 101, "uuid": id, "expires_at": now + 90}
			}
			rows := []obj{row(22, idB)}
			if p == 0 {
				rows = append(rows, row(11, idA))
			}
			if p == 2 {
				w.WriteHeader(403)
			} else {
				reply(obj{"node_id": 7, "front_id": 42, "version": 2, "expires_at": now + 60, "users": rows})
			}
			rev.Store(p)
		default:
			if auth != "" {
				wrong.Add(1)
			}
			if r.Method == "GET" && r.URL.Query().Get("node_id") != "42" {
				wrong.Add(1)
			}
			switch {
			case strings.HasSuffix(r.URL.Path, "/config"):
				ordinaryPoll.Add(1)
				reply(obj{"protocol": "vless", "network": "tcp", "node_id": 42, "server_port": front, "listen_ip": "127.0.0.1", "flow": flow, "tls": 2, "tls_settings": obj{"dest": hs.Listener.Addr().String(), "server_name": "front.test", "short_id": "1234", "private_key": base64.RawURLEncoding.EncodeToString(priv.Bytes())}, "custom_routes": []obj{{"ip_cidr": []string{"127.0.0.1/32"}, "port": port(direct), "outbound": "direct"}}})
			case strings.HasSuffix(r.URL.Path, "/user"):
				reply(obj{"users": []obj{{"id": 101, "uuid": ordinary, "speed_limit": 10, "device_limit": 2}}})
			case strings.HasSuffix(r.URL.Path, "/report"):
				var x struct {
					Traffic map[string][2]int
					ID      string `json:"report_id"`
				}
				if json.NewDecoder(r.Body).Decode(&x) != nil {
					wrong.Add(1)
				}
				for uid, v := range x.Traffic {
					if uid != "101" {
						wrong.Add(1)
					}
					account(x.ID, 101, v[0], v[1])
				}
				reply(obj{})
			default:
				reply(obj{})
			}
		}
	}))
	defer panel.Close()
	cfg := put(t, d, "config.yml", obj{"panel": obj{"url": panel.URL, "token": "lab-ordinary-only"}, "nodes": []obj{{"node_id": 7, "node_type": "shadowsocks"}, {"node_id": 42, "node_type": "vless"}}, "kernel": obj{"type": "singbox", "config_dir": d, "log_level": "error"}, "node": obj{"push_interval": 2, "pull_interval": 5, "track_interval": 1}})
	fixed := put(t, d, "fixed.json", obj{"node_id": 7, "enabled": true, "listen_port": local, "snapshot_url": panel.URL + "/api/v1/dedicated-exit/snapshot/7", "usage_url": panel.URL + "/api/v1/dedicated-exit/usage/7", "snapshot_key": key, "state_dir": filepath.Join(d, "state")})
	ssconf := put(t, d, "ss.json", obj{"listen": listen, "server_key": server, "target": fmt.Sprintf("127.0.0.1:%d", local), "snapshot_url": panel.URL + "/api/v1/dedicated-exit/snapshot/7", "snapshot_key": key})
	shared := put(t, d, "pair.json", obj{"node_id": 7, "front_id": 42, "panel_url": panel.URL + "/", "pair_key": pair, "gateway_port": local})
	child := node(t, cfg, "XBOARD_DEDICATED_FILE="+fixed, "XBOARD_DEDICATED_SS_FILE="+ssconf, "XBOARD_SHARED_FRONT_FILE="+shared)
	wait(t, "ordinary and fixed enrollment", func() bool { return fixPoll.Load() > 0 && ordinaryPoll.Load() > 0 })
	connect := func(id string) net.Conn {
		logger := log.NewNOPFactory().NewLogger("lab")
		opt, e := boxTLS.NewRealityClient(t.Context(), logger, "front.test", option.OutboundTLSOptions{Enabled: true, ServerName: "front.test", UTLS: &option.OutboundUTLSOptions{Enabled: true, Fingerprint: "chrome"}, Reality: &option.OutboundRealityOptions{Enabled: true, PublicKey: base64.RawURLEncoding.EncodeToString(priv.PublicKey().Bytes()), ShortID: "1234"}})
		must(t, e)
		c, e := net.DialTimeout("tcp4", fmt.Sprintf("127.0.0.1:%d", front), time.Second)
		must(t, e)
		t.Cleanup(func() { c.Close() })
		c.SetDeadline(time.Now().Add(3 * time.Second))
		x, e := boxTLS.ClientHandshake(t.Context(), c, opt)
		must(t, e)
		v, e := vless.NewClient(id, flow, logger)
		must(t, e)
		y, e := v.DialConn(x, M.ParseSocksaddr(target))
		must(t, e)
		return y
	}
	time.Sleep(300 * time.Millisecond)
	if flow != "" {
		time.Sleep(850 * time.Millisecond)
		if frontPoll.Load() != 0 {
			t.Fatal("dedicated capability advertised on unsafe Vision")
		}
		banned(t, connect(idA))
		if dh.Load() != 0 || ah.Load() != 0 || bh.Load() != 0 || frontPoll.Load() != 0 {
			t.Fatal("unsupported dedicated Vision forwarded")
		}
		stop(t, child)
		return
	}
	reg := connect(ordinary)
	if !ask(reg, "ordinary", 'D') {
		t.Fatalf("ordinary baseline direct=%d", dh.Load())
	}
	wait(t, "missing paired dual-v2 capability", func() bool { return frontPoll.Load() > 0 })
	ca, cb := connect(idA), connect(idB)
	if !ask(ca, "aaa", 'A') || !ask(cb, "bbbb", 'B') {
		t.Fatalf("shared routing A=%d B=%d direct=%d wrong=%d", ah.Load(), bh.Load(), dh.Load(), wrong.Load())
	}
	banned(t, connect(uuid.NewString()))
	phase.Store(1)
	wait(t, "no front revoke", func() bool { return rev.Load() == 1 })
	time.Sleep(150 * time.Millisecond)
	banned(t, ca)
	banned(t, connect(idA))
	if !ask(cb, "bb", 'B') || !ask(reg, "o", 'D') {
		t.Fatal("unrelated connection dropped")
	}
	fixedA, e := ssDial(listen, pass(server, idA), target)
	must(t, e)
	defer fixedA.Close()
	if !ask(fixedA, "fixed", 'A') {
		t.Fatal("fixed independently authorized")
	}
	phase.Store(2)
	wait(t, "no front 403", func() bool { return rev.Load() == 2 })
	time.Sleep(100 * time.Millisecond)
	banned(t, cb)
	banned(t, connect(idB))
	if !ask(reg, "z", 'D') || !ask(fixedA, "x", 'A') {
		t.Fatal("403 altered independent authorization")
	}
	reg.Close()
	fixedA.Close()
	time.Sleep(1400 * time.Millisecond)
	stop(t, child)
	mu.Lock()
	defer mu.Unlock()
	if paid[101] != [2]int{19, 19} || paid[11] != [2]int{9, 9} || paid[22] != [2]int{6, 6} || len(paid) != 3 || wrong.Load() != 0 || ah.Load() != 2 || bh.Load() != 1 || dh.Load() != 1 {
		t.Fatalf("mixed ledger %v wrong=%d hits=%d/%d/direct=%d", paid, wrong.Load(), ah.Load(), bh.Load(), dh.Load())
	}
	t.Logf("same port VLESS Reality: ordinary=10 shared A=3 B=6 fixed A=6 dual=%v direct only ordinary=1", paid)
}
