//go:build native_lab

// These tests are clients and control fixtures only. The only server under
// test is the SHA-verified xboard-node installed by the real installer.
package native_test

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"github.com/google/uuid"
	ss "github.com/sagernet/sing-shadowsocks/shadowaead_2022"
	M "github.com/sagernet/sing/common/metadata"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type obj = map[string]any

const method = "2022-blake3-aes-128-gcm"

func must(t *testing.T, e error) {
	t.Helper()
	if e != nil {
		t.Fatal(e)
	}
}
func addr(t *testing.T) net.Listener {
	l, e := net.Listen("tcp4", "127.0.0.1:0")
	must(t, e)
	t.Cleanup(func() { l.Close() })
	return l
}
func port(l net.Listener) int { return l.Addr().(*net.TCPAddr).Port }
func free(t *testing.T) int   { l := addr(t); l.Close(); return port(l) }
func put(t *testing.T, d, k string, v any) string {
	data, e := json.Marshal(v)
	must(t, e)
	path := filepath.Join(d, k)
	must(t, os.WriteFile(path, data, 0600))
	return path
}
func wait(t *testing.T, what string, f func() bool) {
	t.Helper()
	until := time.Now().Add(8 * time.Second)
	for !f() {
		if time.Now().After(until) {
			t.Fatal(what)
		}
		time.Sleep(35 * time.Millisecond)
	}
}
func node(t *testing.T, config string, env ...string) *exec.Cmd {
	t.Helper()
	if ifs, e := net.Interfaces(); e != nil || len(ifs) != 1 || ifs[0].Name != "lo" {
		t.Fatal("isolated lo required")
	}
	bin := os.Getenv("NODE_UNDER_TEST")
	raw, e := os.ReadFile(bin)
	must(t, e)
	digest := fmt.Sprintf("%x", sha256.Sum256(raw))
	if digest != os.Getenv("NODE_SHA") {
		t.Fatal("unexpected installed payload")
	}
	c := exec.Command(bin, "-c", config)
	c.Dir = filepath.Dir(config)
	c.Env = append(os.Environ(), env...)
	must(t, c.Start())
	t.Cleanup(func() {
		if c.ProcessState == nil {
			c.Process.Kill()
			c.Wait()
		}
	})
	exe, e := os.ReadFile(fmt.Sprintf("/proc/%d/exe", c.Process.Pid))
	must(t, e)
	if !bytes.Equal(raw, exe) {
		t.Fatal("running executable mismatch")
	}
	t.Logf("verified %s PID=%d sha256=%s", bin, c.Process.Pid, digest)
	return c
}
func stop(t *testing.T, c *exec.Cmd) { must(t, c.Process.Signal(os.Interrupt)); must(t, c.Wait()) }
func ssDial(addr, pw, target string) (net.Conn, error) {
	m, e := ss.NewWithPassword(method, pw, time.Now)
	if e != nil {
		return nil, e
	}
	raw, e := net.DialTimeout("tcp4", addr, time.Second)
	if e != nil {
		return nil, e
	}
	raw.SetDeadline(time.Now().Add(2 * time.Second))
	c, e := m.DialConn(raw, M.ParseSocksaddr(target))
	if e != nil {
		raw.Close()
	}
	return c, e
}
func ask(c net.Conn, payload string, mark byte) bool {
	if c == nil {
		return false
	}
	c.SetDeadline(time.Now().Add(2 * time.Second))
	if _, e := c.Write([]byte(payload)); e != nil {
		return false
	}
	b := make([]byte, len(payload))
	_, e := io.ReadFull(c, b)
	return e == nil && bytes.Equal(b, bytes.Repeat([]byte{mark}, len(b)))
}
func banned(t *testing.T, c net.Conn) {
	t.Helper()
	if c == nil {
		return
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(1600 * time.Millisecond))
	c.Write([]byte("denied"))
	if n, e := c.Read(make([]byte, 1)); n != 0 || e == nil {
		t.Fatal("unauthorized payload")
	} else if x, ok := e.(net.Error); ok && x.Timeout() {
		t.Fatal("not actively withdrawn")
	}
}
func marker(t *testing.T, l net.Listener, ch byte, target string, hit *atomic.Int64) {
	t.Helper()
	go func() {
		for {
			c, e := l.Accept()
			if e != nil {
				return
			}
			hit.Add(1)
			go func() {
				defer c.Close()
				r := bufio.NewReader(c)
				if ch == 'A' {
					req, e := http.ReadRequest(r)
					if e != nil || req.Method != "CONNECT" || req.Host != target {
						return
					}
					fmt.Fprint(c, "HTTP/1.1 200 OK\r\n\r\n")
				} else if ch == 'B' {
					b := make([]byte, 10)
					if _, e := io.ReadFull(r, b[:2]); e != nil || b[0] != 5 {
						return
					}
					if _, e := io.CopyN(io.Discard, r, int64(b[1])); e != nil {
						return
					}
					c.Write([]byte{5, 0})
					if _, e := io.ReadFull(r, b); e != nil || !bytes.Equal(b[:4], []byte{5, 1, 0, 1}) || net.JoinHostPort(net.IP(b[4:8]).String(), strconv.Itoa(int(b[8])*256+int(b[9]))) != target {
						return
					}
					c.Write([]byte{5, 0, 0, 1, 127, 0, 0, 1, 1, 2})
				}
				b := make([]byte, 8192)
				for {
					n, e := r.Read(b)
					if n > 0 {
						if _, err := c.Write(bytes.Repeat([]byte{ch}, n)); err != nil {
							return
						}
					}
					if e != nil {
						return
					}
				}
			}()
		}
	}()
}
func pass(server, id string) string {
	h := sha256.Sum256([]byte(id))
	return server + ":" + base64.StdEncoding.EncodeToString(h[:16])
}
func TestFixed(t *testing.T) {
	for _, core := range []string{"singbox", "xray"} {
		t.Run(core, func(t *testing.T) {
			d := t.TempDir()
			a, b, direct := addr(t), addr(t), addr(t)
			target := direct.Addr().String()
			var ah, bh, dh atomic.Int64
			marker(t, a, 'A', target, &ah)
			marker(t, b, 'B', target, &bh)
			marker(t, direct, 'D', target, &dh)
			idA, idB := uuid.NewString(), uuid.NewString()
			server := base64.StdEncoding.EncodeToString([]byte(uuid.NewString()[:16]))
			key := uuid.NewString()
			listen := fmt.Sprintf("127.0.0.1:%d", free(t))
			local := free(t)
			var phase, wrong, polls, rev, lost, replay atomic.Int64
			var mu sync.Mutex
			events := map[string]string{}
			paid := map[int][2]int{}
			panel := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer "+key {
					wrong.Add(1)
					w.WriteHeader(403)
					return
				}
				switch r.Method + " " + r.URL.RequestURI() {
				case "GET /api/v1/dedicated-exit/snapshot/7":
					p := phase.Load()
					polls.Add(1)
					if p == 2 {
						w.WriteHeader(403)
						rev.Store(2)
						return
					}
					now := time.Now().Unix()
					row := func(i int, id, proto string, l net.Listener) obj {
						return obj{"binding_id": i, "user_id": 101, "uuid": id, "expires_at": now + 90, "protocol": proto, "host": "127.0.0.1", "port": port(l), "username": "", "password": "", "speed_mbps": 8, "remaining_bytes": 1000000, "period_id": "win"}
					}
					rows := []obj{row(22, idB, "socks", b)}
					if p == 0 {
						rows = append(rows, row(11, idA, "http", a))
					}
					json.NewEncoder(w).Encode(obj{"node_id": 7, "version": 2, "expires_at": now + 60, "bindings": rows})
					rev.Store(p)
				case "POST /api/v1/dedicated-exit/usage/7":
					raw, _ := io.ReadAll(r.Body)
					var x obj
					if json.Unmarshal(raw, &x) != nil || len(x) != 6 || x["period_id"] != "win" || x["user_id"] != float64(101) {
						wrong.Add(1)
						w.WriteHeader(400)
						return
					}
					mu.Lock()
					defer mu.Unlock()
					bid := int(x["binding_id"].(float64))
					id := x["event_id"].(string)
					if old, ok := events[id]; ok {
						if old != string(raw) {
							wrong.Add(1)
						}
						replay.Add(1)
					} else {
						events[id] = string(raw)
						v := paid[bid]
						v[0] += int(x["upload_bytes"].(float64))
						v[1] += int(x["download_bytes"].(float64))
						paid[bid] = v
						if bid == 11 && lost.CompareAndSwap(0, 1) {
							w.WriteHeader(503)
							return
						}
					}
					fmt.Fprint(w, `{"data":{"accepted":true,"remaining_bytes":999900}}`)
				default:
					wrong.Add(1)
					w.WriteHeader(404)
				}
			}))
			defer panel.Close()
			cfg := put(t, d, "config.yml", obj{"panel": obj{"url": panel.URL, "node_id": 7, "node_type": "shadowsocks", "token": "lab-ordinary-only"}, "kernel": obj{"type": core, "config_dir": d}})
			fixed := put(t, d, "fixed.json", obj{"node_id": 7, "enabled": true, "listen_port": local, "snapshot_url": panel.URL + "/api/v1/dedicated-exit/snapshot/7", "usage_url": panel.URL + "/api/v1/dedicated-exit/usage/7", "snapshot_key": key, "state_dir": filepath.Join(d, "state")})
			ssconf := put(t, d, "ss.json", obj{"listen": listen, "server_key": server, "target": fmt.Sprintf("127.0.0.1:%d", local), "snapshot_url": panel.URL + "/api/v1/dedicated-exit/snapshot/7", "snapshot_key": key})
			child := node(t, cfg, "XBOARD_DEDICATED_FILE="+fixed, "XBOARD_DEDICATED_SS_FILE="+ssconf)
			wait(t, "missing V2 fixed control in xboard-node", func() bool { return polls.Load() > 0 })
			try := func(id string) net.Conn { c, _ := ssDial(listen, pass(server, id), target); return c }
			var ca, cb net.Conn
			wait(t, "no fixed listener", func() bool { ca = try(idA); return ca != nil })
			defer ca.Close()
			cb = try(idB)
			if cb == nil {
				t.Fatal("missing B")
			}
			defer cb.Close()
			if c, e := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", local), time.Second); e == nil {
				c.Close()
				t.Fatal("forbidden extra gateway")
			}
			done := make(chan bool)
			go func() { done <- ask(ca, "aaaa", 'A') }()
			ok := ask(cb, "example", 'B')
			if !<-done || !ok {
				t.Fatal("mixed route")
			}
			banned(t, try(uuid.NewString()))
			wait(t, "lost ACK not replayed", func() bool { return replay.Load() > 0 })
			phase.Store(1)
			wait(t, "missing withdrawal", func() bool { return rev.Load() == 1 })
			time.Sleep(120 * time.Millisecond)
			banned(t, ca)
			banned(t, try(idA))
			if !ask(cb, "hot", 'B') {
				t.Fatal("sibling interrupted")
			}
			phase.Store(2)
			wait(t, "missing 403", func() bool { return rev.Load() == 2 })
			time.Sleep(120 * time.Millisecond)
			banned(t, cb)
			banned(t, try(idB))
			stop(t, child)
			mu.Lock()
			defer mu.Unlock()
			if paid[11] != [2]int{4, 4} || paid[22] != [2]int{10, 10} || len(paid) != 2 || wrong.Load() != 0 || replay.Load() != 1 || ah.Load() != 1 || bh.Load() != 1 || dh.Load() != 0 {
				t.Fatalf("paid=%v wrong=%d replay=%d hits=%d/%d/direct=%d", paid, wrong.Load(), replay.Load(), ah.Load(), bh.Load(), dh.Load())
			}
			t.Logf("HTTP+SOCKS5 SS2022-128 paid=%v replay=1 revoked=A sibling intact 403=closed ordinary=0 direct=0", paid)
		})
	}
}
