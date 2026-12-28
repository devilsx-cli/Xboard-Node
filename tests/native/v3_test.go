//go:build native_lab

package native_test

import (
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func TestV3(t *testing.T) {
	for _, term := range []string{"week", "month"} {
		t.Run(term, func(t *testing.T) {
			d := t.TempDir()
			proxy, target := addr(t), addr(t)
			var hit, direct atomic.Int64
			marker(t, proxy, 'A', target.Addr().String(), &hit)
			marker(t, target, 'D', target.Addr().String(), &direct)
			php := exec.Command("php", os.Getenv("V3_FIXTURE"), d, fmt.Sprint(port(proxy)), "true")
			php.Env = append(os.Environ(), "DX_V3_PHP=1", "DX_V3_TERM="+term)
			php.Dir = d
			must(t, php.Start())
			defer func() { php.Process.Kill(); php.Wait() }()
			read := func(name string, v any) bool {
				b, e := os.ReadFile(filepath.Join(d, name))
				if e != nil {
					return false
				}
				return v == nil || json.Unmarshal(b, v) == nil
			}
			var ctl struct{ URL, Tenant, Key string }
			wait(t, "private PHP fixture", func() bool { return read("config", &ctl) })
			p := free(t)
			listen := fmt.Sprintf("127.0.0.1:%d", p)
			cfg := put(t, d, "config.yml", obj{"panel": obj{"url": ctl.URL, "node_id": 7, "node_type": "shadowsocks", "token": "ordinary-lab"}, "kernel": obj{"type": "singbox", "config_dir": d}})
			fixed := put(t, d, "fixed.json", obj{"node_id": 7, "enabled": true, "listen_port": p, "snapshot_url": ctl.URL + "/api/v1/dedicated-exit/snapshot/7", "usage_url": ctl.URL + "/api/v1/dedicated-exit/usage/7", "snapshot_key": ctl.Key, "state_dir": filepath.Join(d, "state"), "offline_ss2022": true, "offline_tenant": ctl.Tenant, "offline_seconds": 86400})
			boot := func() *exec.Cmd {
				return node(t, cfg, "XBOARD_DEDICATED_FILE="+fixed, "XBOARD_DEDICATED_LISTEN="+listen)
			}
			child := boot()
			var id []string
			wait(t, "no signed V3 purchase", func() bool { return read("identity", &id) && len(id) == 2 })
			dial := func() net.Conn { c, _ := ssDial(listen, id[1], target.Addr().String()); return c }
			connect := func() net.Conn {
				var c net.Conn
				wait(t, "not listening", func() bool { c = dial(); return c != nil })
				return c
			}
			c := connect()
			if !ask(c, "init", 'A') {
				t.Fatal("SS did not reach linked exit")
			}
			c.Close()
			wait(t, "no lost ACK", func() bool { return read("down", nil) })
			time.Sleep(5200 * time.Millisecond)
			c = connect()
			if !ask(c, "offline", 'A') {
				t.Fatal("same process emergency")
			}
			c.Close()
			must(t, child.Process.Kill())
			_ = child.Wait()
			child = boot()
			time.Sleep(350 * time.Millisecond)
			banned(t, dial())
			if hit.Load() != 2 {
				t.Fatal("restart resurrected route")
			}
			put(t, d, "up", obj{})
			var totals [5]int
			wait(t, "blocked replay/settle", func() bool { return read("status", &totals) && totals[0] == 11 && totals[1] == 11 && totals[2] == 1 })
			c = connect()
			defer c.Close()
			if !ask(c, "new", 'A') {
				t.Fatal("restore failed")
			}
			put(t, d, "revoke", obj{})
			wait(t, "missing final receipt", func() bool { return read("status", &totals) && totals[3] == 1 })
			banned(t, c)
			banned(t, dial())
			stop(t, child)
			if totals[0] != 14 || totals[1] != 14 || totals[2] != 1 || hit.Load() != 3 || direct.Load() != 0 || read("wrong", nil) || read("denied", nil) {
				t.Fatalf("incorrect V3 result %v hit=%d direct=%d", totals, hit.Load(), direct.Load())
			}
			t.Logf("PHP isolated SQLite %s SS2022-128 crash offline restart denied ACK replay once final once totals=%v direct=0", term, totals)
		})
	}
}
