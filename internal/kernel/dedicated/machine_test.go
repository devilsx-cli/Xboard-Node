package dedicated

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestMachineExplicitFixedMode(t *testing.T) {
	for _, mode := range []string{"v2", "v3"} {
		t.Run(mode, func(t *testing.T) {
			b := make([]byte, 16)
			rand.Read(b)
			grant := hex.EncodeToString(b)
			rand.Read(b)
			token := hex.EncodeToString(b)
			seen := make(chan string, 4)
			h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.Contains(r.Header.Get("Authorization"), token) {
					t.Error("ordinary secret crossed boundary")
				}
				p := strings.TrimPrefix(r.URL.Path, "/api/v1/dedicated-exit/")
				switch p {
				case "machine/report":
					var a map[string]any
					json.NewDecoder(r.Body).Decode(&a)
					json.NewEncoder(w).Encode(map[string]any{"version": 1, "nonce": a["nonce"], "grant": grant, "mode": mode, "state": "authorized", "gateway_id": 8})
				case "machine/fixed/8":
					s := map[string]any{"grant": grant, "node_id": 8}
					if mode == "v2" {
						s["server_key"] = "AQIDBAUGBwgJCgsMDQ4PEA=="
					} else {
						s["tenant"] = grant
						s["seconds"] = 2400
					}
					json.NewEncoder(w).Encode(s)
				default:
					seen <- p
					w.WriteHeader(403)
				}
			}))
			defer h.Close()
			m := &Machine{base: h.URL, role: "fixed", node: 8, mid: 108, token: token, dir: filepath.Join(t.TempDir(), "device"), proto: "shadowsocks"}
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan struct{})
			defer func() { cancel(); <-done }()
			go func() { defer close(done); m.RunFixed(ctx, "127.0.0.1", 24008) }()
			select {
			case p := <-seen:
				if p != map[string]string{"v2": "snapshot/8", "v3": "v3/sync/8"}[mode] {
					t.Fatal("unselected mode")
				}
			case <-time.After(1500 * time.Millisecond):
				t.Fatal("explicit mode did not sync")
			}
		})
	}
}
