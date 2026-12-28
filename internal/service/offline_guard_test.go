//go:build linux

package service

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestRecoveryWSAuthFailure(t *testing.T) {
	for _, mode := range []string{"upgrade", "first", "after", "close", "envelope"} {
		t.Run(mode, func(t *testing.T) {
			var down atomic.Bool
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if down.Load() {
					w.WriteHeader(503)
					return
				}
				switch r.URL.Path {
				case "/api/v2/server/handshake":
					json.NewEncoder(w).Encode(map[string]any{"websocket": map[string]any{"enabled": true, "ws_url": "ws://" + r.Host + "/ws"}})
				case "/ws":
					if mode == "upgrade" {
						w.WriteHeader(401)
						return
					}
					up := websocket.Upgrader{}
					ws, e := up.Upgrade(w, r, nil)
					if e != nil {
						return
					}
					defer ws.Close()
					if mode != "first" {
						ws.WriteJSON(map[string]string{"event": "auth.success"})
					}
					if mode == "envelope" {
						ws.WriteJSON(map[string]any{"event": "sync.users", "data": map[string]int{"code": 403}})
					} else if mode == "close" {
						ws.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(1008, "policy"))
					} else {
						ws.WriteJSON(map[string]string{"event": "error"})
					}
				default:
					fixtureJSON(w, r)
				}
			}))
			defer srv.Close()
			c := protectedFixture(t, srv.URL)
			ctx, stop := context.WithTimeout(context.Background(), 700*time.Millisecond)
			defer stop()
			s := New(&c)
			s.kernel = &fakeKernel{}
			if s.Run(ctx) == nil || ctx.Err() != nil {
				t.Error("WS denial did not stop service immediately")
			}
			down.Store(true)
			runFixture(t, c, false)
		})
	}
}
func TestRecoveryRejectsNegativeEnvelopes(t *testing.T) {
	for _, ep := range []string{"config", "user", "handshake", "report"} {
		t.Run(ep, func(t *testing.T) {
			var reject atomic.Bool
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if reject.Load() && strings.HasSuffix(r.URL.Path, "/"+ep) {
					w.Write([]byte(`{"success":false,"code":403,"message":"forbidden"}`))
					return
				}
				fixtureJSON(w, r)
			}))
			defer srv.Close()
			c := protectedFixture(t, srv.URL)
			runFixture(t, c, true)
			reject.Store(true)
			if ep == "report" {
				s, k := meterFixture(t, c)
				k.counts = [2]int64{10, 10}
				s.trackAndEnforce(t.Context())
				if s.sendReport() == nil {
					t.Error("negative ACK cleared batch")
				}
				s.closeOffline()
			} else {
				runFixture(t, c, false)
			}
			srv.Close()
			runFixture(t, c, false)
		})
	}
}
func TestRecoveryProtection(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(fixtureJSON))
	defer srv.Close()
	c := protectedFixture(t, srv.URL)
	d, err := openOffline(&c)
	if err != nil {
		t.Fatal(err)
	}
	if other, e := openOffline(&c); e == nil {
		other.lock.Close()
		t.Error("two writers")
	}
	d.lock.Close()
	runFixture(t, c, true)
	srv.Close()
	b, e := os.ReadFile(d.prefix + ".auth")
	if e != nil {
		t.Fatal(e)
	}
	b[len(b)-1] ^= 1
	if e = os.WriteFile(d.prefix+".auth", b, 0600); e != nil {
		t.Fatal(e)
	}
	runFixture(t, c, false)
	key := c.Offline.KeyFile
	c.Offline.KeyFile = filepath.Join(c.Offline.StateDir, "symlink")
	if e = os.Symlink(key, c.Offline.KeyFile); e != nil {
		t.Fatal(e)
	}
	if other, e := openOffline(&c); e == nil {
		other.lock.Close()
		t.Error("symlink accepted")
	}
	c.Offline.KeyFile = key
	if err = os.Chmod(key, 0644); err != nil {
		t.Fatal(err)
	}
	if other, e := openOffline(&c); e == nil {
		other.lock.Close()
		t.Error("public keyfile accepted")
	}
}

func TestRecoveryExplicitRejection(t *testing.T) {
	for _, body := range []string{`{"error":"Unauthorized"}`, `{"error":"auth.revoked"}`, `{"error":{"code":403}}`, `{"success":false,"message":"Forbidden"}`} {
		var reject atomic.Bool
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if reject.Load() && strings.HasSuffix(r.URL.Path, "/user") {
				w.Write([]byte(body))
				return
			}
			fixtureJSON(w, r)
		}))
		c := protectedFixture(t, srv.URL)
		runFixture(t, c, true)
		reject.Store(true)
		runFixture(t, c, false)
		srv.Close()
		runFixture(t, c, false)
	}
}

func TestRecoveryWrongReplyNode(t *testing.T) {
	var changed atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if changed.Load() && strings.HasSuffix(r.URL.Path, "/handshake") {
			w.Write([]byte(`{"node_id":99}`))
			return
		}
		fixtureJSON(w, r)
	}))
	c := protectedFixture(t, srv.URL)
	runFixture(t, c, true)
	changed.Store(true)
	runFixture(t, c, false)
	srv.Close()
	runFixture(t, c, false)
}
func TestDurableMismatchedAck(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/report") {
			w.Write([]byte(`{"success":true,"report_id":"unrelated"}`))
			return
		}
		fixtureJSON(w, r)
	}))
	defer srv.Close()
	c := protectedFixture(t, srv.URL)
	s, k := meterFixture(t, c)
	defer s.closeOffline()
	k.counts = [2]int64{1, 2}
	s.trackAndEnforce(t.Context())
	if s.sendReport() == nil || s.offline.usage.ID == "" || s.offline.usage.Batch[12] != [2]int64{1, 2} {
		t.Error("unrelated receipt cleared pending traffic")
	}
}
