//go:build linux

package service

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/controlplane"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/gorilla/websocket"
)

func TestBoundedStaleEvents(t *testing.T) {
	var phase atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/server/handshake":
			json.NewEncoder(w).Encode(map[string]any{"websocket": map[string]any{"enabled": true, "ws_url": "ws://" + r.Host + "/ws"}})
		case "/ws":
			u := websocket.Upgrader{}
			c, e := u.Upgrade(w, r, nil)
			if e != nil {
				return
			}
			defer c.Close()
			c.WriteJSON(map[string]string{"event": "auth.success"})
			phase.Store(1)
			for _, ev := range []struct{ ts, id, limit int }{{22, 7, 4}, {21, 7, 8}, {23, 8, 9}} {
				c.WriteJSON(map[string]any{"event": "sync.users", "timestamp": ev.ts, "data": map[string]any{"node_id": ev.id, "users": []map[string]any{{"id": 12, "uuid": fixtureUUID, "speed_limit": ev.limit, "device_limit": 1}}}})
			}
			for {
				if _, _, e = c.ReadMessage(); e != nil {
					return
				}
			}
		case "/api/v1/server/UniProxy/user":
			if phase.Load() > 0 {
				w.WriteHeader(503)
				return
			}
			fixtureJSON(w, r)
		default:
			fixtureJSON(w, r)
		}
	}))
	defer srv.Close()
	c := protectedFixture(t, srv.URL)
	ctx, stop := context.WithTimeout(context.Background(), 400*time.Millisecond)
	defer stop()
	s := New(&c)
	s.kernel = &fakeKernel{}
	if e := s.Run(ctx); e != nil {
		t.Fatal(e)
	}
	if len(s.lastUsers) != 1 || s.lastUsers[0].SpeedLimit != 4 {
		t.Fatal("older or wrong-node WS response replaced newer limits")
	}
}
func TestBoundedStaleRESTAfterWS(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(fixtureJSON))
	defer srv.Close()
	c := protectedFixture(t, srv.URL)
	s, _ := meterFixture(t, c)
	defer s.closeOffline()
	if err := s.saveAuthority(); err != nil {
		t.Fatal(err)
	}
	o := s.offline
	stamp := o.auth.Issued
	old := reconciliation{revision: o.revision, snapshot: controlplane.Snapshot{Config: s.lastConfig, Users: s.lastUsers}}
	users := []model.UserSpec{{ID: 12, UUID: "33333333-1111-4111-8111-111111111111", SpeedLimit: 1, DeviceLimit: 1}}
	if err := s.acceptOfflineEvent(t.Context(), controlplane.Event{Type: controlplane.EventSyncUsers, Users: users}); err != nil {
		t.Fatal(err)
	}
	if err := s.acceptReconciliation(t.Context(), old); err != nil {
		t.Fatal(err)
	}
	if s.lastUsers[0] != users[0] || !stamp.Equal(o.auth.Issued) {
		t.Fatal("stale poll or WS-only renewal")
	}
}
func TestBoundedHandshakeFailureDoesNotHideRevocation(t *testing.T) {
	var phase atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if phase.Load() == 2 {
			w.WriteHeader(503)
			return
		}
		if phase.Load() == 1 {
			switch filepath.Base(r.URL.Path) {
			case "handshake":
				w.WriteHeader(503)
				return
			case "user":
				w.Write([]byte(`{"users":[]}`))
				return
			}
		}
		fixtureJSON(w, r)
	}))
	defer srv.Close()
	c := protectedFixture(t, srv.URL)
	runFixture(t, c, true)
	phase.Store(1)
	runFixture(t, c, false)
	phase.Store(2)
	runFixture(t, c, false)
}
func TestBoundedPartialCannotRenewOrAdd(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(fixtureJSON))
	defer srv.Close()
	c := protectedFixture(t, srv.URL)
	s, _ := meterFixture(t, c)
	defer s.closeOffline()
	if err := s.saveAuthority(); err != nil {
		t.Fatal(err)
	}
	issued := s.offline.auth.Issued
	users := append([]model.UserSpec{{ID: 25, UUID: "added"}}, s.lastUsers...)
	if err := s.acceptReconciliation(t.Context(), reconciliation{snapshot: controlplane.Snapshot{Users: users}, err: context.DeadlineExceeded}); err != nil {
		t.Fatal(err)
	}
	if !issued.Equal(s.offline.auth.Issued) || len(s.lastUsers) != 1 || s.lastUsers[0].ID != 12 {
		t.Fatal("partial response elevated authority")
	}
}

func TestBoundedReplayOfRevokedAuthorization(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(fixtureJSON))
	defer srv.Close()
	c := protectedFixture(t, srv.URL)
	s, _ := meterFixture(t, c)
	if err := s.saveAuthority(); err != nil {
		t.Fatal(err)
	}
	path := s.offline.prefix + ".auth"
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.revoke(t.Context()); err != nil {
		t.Fatal(err)
	}
	s.closeOffline()
	srv.Close()
	if err = os.WriteFile(path, b, 0600); err != nil {
		t.Fatal(err)
	}
	runFixture(t, c, false)
}
func TestBoundedReducedLeaseAcrossRestarts(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(fixtureJSON))
	c := protectedFixture(t, srv.URL)
	runFixture(t, c, true)
	srv.Close()
	read := func() authority {
		d, err := openOffline(&c)
		if err != nil {
			t.Fatal(err)
		}
		defer d.lock.Close()
		var a authority
		if err = d.read(".auth", &a); err != nil {
			t.Fatal(err)
		}
		return a
	}
	first := read()
	c.Offline.MaxAge = time.Hour
	runFixture(t, c, true)
	c.Offline.MaxAge = 24 * time.Hour
	runFixture(t, c, true)
	last := read()
	if !last.Issued.Equal(first.Issued) || !last.Until.Equal(first.Issued.Add(time.Hour)) {
		t.Fatal("restart or config increase renewed authority")
	}
}
func TestBoundedRollbackOnRejectedReplacement(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(fixtureJSON))
	defer srv.Close()
	c := protectedFixture(t, srv.URL)
	s, k := meterFixture(t, c)
	if err := s.saveAuthority(); err != nil {
		t.Fatal(err)
	}
	k.updateErr = context.Canceled
	k.startErr = context.Canceled
	if err := s.acceptOfflineEvent(t.Context(), controlplane.Event{Type: controlplane.EventSyncUsers, Users: []model.UserSpec{{ID: 13, UUID: "replacement"}}}); err != nil {
		t.Fatal(err)
	}
	if k.running || len(s.lastUsers) != 0 {
		t.Fatal("rollback revived revoked identity")
	}
	s.closeOffline()
	srv.Close()
	runFixture(t, c, false)
}

func TestBoundedReplacementRestrictsBeforeChangingConfig(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(fixtureJSON))
	defer srv.Close()
	c := protectedFixture(t, srv.URL)
	s, k := meterFixture(t, c)
	defer s.closeOffline()
	if err := s.saveAuthority(); err != nil {
		t.Fatal(err)
	}
	oldID := s.lastUsers[0].ID
	k.onUpdateUsers = func(users []model.UserSpec) {
		if k.reloadCalls != 0 {
			t.Error("reloaded replacement configuration with revoked credentials")
		}
		for _, u := range users {
			if u.ID == oldID {
				t.Error("old roster survived revocation")
			}
		}
	}
	cfg := *s.lastConfig
	cfg.ServerPort++
	next := []model.UserSpec{{ID: 13, UUID: "new-user"}}
	if err := s.acceptReconciliation(t.Context(), reconciliation{revision: s.offline.revision, snapshot: controlplane.Snapshot{Config: &cfg, Users: next}}); err != nil {
		t.Fatal(err)
	}
	if !k.running || len(s.lastUsers) != 1 || s.lastUsers[0] != next[0] || s.lastConfig.ServerPort != cfg.ServerPort {
		t.Fatal("new grant not installed")
	}
	k.Stop()
	if err := s.revoke(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(s.lastUsers) != 0 {
		t.Error("stopped kernel retained revoked permissions for a future reload")
	}
}
