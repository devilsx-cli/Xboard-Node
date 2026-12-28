//go:build linux

package service

import (
	"bytes"
	"context"
	"crypto/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/controlplane"
	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/model"
)

const fixtureUUID = "73f29ba3-02cb-4128-b401-3879d14be833"

func protectedFixture(t *testing.T, url string) config.Config {
	t.Helper()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	key := make([]byte, 32)
	rand.Read(key)
	path := filepath.Join(dir, "key")
	if err := os.WriteFile(path, key, 0600); err != nil {
		t.Fatal(err)
	}
	return config.Config{Panel: config.PanelConfig{URL: url, Token: "lab-only-ordinary", NodeID: 7, NodeType: "vless"},
		Node:    config.NodeConfig{PullInterval: 1, PushInterval: 5, TrackInterval: 1, DeviceReportInterval: 2},
		WS:      config.WSConfig{DiscoveryInterval: 3, BackoffInitial: 1, BackoffMax: 2, StatusInterval: 1},
		Kernel:  config.KernelConfig{Type: "singbox", ConfigDir: dir, LogLevel: "error"},
		Offline: &config.OfflineConfig{MaxAge: 24 * time.Hour, StateDir: dir, KeyFile: path}}
}
func fixtureJSON(w http.ResponseWriter, r *http.Request) {
	switch filepath.Base(r.URL.Path) {
	case "config":
		w.Write([]byte(`{"protocol":"vless","node_id":7,"server_port":32100,"network":"tcp","tls_settings":{"private_key":"lab-sensitive-fixture"}}`))
	case "user":
		w.Write([]byte(`{"users":[{"id":12,"uuid":"` + fixtureUUID + `","speed_limit":8,"device_limit":1}]}`))
	default:
		w.Write([]byte(`{}`))
	}
}

type inspectKernel struct {
	fakeKernel
	started chan []model.UserSpec
}

func (k *inspectKernel) Start(_ *model.NodeSpec, u []model.UserSpec, _ kernel.TLSCert) error {
	k.running = true
	k.started <- u
	return nil
}
func runFixture(t *testing.T, c config.Config, want bool) {
	t.Helper()
	s := New(&c)
	k := &inspectKernel{started: make(chan []model.UserSpec, 1)}
	s.kernel = k
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	var err error
	select {
	case err = <-done:
		if want {
			t.Fatalf("startup failed: %v", err)
		}
		return
	case <-time.After(450 * time.Millisecond):
		if want {
			t.Fatal("no authorized listener")
		}
	case u := <-k.started:
		if !want || len(u) != 1 || u[0].UUID != fixtureUUID {
			t.Error("unexpected authorization")
		}
	}
	cancel()
	if err = <-done; err != nil && want {
		t.Fatal(err)
	}
	if k.startCalls > 1 || (!want && len(k.started) > 0) {
		t.Error("unexpected start")
	}
	if want {
		if l := k.speedLimitFunc(fixtureUUID); l == nil || l.Limit() != 1000000 {
			t.Error("speed not restored")
		}
		if n, ok := k.deviceLimitFunc(fixtureUUID); !ok || n != 1 {
			t.Error("device policy not restored")
		}
	}
}
func TestOfflineRestart(t *testing.T) {
	var down atomic.Bool
	panel := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if down.Load() {
			w.WriteHeader(503)
			return
		}
		fixtureJSON(w, r)
	}))
	defer panel.Close()
	c := protectedFixture(t, panel.URL)
	runFixture(t, c, true)
	down.Store(true)
	runFixture(t, c, true)
	entries, e := os.ReadDir(c.Offline.StateDir)
	if e != nil {
		t.Fatal(e)
	}
	for _, f := range entries {
		p := filepath.Join(c.Offline.StateDir, f.Name())
		if f.IsDir() {
			continue
		}
		b, e := os.ReadFile(p)
		if e != nil {
			t.Fatal(e)
		}
		for _, secret := range []string{c.Panel.Token, fixtureUUID, "lab-sensitive-fixture"} {
			if bytes.Contains(b, []byte(secret)) {
				t.Fatal("state leaked secret")
			}
		}
		if info, _ := f.Info(); info.Mode().Perm()&0077 != 0 {
			t.Error("insecure mode")
		}
	}
	for _, modify := range []func(*config.Config){func(n *config.Config) { n.Panel.NodeID++ }, func(n *config.Config) { n.Panel.URL += "/tenant" }, func(n *config.Config) { n.Panel.Token += "x" }, func(n *config.Config) { n.Panel.NodeType = "vmess" }, func(n *config.Config) { n.Kernel.Type = "xray" }, func(n *config.Config) { n.Offline = nil }} {
		bad := c
		modify(&bad)
		runFixture(t, bad, false)
	}
}

func TestOfflineAge(t *testing.T) {
	issued := time.Unix(1900000000, 0)
	a := authority{Issued: issued, Until: issued.Add(24 * time.Hour), Config: &model.NodeSpec{}, Users: []model.UserSpec{{ID: 1}}}
	for _, v := range []struct {
		elapsed, ttl time.Duration
		valid        bool
	}{
		{-1, 24 * time.Hour, false}, {24*time.Hour - 1, 24 * time.Hour, true}, {24 * time.Hour, 24 * time.Hour, false}, {24*time.Hour + 1, 24 * time.Hour, false}, {time.Hour, time.Hour, false}, {25 * time.Hour, 48 * time.Hour, false}} {
		if (a.remaining(issued.Add(v.elapsed), v.ttl) > 0) != v.valid {
			t.Fatalf("bad lease at %v", v.elapsed)
		}
	}
}
func TestOfflineClockSameBoot(t *testing.T) {
	issued := time.Unix(1900000000, 0)
	a := authority{Issued: issued, Until: issued.Add(24 * time.Hour), Boot: "A", BootAt: time.Hour, Config: &model.NodeSpec{}, Users: []model.UserSpec{{ID: 1}}}
	for _, age := range []time.Duration{24*time.Hour - 1, 24 * time.Hour, 24*time.Hour + 1} {
		if (a.left(issued.Add(time.Second), 24*time.Hour, "A", a.BootAt+age) > 0) != (age < 24*time.Hour) {
			t.Fatal("wall rollback renewed lease across process restart")
		}
	}
}
func TestOfflineDeadline(t *testing.T) {
	var down atomic.Bool
	panel := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if down.Load() {
			w.WriteHeader(503)
			return
		}
		fixtureJSON(w, r)
	}))
	defer panel.Close()
	c := protectedFixture(t, panel.URL)
	c.Offline.MaxAge = time.Second
	c.Node.PullInterval = 60
	c.Node.TrackInterval = 60
	runFixture(t, c, true)
	down.Store(true)
	s := New(&c)
	k := &inspectKernel{started: make(chan []model.UserSpec, 1)}
	s.kernel = k
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	select {
	case <-k.started:
	case <-time.After(time.Second):
		t.Fatal("failed to restore")
	}
	time.Sleep(1150 * time.Millisecond)
	// No listener and no resurrectable authorization at or after the limit.
	stop()
	<-done
	if k.updateCalls == 0 || len(s.lastUsers) != 0 {
		t.Error("deadline left authorization active")
	}
	files, _ := filepath.Glob(filepath.Join(c.Offline.StateDir, "*.auth"))
	if len(files) > 0 {
		t.Error("expired authorization is still on disk")
	}
	runFixture(t, c, false)
}
func TestOfflineClockRollback(t *testing.T) {
	panel := httptest.NewServer(http.HandlerFunc(fixtureJSON))
	c := protectedFixture(t, panel.URL)
	runFixture(t, c, true)
	panel.Close()
	disk, err := openOffline(&c)
	if err != nil {
		t.Fatal(err)
	}
	var a authority
	if err = disk.read(".auth", &a); err != nil {
		t.Fatal(err)
	}
	// Simulate a clock jump backwards, incl. the case where wall time stays
	// just after issuance but elapsed boot time has already consumed the lease.
	a.Issued = time.Now().Add(time.Hour)
	a.Until = a.Issued.Add(24 * time.Hour)
	if err = disk.write(".auth", a); err != nil {
		t.Fatal(err)
	}
	disk.lock.Close()
	runFixture(t, c, false)
	files, _ := filepath.Glob(filepath.Join(c.Offline.StateDir, "*.auth"))
	if len(files) > 0 {
		t.Error("rollback must permanently disarm the cached authority")
	}
}

func TestOfflineDenied(t *testing.T) {
	for _, endpoint := range []string{"handshake", "config", "user", "report"} {
		t.Run(endpoint, func(t *testing.T) {
			var phase atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if phase.Load() == 2 {
					w.WriteHeader(503)
					return
				}
				if phase.Load() == 1 && filepath.Base(r.URL.Path) == endpoint {
					w.WriteHeader(http.StatusForbidden)
					return
				}
				fixtureJSON(w, r)
			}))
			defer srv.Close()
			c := protectedFixture(t, srv.URL)
			runFixture(t, c, true)
			phase.Store(1)
			if endpoint != "report" {
				runFixture(t, c, false)
			} else {
				s := New(&c)
				k := &inspectKernel{started: make(chan []model.UserSpec, 1)}
				s.kernel = k
				ctx, stop := context.WithCancel(context.Background())
				done := make(chan error, 1)
				go func() { done <- s.Run(ctx) }()
				select {
				case <-k.started:
				case <-time.After(time.Second):
					stop()
					t.Fatal("missing listener")
				}
				stop()
				<-done
			}
			phase.Store(2)
			runFixture(t, c, false)
		})
	}
}
func TestOfflineNodeMismatch(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if filepath.Base(r.URL.Path) == "config" {
			w.Write([]byte(`{"protocol":"vless","node_id":8,"server_port":33211}`))
			return
		}
		fixtureJSON(w, r)
	}))
	defer srv.Close()
	runFixture(t, protectedFixture(t, srv.URL), false)
}
func TestOfflineRevocation(t *testing.T) {
	for _, mode := range []string{"ws-remove", "ws-empty", "rest-empty", "rest-empty-config-down"} {
		t.Run(mode, func(t *testing.T) {
			var phase atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if phase.Load() == 2 {
					w.WriteHeader(503)
					return
				}
				if phase.Load() == 1 && filepath.Base(r.URL.Path) == "user" {
					w.Write([]byte(`{"users":[]}`))
					return
				}
				if phase.Load() == 1 && mode == "rest-empty-config-down" && filepath.Base(r.URL.Path) == "config" {
					w.WriteHeader(503)
					return
				}
				fixtureJSON(w, r)
			}))
			defer srv.Close()
			c := protectedFixture(t, srv.URL)
			s := New(&c)
			k := &inspectKernel{started: make(chan []model.UserSpec, 1)}
			s.kernel = k
			ctx, stop := context.WithCancel(context.Background())
			defer stop()
			done := make(chan error, 1)
			go func() { done <- s.Run(ctx) }()
			select {
			case <-k.started:
			case <-time.After(time.Second):
				t.Fatal("listener missing")
			}
			phase.Store(1)
			switch mode {
			case "ws-remove":
				s.wsEvents <- controlplane.Event{Type: controlplane.EventSyncUserDelta, DeltaAction: "remove", DeltaUsers: []model.UserSpec{{ID: 12}}}
			case "ws-empty":
				s.wsEvents <- controlplane.Event{Type: controlplane.EventSyncUsers, Users: []model.UserSpec{}}
			default:
				s.wsStatusCh <- controlplane.StatusChange{Connected: true}
			}
			deadline := time.Now().Add(700 * time.Millisecond)
			for time.Now().Before(deadline) {
				{
					_, ok := s.limiter.GetDeviceLimitByUUID(fixtureUUID)
					if !ok {
						break
					}
				}
				time.Sleep(5 * time.Millisecond)
			}
			stop()
			<-done
			if len(s.lastUsers) != 0 {
				t.Error("explicit revocation ignored")
			}
			phase.Store(2)
			runFixture(t, c, false)
		})
	}
}
