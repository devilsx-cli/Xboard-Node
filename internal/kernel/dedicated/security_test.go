package dedicated

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	cfg "github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/kernel/dedicated/syncapi"
	M "github.com/sagernet/sing/common/metadata"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func fixture(dir string) config {
	return config{Enabled: true, NodeID: 7, ListenPort: 8443, StateDir: dir, SnapshotKey: "fixture", SnapshotURL: "https://tenant.test/api/v1/dedicated-exit/snapshot/7", UsageURL: "https://tenant.test/api/v1/dedicated-exit/usage/7"}
}
func TestTenantBoundLedger(t *testing.T) {
	c := fixture(filepath.Join(t.TempDir(), "state"))
	l, e := openLedger(c)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = openLedger(c); e == nil {
		t.Fatal("duplicate writer")
	}
	l.dir.Close()
	wrong := c
	wrong.SnapshotURL = strings.Replace(c.SnapshotURL, "tenant.test", "tenant.test:444", 1)
	wrong.UsageURL = strings.Replace(c.UsageURL, "tenant.test", "tenant.test:444", 1)
	if other, e := openLedger(wrong); e == nil {
		other.dir.Close()
		t.Fatal("a different panel could drain the original ledger")
	}
	l, e = openLedger(c)
	if e != nil {
		t.Fatal("same panel rejected")
	}
	l.dir.Close()
}
func TestV2CapsAndBindingOwnership(t *testing.T) {
	now := time.Now().Unix()
	speed, quota := int64(0), int64(8)
	b := binding{BindingID: 7, UserID: 2, UUID: "00f42e55-a238-4834-ac09-eda4bc6a3a03", Expires: now + 100, Protocol: "http", Host: "127.0.0.1", Port: 8080, Speed: &speed, Remaining: &quota, Period: "day1"}
	s := snapshot{Version: 2, NodeID: 7, Expires: now + 60, Bindings: []binding{b}}
	if !s.valid(7, now) || s.valid(7, now-1) || s.valid(7, now+60) || s.valid(8, now) {
		t.Fatal("lease boundary")
	}
	l, e := openLedger(fixture(filepath.Join(t.TempDir(), "state")))
	if e != nil {
		t.Fatal(e)
	}
	defer l.dir.Close()
	if l.apply(&s) != nil {
		t.Fatal("accept")
	}
	m := s.Bindings[0].meter
	if m.charge(t.Context(), 5, false) != 5 || l.apply(&s) != nil || m.charge(t.Context(), 7, true) != 3 || m.charge(t.Context(), 1, false) != 0 {
		t.Fatal("quota refilled")
	}
	newer := s
	newer.Bindings = []binding{b}
	newer.Bindings[0].UserID++
	if l.apply(&newer) == nil {
		t.Fatal("owner transfer")
	}
	newer.Bindings[0] = b
	newer.Bindings[0].BindingID++
	if l.apply(&newer) == nil {
		t.Fatal("UUID transfer")
	}
	s.Bindings = []binding{}
	if l.apply(&s) != nil {
		t.Fatal("empty")
	}
	s.Bindings = []binding{b}
	if l.apply(&s) == nil {
		t.Fatal("stale resurrection")
	}
}
func TestRestrictedPairAndTarget(t *testing.T) {
	c := fixture("/x")
	r := Runtime{c: c, panel: "https://tenant.test"}
	if !r.Pair(r.panel, 7, 8443, "other") || r.Pair(r.panel+"/t", 7, 8443, "other") || r.Pair(r.panel, 7, 8444, "other") || r.Pair(r.panel, 7, 8443, c.SnapshotKey) || r.Pair(r.panel, 6, 8443, "other") {
		t.Fatal("scope")
	}
	r.c.OfflineSS2022 = true
	if r.Pair(r.panel, 7, 8443, "other") {
		t.Fatal("shared offline")
	}
	for _, h := range []string{"sp.udp-over-tcp.arpa", "SP.Mux.Sing-box.arpa", "v1.mux.cool", "v1.rvs.cool"} {
		if targetAllowed(M.ParseSocksaddrHostPort(h, 80)) {
			t.Fatal("transport escape")
		}
	}
	f := filepath.Join(t.TempDir(), "file")
	os.WriteFile(f, []byte(`{"node_id":7}`), 0600)
	var v config
	if !PrivateJSON(f, &v) {
		t.Fatal("private file")
	}
	os.Chmod(f, 0644)
	if PrivateJSON(f, &v) {
		t.Fatal("exposed file")
	}
	var s snapshot
	for _, j := range []string{`{"node_id":7,"node_id":7}`, `{"node_id":null}`, `{"version":2,"extra":1}`, `{"VERSION":2}`} {
		if syncapi.StrictJSON([]byte(j), &s) == nil {
			t.Fatal("invalid schema")
		}
	}
}
func TestSocksCannotDowngrade(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	context.AfterFunc(ctx, func() { a.Close() })
	done := make(chan struct{})
	go func() { defer close(done); buf := make([]byte, 3); b.Read(buf); b.Write([]byte{5, 0}) }()
	_, e := handshake(a, binding{Protocol: "socks", Username: "fake", Password: "fake"}, M.ParseSocksaddr("example.test:443"))
	<-done
	if e == nil || ctx.Err() != nil {
		t.Fatal("downgrade")
	}
}

func TestLegacyNeedsReviewedExactPreimage(t *testing.T) {
	c := fixture(filepath.Join(t.TempDir(), "state"))
	l, e := openLedger(c)
	if e != nil {
		t.Fatal(e)
	}
	l.dir.Close()
	path := filepath.Join(c.StateDir, "ledger.json")
	raw, e := os.ReadFile(path)
	if e != nil {
		t.Fatal(e)
	}
	var env envelope
	_ = json.Unmarshal(raw, &env)
	var old map[string]any
	_ = json.Unmarshal(env.Payload, &old)
	delete(old, "Origin")
	env.Payload, _ = json.Marshal(old)
	env.Checksum = sha256.Sum256(env.Payload)
	raw, _ = json.Marshal(env)
	if os.WriteFile(path, raw, 0600) != nil {
		t.Fatal("write legacy")
	}
	for _, v := range []string{"", strings.Repeat("0", 64)} {
		t.Setenv("XBOARD_DEDICATED_LEGACY_SHA256", v)
		if other, e := openLedger(c); e == nil {
			other.dir.Close()
			t.Fatal("unscoped migration accepted")
		}
	}
	t.Setenv("XBOARD_DEDICATED_LEGACY_SHA256", fmt.Sprintf("%x", sha256.Sum256(raw)))
	l, e = openLedger(c)
	if e != nil {
		t.Fatal(e)
	}
	l.dir.Close()
	t.Setenv("XBOARD_DEDICATED_LEGACY_SHA256", "")
	l, e = openLedger(c)
	if e != nil {
		t.Fatal(e)
	}
	l.dir.Close()
}

func TestCannotForwardUnpublishedSlot(t *testing.T) {
	p, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	u, d := int64(0), int64(20)
	l, err := openLedger(fixture(filepath.Join(t.TempDir(), "state")))
	if err != nil {
		t.Fatal(err)
	}
	defer l.dir.Close()
	b := binding{BindingID: 7, UserID: 77, UUID: "a6163a42-f9c7-441a-a922-200d141e94f1", Expires: time.Now().Unix() + 60, Protocol: "http", Host: "127.0.0.1", Port: p.Addr().(*net.TCPAddr).Port, Speed: &u, Remaining: &d, Period: "day"}
	snap := snapshot{Version: 2, NodeID: 7, Expires: b.Expires, Bindings: []binding{b}}
	if l.apply(&snap) != nil {
		t.Fatal("apply")
	}
	h := &slot{ctx: t.Context(), b: snap.Bindings[0]}
	h.end.Store(b.Expires)
	r := &Runtime{ids: map[string]*slot{b.UUID: h}, core: "singbox"}
	client, peer := net.Pipe()
	defer client.Close()
	defer peer.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	_ = r.serve(ctx, h, b.UUID, 7, 77, client, M.ParseSocksaddr("example.test:443"), nil)
	p.(*net.TCPListener).SetDeadline(time.Now().Add(70 * time.Millisecond))
	if c, e := p.Accept(); e == nil {
		c.Close()
		t.Fatal("unpublished slot reached the proxy")
	}
}

// Exercise the real startup gate without opening a listener or contacting a panel.
func TestFixedBindingPreconditions(t *testing.T) {
	const controlEnv = "XBOARD_DEDICATED_FILE"
	const ssEnv = "XBOARD_DEDICATED_SS_FILE"
	for _, k := range []string{controlEnv, ssEnv, "XBOARD_DEDICATED_LISTEN", "XBOARD_SHARED_FRONT_FILE"} {
		t.Setenv(k, "")
	}
	d := t.TempDir()
	write := func(name string, v any) string {
		t.Helper()
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(d, name)
		if err := os.WriteFile(path, b, 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	control := fixture(filepath.Join(d, "state"))
	ss := ssConfig{Listen: "127.0.0.1:8444", Target: "127.0.0.1:8443", SnapshotURL: control.SnapshotURL, SnapshotKey: control.SnapshotKey, ServerKey: base64.StdEncoding.EncodeToString([]byte("test-only-16byte"))}
	ordinary := cfg.Config{Panel: cfg.PanelConfig{URL: "https://tenant.test/", NodeID: 7, NodeType: "shadowsocks", Token: "ordinary-fixture"}, Kernel: cfg.KernelConfig{Type: "singbox"}}
	bind := func(nodes ...*cfg.Config) (*Runtime, error) {
		ctx, err := Bind(t.Context(), nodes)
		return From(ctx), err
	}
	if rt, err := bind(&ordinary); err != nil || rt != nil {
		t.Fatal("ordinary install must not auto-pair")
	}
	t.Setenv(controlEnv, write("control.json", control))
	if _, err := bind(&ordinary); err == nil {
		t.Fatal("accepted missing SS pair")
	}
	t.Setenv(ssEnv, write("ss.json", ss))
	for _, core := range []string{"singbox", "xray"} {
		node := ordinary
		node.Kernel.Type = core
		if rt, err := bind(&node); err != nil || rt == nil || !rt.Matches(&node) || rt.core != core {
			t.Fatalf("rejected valid %s pair: %v", core, err)
		}
	}
	if _, err := bind(&ordinary, &ordinary); err == nil {
		t.Fatal("accepted duplicate pair")
	}
	for name, alter := range map[string]func(*cfg.Config){
		"other panel":        func(v *cfg.Config) { v.Panel.URL = "https://tenant.test:444" },
		"other node":         func(v *cfg.Config) { v.Panel.NodeID++ },
		"automatic protocol": func(v *cfg.Config) { v.Panel.NodeType = "" },
		"reused secret":      func(v *cfg.Config) { v.Panel.Token = control.SnapshotKey },
		"ordinary offline":   func(v *cfg.Config) { v.Offline = &cfg.OfflineConfig{} },
		"custom route":       func(v *cfg.Config) { v.Kernel.CustomRoute = []map[string]any{{}} },
	} {
		bad := ordinary
		alter(&bad)
		if _, err := bind(&bad); err == nil {
			t.Errorf("accepted %s", name)
		}
	}
	for name, alter := range map[string]func(*ssConfig){
		"wildcard":            func(v *ssConfig) { v.Listen = "0.0.0.0:8444" },
		"non-loopback target": func(v *ssConfig) { v.Target = "192.0.2.5:8443" },
		"other port":          func(v *ssConfig) { v.Target = "127.0.0.1:8445" },
		"snapshot mismatch":   func(v *ssConfig) { v.SnapshotKey = "other" },
	} {
		bad := ss
		alter(&bad)
		write("ss.json", bad)
		if _, err := bind(&ordinary); err == nil {
			t.Errorf("accepted %s", name)
		}
	}
	control.OfflineTenant = strings.Repeat("a", 32)
	control.OfflineSeconds = 60
	control.OfflineSS2022 = true
	control.SnapshotKey = strings.Repeat("b", 64)
	write("control.json", control)
	t.Setenv("XBOARD_DEDICATED_LISTEN", "127.0.0.1:8443")
	if _, err := bind(&ordinary); err == nil {
		t.Fatal("mixed V2 and V3 pairing")
	}
	t.Setenv(ssEnv, "")
	if rt, err := bind(&ordinary); err != nil || rt == nil || !rt.c.v3() {
		t.Fatalf("rejected valid V3 pair: %v", err)
	}
	t.Setenv("XBOARD_SHARED_FRONT_FILE", filepath.Join(d, "other"))
	if _, err := bind(&ordinary); err == nil {
		t.Fatal("accepted shared V3 pairing")
	}
}
