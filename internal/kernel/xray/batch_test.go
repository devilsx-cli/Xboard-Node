package xray

import (
	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/model"
	"net"
	"testing"
)

func batchFixture(t *testing.T) *Xray {
	t.Helper()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	x := New(config.KernelConfig{Type: "xray", LogLevel: "error", ConfigDir: t.TempDir()})
	if err := x.Start(&model.NodeSpec{Protocol: "vless", ServerPort: port, Network: "tcp"}, []model.UserSpec{{ID: 1, UUID: "10000000-2222-4444-8888-000000000001"}}, kernel.TLSCert{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(x.Stop)
	return x
}
func TestBatchInvalidAccount(t *testing.T) {
	x := batchFixture(t)
	um, err := x.getUserManager()
	if err != nil {
		t.Fatal(err)
	}
	good := model.UserSpec{ID: 2, UUID: "20000000-2222-4444-8888-000000000002"}
	n, err := x.AddUsers([]model.UserSpec{good, {ID: 3, UUID: ""}})
	if err == nil || n != 0 || len(x.users) != 1 || um.GetUser(t.Context(), userEmail(2)) != nil {
		t.Fatalf("partial apply: n=%d, err=%v, tracked=%d", n, err, len(x.users))
	}
	if n, err := x.AddUsers([]model.UserSpec{good}); err != nil || n != 1 || um.GetUser(t.Context(), userEmail(2)) == nil {
		t.Fatal("retry failed")
	}
}
func TestBatchRejectByManager(t *testing.T) {
	x := batchFixture(t)
	um, err := x.getUserManager()
	if err != nil {
		t.Fatal(err)
	}
	u2 := model.UserSpec{ID: 2, UUID: "20000000-2222-4444-8888-000000000002"}
	u3 := model.UserSpec{ID: 3, UUID: "30000000-2222-4444-8888-000000000003"}
	occupied := model.UserSpec{ID: 3, UUID: "40000000-2222-4444-8888-000000000004"}
	existing, err := toMemoryUser("vless", x.nodeConfig, occupied)
	if err != nil || um.AddUser(t.Context(), existing) != nil {
		t.Fatal("fixture")
	}
	n, err := x.AddUsers([]model.UserSpec{u2, u3})
	if err == nil || n != 0 || len(x.users) != 1 || um.GetUser(t.Context(), userEmail(2)) != nil || um.GetUser(t.Context(), userEmail(3)) == nil {
		t.Fatalf("failed batch leaked state, n=%d err=%v", n, err)
	}
	old := x.users[0]
	_, _, err = x.UpdateUsers([]model.UserSpec{u2, u3})
	if err == nil || len(x.users) != 1 || um.GetUser(t.Context(), userEmail(2)) != nil || um.GetUser(t.Context(), userEmail(3)) == nil || um.GetUser(t.Context(), userEmail(old.ID)) == nil {
		t.Fatal("full fallback left a partial set")
	}
	if err := um.RemoveUser(t.Context(), userEmail(3)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := x.UpdateUsers([]model.UserSpec{u2, u3}); err != nil {
		t.Fatal(err)
	}
	if err := um.RemoveUser(t.Context(), userEmail(3)); err != nil {
		t.Fatal(err)
	}
	if _, err := x.RemoveUsers([]model.UserSpec{u3}); err == nil || len(x.users) != 2 {
		t.Fatal("removal failure hidden")
	}
}
func TestBatchReloadAfterDelta(t *testing.T) {
	x := batchFixture(t)
	old := x.instance
	original := append([]model.UserSpec(nil), x.users...)
	extra := model.UserSpec{ID: 2, UUID: "20000000-2222-4444-8888-000000000002"}
	if _, err := x.AddUsers([]model.UserSpec{extra}); err != nil {
		t.Fatal(err)
	}
	if err := x.Reload(x.nodeConfig, original, x.tls); err != nil {
		t.Fatal(err)
	}
	um, err := x.getUserManager()
	if err != nil {
		t.Fatal(err)
	}
	if um.GetUser(t.Context(), userEmail(2)) != nil {
		t.Fatal("stale restart hash left deleted user active")
	}
	if err := x.Reload(x.nodeConfig, append(original, extra), x.tls); err != nil || x.instance != old || um.GetUser(t.Context(), userEmail(2)) == nil {
		t.Fatal("same-config reload should use the running manager")
	}
}
