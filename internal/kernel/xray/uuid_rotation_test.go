package xray

import (
	"context"
	"net"
	"testing"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/model"
)

func TestUUIDRotationReplacesTheRuntimeAccountWithoutRestarting(t *testing.T) {
	for _, protocol := range []string{"vless", "vmess"} {
		t.Run(protocol, func(t *testing.T) {
			listener, err := net.Listen("tcp4", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			port := listener.Addr().(*net.TCPAddr).Port
			listener.Close()

			spec := &model.NodeSpec{Protocol: protocol, ListenIP: "127.0.0.1", ServerPort: port, Network: "tcp"}
			old := model.UserSpec{ID: 1, UUID: "11111111-1111-4111-8111-111111111111"}
			rotated := model.UserSpec{ID: old.ID, UUID: "22222222-2222-4222-8222-222222222222"}
			other := model.UserSpec{ID: 2, UUID: "33333333-3333-4333-8333-333333333333"}
			x := New(config.KernelConfig{Type: "xray"})
			if err := x.Start(spec, []model.UserSpec{old, other}, kernel.TLSCert{}); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(x.Stop)
			instance := x.instance
			manager, err := x.getUserManager()
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			oldAccount := manager.GetUser(ctx, userEmail(old.ID))
			otherAccount := manager.GetUser(ctx, userEmail(other.ID))
			if oldAccount == nil || otherAccount == nil {
				t.Fatal("both initial accounts must be present")
			}
			expected, err := toMemoryUser(protocol, spec, rotated)
			if err != nil {
				t.Fatal(err)
			}

			added, removed, err := x.UpdateUsers([]model.UserSpec{rotated, other})
			if err != nil || added != 1 || removed != 1 {
				t.Fatalf("UUID rotation: added=%d removed=%d err=%v", added, removed, err)
			}
			if x.instance != instance {
				t.Fatal("UUID rotation restarted xray")
			}
			current := manager.GetUser(ctx, userEmail(rotated.ID))
			if current == nil || !current.Account.Equals(expected.Account) || current.Account.Equals(oldAccount.Account) {
				t.Fatal("runtime account did not replace the old UUID")
			}
			if manager.GetUser(ctx, userEmail(other.ID)) != otherAccount {
				t.Fatal("an unrelated account was replaced")
			}
		})
	}
}
