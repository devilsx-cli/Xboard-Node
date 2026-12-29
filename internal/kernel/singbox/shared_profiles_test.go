package singbox

import (
	"github.com/cedar2025/xboard-node/internal/kernel/dedicated"
	"github.com/cedar2025/xboard-node/internal/model"
	"testing"
)

func TestMachineVisionOnly(t *testing.T) {
	n := model.NodeSpec{ServerPort: 24009, Network: "tcp", Protocol: "vless", Flow: "xtls-rprx-vision", TLS: 2, TLSSettings: map[string]any{"server_name": "localhost"}}
	s := &SingBox{shared: &sharedFront{machine: &dedicated.Machine{}, protocol: "vless", sharedConfig: &sharedConfig{}}}
	if !s.SharedFrontEnabled(&n) {
		t.Fatal("verified Machine Vision not eligible for capability report")
	}
	for _, edit := range []func(*model.NodeSpec){func(n *model.NodeSpec) { n.TLS = 1 }, func(n *model.NodeSpec) { n.Network = "ws" }, func(n *model.NodeSpec) { n.Flow = "xtls-rprx-vision-udp443" }, func(n *model.NodeSpec) { n.Decryption = "extra" }} {
		copy := n
		edit(&copy)
		if s.SharedFrontEnabled(&copy) {
			t.Fatal("unsafe Vision profile eligible")
		}
	}
	s.shared.machine = nil
	if s.SharedFrontEnabled(&n) {
		t.Fatal("legacy profile was widened")
	}
}
