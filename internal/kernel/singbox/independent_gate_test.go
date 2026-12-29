package singbox

import (
	"encoding/json"
	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/model"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestIndependentPairingBoundary(t *testing.T) {
	const base = "https://panel.invalid:8443/tenant"
	dir := t.TempDir()
	p := filepath.Join(dir, "front.json")
	t.Setenv("XBOARD_SHARED_FRONT_FILE", "")
	t.Setenv("XBOARD_INDEPENDENT_FRONT_FILE", p)
	for _, proto := range []string{"anytls", "vless", "shadowsocks"} {
		key := strings.Repeat("a", 64)
		raw, _ := json.Marshal(map[string]any{"node_id": 8, "front_id": 19, "panel_url": base, "pair_key": key, "state_dir": filepath.Join(dir, "state"), "protocol": proto})
		if err := os.WriteFile(p, raw, 0600); err != nil {
			t.Fatal(err)
		}
		spec := model.NodeSpec{Protocol: proto, ServerPort: 443, Network: "tcp", TLS: 1, TLSSettings: map[string]any{}}
		if proto == "vless" {
			spec.TLS = 2
		}
		if proto == "shadowsocks" {
			spec.TLS = 0
			spec.Cipher = "2022-blake3-aes-128-gcm"
			spec.ServerKey = "test"
		}
		cfg := config.Config{Panel: config.PanelConfig{NodeID: 19, NodeType: proto, URL: base + "/", Token: "ordinary"}}
		sb := SingBox{}
		sb.AttachShared(&cfg, nil)
		if !sb.SharedFrontEnabled(&spec) {
			t.Fatal("exact pair rejected", proto)
		}
		for _, change := range []func(*config.Config){func(x *config.Config) { x.Panel.URL = "https://panel.invalid:8443/other" }, func(x *config.Config) { x.Panel.URL = "https://panel.invalid/tenant" }, func(x *config.Config) { x.Panel.NodeID++ }, func(x *config.Config) { x.Panel.Token = key }, func(x *config.Config) { x.Offline = &config.OfflineConfig{} }} {
			x := cfg
			change(&x)
			other := SingBox{}
			other.AttachShared(&x, nil)
			if other.shared != nil {
				t.Error("mismatched instance attached", proto)
			}
		}
		if proto == "vless" {
			spec.Flow = "xtls-rprx-vision"
		} else if proto == "anytls" {
			spec.Network = "ws"
		} else {
			spec.Plugin = "obfs"
		}
		if sb.SharedFrontEnabled(&spec) {
			t.Fatal("unsafe mode enabled", proto)
		}
	}
}
