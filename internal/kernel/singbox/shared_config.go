package singbox

import (
	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/kernel/dedicated"
	"github.com/cedar2025/xboard-node/internal/kernel/dedicated/syncapi"
	"github.com/cedar2025/xboard-node/internal/model"
	"net"
	"os"
	"strings"
)

type sharedConfig struct {
	NodeID      int    `json:"node_id"`
	FrontID     int    `json:"front_id"`
	PanelURL    string `json:"panel_url"`
	PairKey     string `json:"pair_key"`
	GatewayPort int    `json:"gateway_port"`
}

// Pair only after expansion. An absent or mismatched pair never changes
// the ordinary kernel. This release does not grant shared offline access.
func (s *SingBox) AttachShared(c *config.Config, r *dedicated.Runtime) {
	if r == nil {
		if machine := dedicated.NativeMachine(c, false); machine != nil {
			s.shared = &sharedFront{sharedConfig: &sharedConfig{FrontID: c.Panel.NodeID}, protocol: c.Panel.NodeType, machine: machine}
			return
		}
	}
	// Both the expanded node and the actual kernel must be eligible.
	if r == nil && c != nil && s.cfg.Type == c.Kernel.Type && s.cfg.ConfigDir == c.Kernel.ConfigDir && s.cfg.CustomConfig == c.Kernel.CustomConfig && len(s.cfg.CustomRoute) == 0 && len(s.cfg.CustomOutbound) == 0 {
		if m := dedicated.OrdinaryFront(c); m != nil {
			s.shared = &sharedFront{sharedConfig: &sharedConfig{FrontID: c.Panel.NodeID}, machine: m, protocol: c.Panel.NodeType, fromNode: true}
			return
		}
	}
	path := os.Getenv("XBOARD_SHARED_FRONT_FILE")
	if independent := os.Getenv("XBOARD_INDEPENDENT_FRONT_FILE"); independent != "" {
		if r != nil || path != "" || s.cfg.CustomConfig != "" || c.IsStandalone() || c.IsMachineMode() || c.Offline != nil || c.Panel.MachineID != 0 {
			return
		}
		var p struct {
			sharedConfig
			Protocol string `json:"protocol"`
			StateDir string `json:"state_dir"`
		}
		if !dedicated.PrivateJSON(independent, &p) || p.GatewayPort != 0 || p.FrontID != c.Panel.NodeID || p.Protocol != c.Panel.NodeType || (p.Protocol != "anytls" && p.Protocol != "vless" && p.Protocol != "shadowsocks") || p.PairKey == c.Panel.Token {
			return
		}
		p.PanelURL = strings.TrimRight(p.PanelURL, "/")
		if p.PanelURL != strings.TrimRight(c.Panel.URL, "/") {
			return
		}
		runtime := dedicated.IndependentFront(p.PanelURL, p.NodeID, p.FrontID, p.PairKey, p.StateDir)
		if runtime != nil {
			s.shared = &sharedFront{sharedConfig: &p.sharedConfig, fixed: runtime, protocol: p.Protocol}
		}
		return
	}
	if path == "" || r == nil || s.cfg.CustomConfig != "" || c.IsStandalone() || c.IsMachineMode() || c.Offline != nil || c.Panel.MachineID != 0 {
		return
	}
	var p sharedConfig
	if !dedicated.PrivateJSON(path, &p) || !syncapi.Endpoint(p.PanelURL) || p.FrontID <= 0 || p.NodeID == p.FrontID || p.FrontID != c.Panel.NodeID || strings.TrimRight(p.PanelURL, "/") != strings.TrimRight(c.Panel.URL, "/") || p.PairKey == "" || p.PairKey == c.Panel.Token || strings.IndexFunc(p.PairKey, func(r rune) bool { return r < 33 || r > 126 }) != -1 || !r.Pair(strings.TrimRight(p.PanelURL, "/"), p.NodeID, p.GatewayPort, p.PairKey) {
		return
	}
	s.shared = &sharedFront{sharedConfig: &p, fixed: r}
}

// Vision is negotiated only on an independently verified listener.
// Legacy independent and shared controls still require empty flow.
func (s *SingBox) SharedFrontEnabled(n *model.NodeSpec) bool {
	if s.shared != nil && s.shared.fromNode && (n == nil || s.shared.protocol == "" || (n.ListenIP != "" && (net.ParseIP(n.ListenIP) == nil || strings.Contains(n.ListenIP, "%")))) {
		return false
	}
	if s.shared != nil && s.shared.protocol != "" {
		return n != nil && n.Protocol == s.shared.protocol && ((n.Protocol == "shadowsocks" && n.Cipher == "2022-blake3-aes-128-gcm" && n.Plugin == "" && n.PluginOpt == "" && n.ServerKey != "") || n.Protocol == "anytls" || (n.Protocol == "vless" && n.TLS == 2 && n.TLSSettings != nil && (n.Decryption == "" || n.Decryption == "none") && (n.Flow == "" || (s.shared.machine != nil && n.Flow == "xtls-rprx-vision")))) && (n.Network == "" || n.Network == "tcp") && n.ServerPort > 0 && !n.GetProxyProtocol() && (n.Multiplex == nil || !n.Multiplex.Enabled)
	}
	return s.shared != nil && n != nil && n.Protocol == "vless" && (n.Network == "" || n.Network == "tcp") && n.TLS == 2 && n.TLSSettings != nil && (n.Decryption == "" || n.Decryption == "none") && n.Flow == "" && n.ServerPort > 0 && n.ServerPort != s.shared.GatewayPort && !n.GetProxyProtocol() && (n.Multiplex == nil || !n.Multiplex.Enabled)
}

// PinnedOrdinaryDNS is set only after attachment validated the entire file.
func (s *SingBox) PinnedOrdinaryDNS() bool {
	return s.shared != nil && s.shared.fromNode && s.cfg.CustomConfig != ""
}
