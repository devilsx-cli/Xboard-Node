package service

import (
	"context"
	"github.com/cedar2025/xboard-node/internal/kernel/dedicated"
	"github.com/cedar2025/xboard-node/internal/kernel/singbox"
)

// Serialized with the existing config and user event loop. No file-based
// configuration, separate process, or change to the host discovery protocol.
func (s *Service) stopMachineFixed() {
	if s.fixedStop != nil {
		s.fixedStop()
		s.fixedStop = nil
	}
}
func (s *Service) idleMachine(ctx context.Context) {
	n := s.lastConfig
	if n == nil || s.fixedStop != nil || len(s.lastUsers) != 0 || n.Protocol != "shadowsocks" || n.Cipher != "2022-blake3-aes-128-gcm" || n.Plugin != "" || n.PluginOpt != "" || (n.Network != "" && n.Network != "tcp") || n.GetProxyProtocol() || n.Multiplex != nil && n.Multiplex.Enabled {
		return
	}
	if _, ok := s.kernel.(*singbox.SingBox); !ok || s.kernel.IsRunning() {
		return
	}
	m := dedicated.NativeMachine(s.cfg, true)
	if m == nil {
		return
	}
	child, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	ip, port := n.ListenIP, n.ServerPort
	s.fixedStop = func() { cancel(); <-done }
	go func() { defer close(done); m.RunFixed(child, ip, port) }()
}
