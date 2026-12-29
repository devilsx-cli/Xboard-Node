// Package dedicated is the optional fixed SS2022 kernel of xboard-node.
// Nothing is registered globally. A runtime belongs to one config generation.
package dedicated

import (
	"context"
	"encoding/base64"
	cfg "github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/kernel/dedicated/syncapi"
	"io"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

type runtimeKey struct{}

func From(ctx context.Context) *Runtime { r, _ := ctx.Value(runtimeKey{}).(*Runtime); return r }
func (r *Runtime) Matches(c *cfg.Config) bool {
	return r != nil && !c.IsMachineMode() && !c.IsStandalone() && c.Panel.NodeID == r.c.NodeID && strings.TrimRight(c.Panel.URL, "/") == r.panel
}

func PrivateJSON(path string, v any) bool {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return false
	}
	info, e := os.Lstat(path)
	if e != nil || info.Mode() != 0600 {
		return false
	}
	f, e := os.Open(path)
	if e != nil {
		return false
	}
	defer f.Close()
	now, e := f.Stat()
	if e != nil || now.Mode() != 0600 || !os.SameFile(info, now) {
		return false
	}
	st, ok := now.Sys().(*syscall.Stat_t)
	if !ok || st.Nlink != 1 || int(st.Uid) != os.Geteuid() {
		return false
	}
	data, e := io.ReadAll(io.LimitReader(f, 65537))
	return e == nil && len(data) <= 65536 && syncapi.StrictJSON(data, v) == nil
}

type ssConfig struct {
	Listen      string `json:"listen"`
	Target      string `json:"target"`
	SnapshotURL string `json:"snapshot_url"`
	SnapshotKey string `json:"snapshot_key"`
	ServerKey   string `json:"server_key"`
}

func validKey(key string) bool {
	b, e := base64.StdEncoding.Strict().DecodeString(key)
	return e == nil && len(b) == 16 && [16]byte(b) != [16]byte{} && base64.StdEncoding.EncodeToString(b) == key
}
func listenAddr(raw string) bool {
	a, e := netip.ParseAddrPort(raw)
	return e == nil && a.Port() != 0 && a.Addr().Zone() == "" && (a.Addr().IsGlobalUnicast() || a.Addr().IsLoopback())
}

// Bind reuses the existing private files and original listener. Target is
// verified as a pairing assertion only. No socket is opened or dialled there.
func Bind(ctx context.Context, instances []*cfg.Config) (context.Context, error) {
	path, ssPath := os.Getenv("XBOARD_DEDICATED_FILE"), os.Getenv("XBOARD_DEDICATED_SS_FILE")
	if path == "" && ssPath == "" {
		return ctx, nil
	}
	var c config
	if !PrivateJSON(path, &c) || !c.valid() || !filepath.IsAbs(c.StateDir) || filepath.Clean(c.StateDir) != c.StateDir || c.StateDir == "/" {
		return ctx, rejected
	}
	r := &Runtime{c: c, panel: strings.Split(c.SnapshotURL, "/api/v1/dedicated-exit/snapshot/")[0]}
	if c.Independent && (os.Getenv("XBOARD_SHARED_FRONT_FILE") != "" || os.Getenv("XBOARD_INDEPENDENT_FRONT_FILE") != "") {
		return ctx, rejected
	}
	if c.v3() {
		r.listen = os.Getenv("XBOARD_DEDICATED_LISTEN")
		l, e := netip.ParseAddrPort(r.listen)
		if !c.OfflineSS2022 || ssPath != "" || !listenAddr(r.listen) || e != nil || int(l.Port()) != c.ListenPort || os.Getenv("XBOARD_SHARED_FRONT_FILE") != "" {
			return ctx, rejected
		}
	} else {
		var s ssConfig
		if !PrivateJSON(ssPath, &s) || s.SnapshotURL != c.SnapshotURL || s.SnapshotKey != c.SnapshotKey || s.ServerKey == s.SnapshotKey || !validKey(s.ServerKey) || !listenAddr(s.Listen) {
			return ctx, rejected
		}
		a, e := netip.ParseAddrPort(s.Target)
		if e != nil || a.Addr().Zone() != "" || !a.Addr().IsLoopback() || int(a.Port()) != c.ListenPort {
			return ctx, rejected
		}
		l, _ := netip.ParseAddrPort(s.Listen)
		if l.Port() == a.Port() && l.Addr().Unmap() == a.Addr().Unmap() {
			return ctx, rejected
		}
		r.listen = s.Listen
		r.serverKey = s.ServerKey
	}
	for _, instance := range instances {
		if instance.IsMachineMode() && strings.TrimRight(instance.Panel.URL, "/") == r.panel {
			return ctx, rejected
		}
		for _, node := range instance.ExpandNodes() {
			if !r.Matches(node) {
				continue
			}
			if r.core != "" || node.Panel.NodeType != "shadowsocks" || node.Offline != nil || node.Panel.Token == c.SnapshotKey || node.Panel.Token == r.serverKey || node.Kernel.CustomConfig != "" || len(node.Kernel.CustomRoute) > 0 || len(node.Kernel.CustomOutbound) > 0 {
				return ctx, rejected
			}
			r.core = node.Kernel.Type
		}
	}
	if r.core != "singbox" && (c.Independent || r.core != "xray") {
		return ctx, rejected
	}
	return context.WithValue(ctx, runtimeKey{}, r), nil
}
