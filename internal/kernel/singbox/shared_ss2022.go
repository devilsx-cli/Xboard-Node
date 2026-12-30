package singbox

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"maps"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/inbound"
	"github.com/sagernet/sing-box/common/listener"
	"github.com/sagernet/sing-box/common/uot"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	ss "github.com/sagernet/sing-shadowsocks/shadowaead_2022"
	"github.com/sagernet/sing/common/auth"
	"github.com/sagernet/sing/common/buf"
	sm "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/common/ntp"
	"github.com/sagernet/sing/service"
)

// Authorization travels with the successful SS2022 handshake, never a mutable
// roster index. Both directions of ordinary traffic still use sing-box routing.
type ssPrincipal struct {
	name      string
	dedicated *dedicatedStream
}
type ssRoster struct{ tcp, udp *ss.MultiService[ssPrincipal] }
type ssInbound struct {
	inbound.Adapter
	ctx      context.Context
	front    *sharedFront
	listen   *listener.Listener
	router   adapter.ConnectionRouterEx
	base     *ss.Service
	mu       sync.Mutex
	ordinary []option.ShadowsocksUser
	leases   map[uuid.UUID]*sharedLease
	roster   atomic.Pointer[ssRoster]
}

var _ adapter.UpdatableShadowsocksInbound = (*ssInbound)(nil)

func (f *sharedFront) registerSS(ctx context.Context, listenIP string, sink *rosterSink) error {
	registry, ok := service.FromContext[adapter.InboundRegistry](ctx).(*inbound.Registry)
	if !ok {
		return errSharedDenied
	}
	inbound.Register(registry, C.TypeShadowsocks, func(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, o option.ShadowsocksInboundOptions) (adapter.Inbound, error) {
		if tag != "shadowsocks-in" || o.Method != "2022-blake3-aes-128-gcm" || len(o.Destinations) > 0 || o.Multiplex != nil && o.Multiplex.Enabled {
			return nil, errSharedDenied
		}
		if err := sharedListen(&o.ListenOptions, listenIP); err != nil {
			return nil, err
		}
		h := &ssInbound{Adapter: inbound.NewAdapter(C.TypeShadowsocks, tag), ctx: ctx, front: f, router: uot.NewRouter(router, logger)}
		timeout := time.Duration(o.UDPTimeout)
		if timeout == 0 {
			timeout = C.UDPTimeout
		}
		engine, err := ss.NewMultiServiceWithPassword[ssPrincipal](o.Method, o.Password, int64(timeout.Seconds()), adapter.NewUpstreamHandler(adapter.InboundContext{}, h.route, h.packet, h), ntp.TimeFuncFromContext(ctx))
		if err != nil {
			return nil, errSharedDenied
		}
		h.base = engine.Service
		h.listen = listener.New(listener.Options{Context: ctx, Logger: logger, Network: o.Network.Build(), Listen: o.ListenOptions, ConnectionHandler: h, PacketHandler: h, ThreadUnsafePacketWriter: true})
		if err = h.UpdateUsersByOptions(o.Users); err != nil {
			h.Close()
			return nil, err
		}
		*sink = h
		return h, nil
	})
	return nil
}
func (h *ssInbound) Start(stage adapter.StartStage) error {
	if stage != adapter.StartStateStart {
		return nil
	}
	return h.listen.Start()
}
func (h *ssInbound) Close() error { return h.listen.Close() }
func (h *ssInbound) UpdateUsersByOptions(users []option.ShadowsocksUser) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.ordinary = users
	return h.rebuild()
}
func (h *ssInbound) install(grants map[uuid.UUID]*sharedLease) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.leases = maps.Clone(grants)
	return h.rebuild()
}
func (h *ssInbound) rebuild() error {
	// Keep the core replay filter and ordinary UDP NAT table across roster changes.
	next := &ssRoster{tcp: &ss.MultiService[ssPrincipal]{Service: h.base}, udp: &ss.MultiService[ssPrincipal]{Service: h.base}}
	principals := make([]ssPrincipal, 0, len(h.ordinary)+len(h.leases))
	keys := make([]string, 0, cap(principals))
	seen := map[string]bool{}
	for _, u := range h.ordinary {
		principals = append(principals, ssPrincipal{name: u.Name})
		keys = append(keys, u.Password)
		seen[u.Password] = true
	}
	// UDP never sees any binding identity, including during lease retirement.
	if err := next.udp.UpdateUsersWithPasswords(principals, keys); err != nil {
		return errSharedDenied
	}
	for id, g := range h.leases {
		if g.gateway <= 0 || g.gateway != h.front.gatewayID() {
			return errSharedDenied
		}
		hash := sha256.Sum256([]byte(fmt.Sprintf("DedicatedExit:ss2022:front:v1:%d:%d:%s", g.gateway, h.front.frontID(), id.String())))
		key := base64.StdEncoding.EncodeToString(hash[:16])
		if seen[key] {
			return errSharedDenied
		}
		seen[key] = true
		principals = append(principals, ssPrincipal{dedicated: &dedicatedStream{front: h.front, id: id, lease: g.ctx}})
		keys = append(keys, key)
	}
	if err := next.tcp.UpdateUsersWithPasswords(principals, keys); err != nil {
		return errSharedDenied
	}
	h.roster.Store(next)
	return nil
}
func (h *ssInbound) NewConnectionEx(ctx context.Context, c net.Conn, m adapter.InboundContext, close N.CloseHandlerFunc) {
	err := h.roster.Load().tcp.NewConnection0(ctx, c, adapter.UpstreamMetadata(m), c, func() {})
	N.CloseOnHandshakeFailure(c, close, err)
}
func (h *ssInbound) route(ctx context.Context, c net.Conn, m adapter.InboundContext) error {
	u, ok := auth.UserFromContext[ssPrincipal](ctx)
	if !ok {
		return errSharedDenied
	}
	if u.dedicated != nil {
		u.dedicated.NewConnectionEx(ctx, c, m.Source, m.Destination, nil)
		return nil
	}
	if u.name == "" {
		return errSharedDenied
	}
	m.User = u.name
	m.Inbound = h.Tag()
	m.InboundType = h.Type()
	m.InboundDetour = h.listen.ListenOptions().Detour
	return h.router.RouteConnection(ctx, c, m)
}
func (h *ssInbound) packet(ctx context.Context, c N.PacketConn, m adapter.InboundContext) error {
	u, ok := auth.UserFromContext[ssPrincipal](ctx)
	if !ok || u.dedicated != nil || u.name == "" {
		return errSharedDenied
	}
	m.User = u.name
	m.Inbound = h.Tag()
	m.InboundType = h.Type()
	m.InboundDetour = h.listen.ListenOptions().Detour
	return h.router.RoutePacketConnection(log.ContextWithNewID(ctx), c, m)
}
func (*ssInbound) NewError(context.Context, error) {}
func (h *ssInbound) NewPacketEx(b *buf.Buffer, src sm.Socksaddr) {
	_ = h.roster.Load().udp.NewPacket(h.ctx, ssPacketWriter{h.listen.PacketWriter()}, b, sm.Metadata{Source: src})
}

type ssPacketWriter struct{ N.PacketWriter }

func (ssPacketWriter) ReadPacket(*buf.Buffer) (sm.Socksaddr, error) {
	return sm.Socksaddr{}, net.ErrClosed
}
func (ssPacketWriter) Close() error                     { return nil }
func (ssPacketWriter) LocalAddr() net.Addr              { return nil }
func (ssPacketWriter) SetDeadline(time.Time) error      { return net.ErrClosed }
func (ssPacketWriter) SetReadDeadline(time.Time) error  { return net.ErrClosed }
func (ssPacketWriter) SetWriteDeadline(time.Time) error { return net.ErrClosed }
