package singbox

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/inbound"
	"github.com/sagernet/sing-box/common/listener"
	"github.com/sagernet/sing-box/common/tls"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	native "github.com/sagernet/sing-box/protocol/vless"
	vmess "github.com/sagernet/sing-vmess"
	"github.com/sagernet/sing-vmess/vless"
	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio"
	"github.com/sagernet/sing/common/json/badoption"
	sm "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/service"
)

var errSharedDenied = errors.New("shared front: connection rejected")

// The standard generator defaults to ::. Never widen the ordinary address
// while registering a locally scoped set of authenticated binding identities.
func sharedListen(options *option.ListenOptions, ip string) error {
	if ip == "" {
		return nil
	}
	addr, err := netip.ParseAddr(ip)
	if err != nil || addr.Zone() != "" {
		return errSharedDenied
	}
	options.Listen = (*badoption.Addr)(&addr)
	return nil
}

// Replace just this instance's inbound constructor. No process-global registration,
// secondary listener, auxiliary process, or user-controlled outbound is involved.
func (f *sharedFront) register(ctx context.Context, flow, listenIP string, sink *rosterSink) error {
	// Ordinary mode must consume exactly the native builder's ListenOptions.
	// Applying the separate Machine override can change or break the socket.
	if f.fromNode {
		listenIP = ""
	}
	if f.protocol == "shadowsocks" {
		return f.registerSS(ctx, listenIP, sink)
	}
	if f.protocol == "anytls" {
		return f.registerAny(ctx, listenIP, sink)
	}
	registry, ok := service.FromContext[adapter.InboundRegistry](ctx).(*inbound.Registry)
	if !ok {
		return errors.New("shared front: inbound registry unavailable")
	}
	inbound.Register(registry, C.TypeVLESS, func(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, options option.VLESSInboundOptions) (adapter.Inbound, error) {
		if options.Transport != nil || options.TLS == nil || !options.TLS.Enabled || options.TLS.Reality == nil || !options.TLS.Reality.Enabled || int(options.ListenPort) == f.GatewayPort {
			return nil, errSharedDenied
		}
		if err := sharedListen(&options.ListenOptions, listenIP); err != nil {
			return nil, err
		}
		tlsConfig, err := tls.NewServer(ctx, logger, *options.TLS)
		if err != nil {
			return nil, err
		}
		h := &sharedInbound{Adapter: inbound.NewAdapter(C.TypeVLESS, tag), front: f, ctx: ctx, router: router, logger: logger, tls: tlsConfig, flow: flow}
		h.listener = listener.New(listener.Options{Context: ctx, Logger: logger, Network: []string{N.NetworkTCP}, Listen: options.ListenOptions, ConnectionHandler: h})
		// Native authentication is injected *after* the one Reality handshake.
		// Never start its listener or run its TLS layer a second time.
		users := options.Users
		options.TLS = nil
		options.Users = nil
		h.plain = options
		if err = h.UpdateUsers(users); err != nil {
			h.Close()
			return nil, err
		}
		return h, nil
	})
	return nil
}

type ordinaryAuth struct {
	handler adapter.TCPInjectableInbound
	ids     map[uuid.UUID]bool
}

type sharedInbound struct {
	inbound.Adapter
	front    *sharedFront
	ctx      context.Context
	router   adapter.Router
	logger   log.ContextLogger
	listener *listener.Listener
	tls      tls.ServerConfig
	flow     string
	plain    option.VLESSInboundOptions
	ordinary atomic.Pointer[ordinaryAuth]
}

var _ adapter.UpdatableInbound[option.VLESSUser] = (*sharedInbound)(nil)

func (h *sharedInbound) Start(stage adapter.StartStage) error {
	if stage != adapter.StartStateStart {
		return nil
	}
	if err := h.tls.Start(); err != nil {
		return err
	}
	return h.listener.Start()
}
func (h *sharedInbound) Close() error {
	return errors.Join(h.listener.Close(), h.tls.Close())
}

// The pinned native service updates separate index/slice maps in place.
// Publish a complete immutable handler instead; a slow handshake can never
// observe another user's index. The injected handler owns no live listeners.
func (h *sharedInbound) UpdateUsers(users []option.VLESSUser) error {
	opts := h.plain
	opts.Users = users
	in, err := native.NewInbound(h.ctx, h.router, h.logger, h.Tag(), opts)
	if err != nil {
		return err
	}
	handler, ok := in.(adapter.TCPInjectableInbound)
	if !ok {
		return errSharedDenied
	}
	a := &ordinaryAuth{handler: handler, ids: make(map[uuid.UUID]bool, len(users))}
	for _, u := range users {
		a.ids[ordinaryID(u.UUID)] = true
	}
	h.ordinary.Store(a)
	return nil
}

func (h *sharedInbound) NewConnectionEx(ctx context.Context, raw net.Conn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	conn, err := tls.ServerHandshake(ctx, raw, h.tls)
	if err != nil {
		N.CloseOnHandshakeFailure(raw, onClose, errSharedDenied)
		return
	}
	if !h.dispatch(ctx, conn, raw.Close, metadata, onClose) {
		N.CloseOnHandshakeFailure(conn, onClose, errSharedDenied)
	}
}

// Inspect the authenticated transport before any ordinary mux/UoT/router,
// sniffing, DNS, device, speed or accounting hook can see the connection.
func (h *sharedInbound) dispatch(ctx context.Context, conn net.Conn, closeWire func() error, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) bool {
	var header [19 + 255]byte
	conn.SetReadDeadline(time.Now().Add(4 * time.Second))
	if _, err := io.ReadFull(conn, header[:18]); err != nil || header[0] != vless.Version {
		return false
	}
	id := uuid.UUID(header[1:17])
	regular := h.ordinary.Load()
	lease, reserved := h.front.lookup(id)
	if !reserved {
		if !regular.ids[id] {
			return false
		}
		conn.SetReadDeadline(time.Time{})
		regular.handler.NewConnectionEx(ctx, bufio.NewCachedConn(conn, buf.As(header[:18])), metadata, onClose)
		return true
	}
	if lease == nil || regular.ids[id] {
		return false
	}
	closeLease := conn.Close
	if h.flow == vless.FlowVision {
		// Vision can switch to forwarding the inner TLS records directly.
		// A close_notify written by the outer Reality wrapper at that point
		// is not an inner TLS record. Terminate only this dedicated transport
		// first on withdrawal and completion; still run normal wrapper cleanup.
		closeLease = closeWire
		previous := onClose
		onClose = func(err error) {
			_ = closeWire()
			if previous != nil {
				previous(err)
			}
		}
	}
	stop := context.AfterFunc(lease, func() { _ = closeLease() })
	defer stop()
	// The command follows variable-length addons. Reject UDP and Mux/XUDP
	// before the native VLESS parser could start a multiplexed session.
	end := 18 + int(header[17])
	if _, err := io.ReadFull(conn, header[18:end+1]); err != nil || header[end] != vmess.CommandTCP {
		return false
	}
	if h.flow == "" && end != 18 || h.flow != "" && !bytes.Equal(header[18:end], append([]byte{10, byte(len(h.flow))}, h.flow...)) {
		return false
	}
	stream := &dedicatedStream{front: h.front, lease: lease, id: id}
	svc := vless.NewService[uuid.UUID](h.logger, stream)
	svc.UpdateUsers([]uuid.UUID{id}, []string{id.String()}, []string{h.flow})
	err := svc.NewConnection(ctx, bufio.NewCachedConn(conn, buf.As(header[:end+1])), metadata.Source, onClose)
	return err == nil
}

type dedicatedStream struct {
	front *sharedFront
	lease context.Context
	id    uuid.UUID
}

func (s *dedicatedStream) NewPacketConnectionEx(_ context.Context, c N.PacketConn, _, _ sm.Socksaddr, onClose N.CloseHandlerFunc) {
	N.CloseOnHandshakeFailure(c, onClose, errSharedDenied)
}

func (s *dedicatedStream) NewConnectionEx(_ context.Context, c net.Conn, source, destination sm.Socksaddr, onClose N.CloseHandlerFunc) {
	defer c.Close()
	if onClose != nil {
		defer onClose(nil)
	}
	f := s.front
	f.mu.RLock()
	g := f.active[s.id]
	bid := f.assigned[routeKey(s.id)]
	uid := f.owners[bid]
	t := f.tracker
	if g == nil || g.ctx != s.lease || s.lease.Err() != nil || !time.Now().Before(g.until) || uid <= 0 || t == nil {
		f.mu.RUnlock()
		return
	}
	// A dual debit requires a currently eligible ordinary principal, not just
	// a UID asserted by the front. Never add a binding UUID to the main map.
	name := ""
	for uuid, owner := range f.trackerMap {
		if owner == uid {
			if name != "" {
				f.mu.RUnlock()
				return
			}
			name = uuid
		}
	}
	f.mu.RUnlock()
	if name == "" {
		return
	}
	ctx, cancel := context.WithCancel(s.lease)
	defer cancel()
	tracked, ok := t.routedTCP(ctx, &sharedConn{Conn: c, cancel: cancel}, adapter.InboundContext{Source: source, User: name, Inbound: f.kind() + "-in", InboundType: f.kind()}, uid).(*trackedConn)
	if !ok {
		return
	}
	defer tracked.Close()
	if tracked.us == nil {
		return
	}
	// Register for device gating, live limit, and revocation. Do not read or
	// write through trackedConn: only the committed payload prefix is debited.
	f.connections.Add(1)
	defer f.connections.Add(-1)
	if f.protocol != "" {
		rt := f.fixed
		if f.machine != nil {
			rt = f.auto.Load()
			if rt == nil {
				return
			}
		}
		_ = rt.SharedEpoch(ctx, s.id.String(), bid, uid, g.epoch, c, destination, mainMeter{tracked})
		return
	}
	_ = f.fixed.Shared(ctx, s.id.String(), bid, uid, c, destination, mainMeter{tracked})
}

type sharedConn struct {
	net.Conn
	cancel context.CancelFunc
}

func (c *sharedConn) Close() error { c.cancel(); return c.Conn.SetDeadline(time.Now()) }

type mainMeter struct{ c *trackedConn }

func (m mainMeter) Wait(ctx context.Context, n int64) error { return waitBytes(ctx, m.c.limiter, n) }
func (m mainMeter) Count(down bool, n int64) {
	if down {
		m.c.us.download.Add(n)
	} else {
		m.c.us.upload.Add(n)
	}
}

// Preserve native speed enforcement but do not also send these bytes as
// ordinary report deltas: the plugin applies both debits in one transaction.
func (m mainMeter) ObserveDelivered(down bool, n int64) {
	if down {
		m.c.us.dedicatedDown.Add(n)
	} else {
		m.c.us.dedicatedUp.Add(n)
	}
}

func (s *SingBox) WithDeliveredLoad(ordinary map[int][2]int64) map[int][2]int64 {
	ct := s.connTrackerSafe()
	if ct == nil {
		return ordinary
	}
	ct.usersMu.RLock()
	defer ct.usersMu.RUnlock()
	var merged map[int][2]int64
	for uid, u := range ct.users {
		up, down := u.dedicatedUp.Load(), u.dedicatedDown.Load()
		if up == 0 && down == 0 {
			continue
		}
		if merged == nil {
			merged = make(map[int][2]int64, len(ordinary)+1)
			for k, v := range ordinary {
				merged[k] = v
			}
		}
		v := ordinary[uid]
		merged[uid] = [2]int64{v[0] + up, v[1] + down}
	}
	if merged != nil {
		return merged
	}
	return ordinary
}
