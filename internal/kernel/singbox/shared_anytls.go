package singbox

import (
	"context"
	"errors"
	"maps"
	"net"
	"strings"
	"sync"
	"sync/atomic"

	anytls "github.com/anytls/sing-anytls"
	"github.com/anytls/sing-anytls/padding"
	"github.com/google/uuid"
	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/inbound"
	"github.com/sagernet/sing-box/common/listener"
	"github.com/sagernet/sing-box/common/tls"
	"github.com/sagernet/sing-box/common/uot"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common/auth"
	sm "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/service"
)

// Capabilities are scoped to one kernel registry. No global dialer or route.
type rosterSink interface {
	install(map[uuid.UUID]*sharedLease) error
}

func (f *sharedFront) registerAny(ctx context.Context, listenIP string, sink *rosterSink) error {
	registry, ok := service.FromContext[adapter.InboundRegistry](ctx).(*inbound.Registry)
	if !ok {
		return errSharedDenied
	}
	inbound.Register(registry, C.TypeAnyTLS, func(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, o option.AnyTLSInboundOptions) (adapter.Inbound, error) {
		if o.TLS == nil || !o.TLS.Enabled || tag != "anytls-in" {
			return nil, errSharedDenied
		}
		if err := sharedListen(&o.ListenOptions, listenIP); err != nil {
			return nil, err
		}
		server, err := tls.NewServer(ctx, logger, *o.TLS)
		if err != nil {
			return nil, err
		}
		h := &anyInbound{Adapter: inbound.NewAdapter(C.TypeAnyTLS, tag), front: f, tls: server, requireECH: o.TLS.ECH != nil && o.TLS.ECH.Enabled, logger: logger, router: uot.NewRouter(router, logger), padding: padding.DefaultPaddingScheme}
		if len(o.PaddingScheme) > 0 {
			h.padding = []byte(strings.Join(o.PaddingScheme, "\n"))
		}
		h.listen = listener.New(listener.Options{Context: ctx, Logger: logger, Network: []string{N.NetworkTCP}, Listen: o.ListenOptions, ConnectionHandler: h})
		if err = h.UpdateUsers(o.Users); err != nil {
			h.Close()
			return nil, err
		}
		*sink = h
		return h, nil
	})
	return nil
}

type anyInbound struct {
	inbound.Adapter
	front      *sharedFront
	tls        tls.ServerConfig
	listen     *listener.Listener
	logger     log.ContextLogger
	router     adapter.ConnectionRouterEx
	padding    []byte
	mu         sync.Mutex
	requireECH bool
	ordinary   []option.AnyTLSUser
	leases     map[uuid.UUID]*sharedLease
	active     atomic.Pointer[anytls.Service]
}

var _ adapter.UpdatableInbound[option.AnyTLSUser] = (*anyInbound)(nil)

func (h *anyInbound) Start(stage adapter.StartStage) error {
	if stage != adapter.StartStateStart {
		return nil
	}
	if err := h.tls.Start(); err != nil {
		return err
	}
	return h.listen.Start()
}
func (h *anyInbound) Close() error { return errors.Join(h.listen.Close(), h.tls.Close()) }
func (h *anyInbound) UpdateUsers(users []option.AnyTLSUser) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.ordinary = users
	return h.rebuild()
}
func (h *anyInbound) install(grants map[uuid.UUID]*sharedLease) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.leases = maps.Clone(grants)
	return h.rebuild()
}

// sing-anytls v0.0.11 accesses its credential map without a lock. Publish a
// whole service, with one immutable per-session authorization namespace.
func (h *anyInbound) rebuild() error {
	users := make([]anytls.User, 0, len(h.ordinary)+len(h.leases))
	streams := &anyStreams{h: h, grants: make(map[string]*dedicatedStream, len(h.leases))}
	for _, user := range h.ordinary {
		users = append(users, anytls.User(user))
	}
	for id, g := range h.leases {
		name := "dx:" + id.String()
		users = append(users, anytls.User{Name: name, Password: id.String()})
		streams.grants[name] = &dedicatedStream{front: h.front, id: id, lease: g.ctx}
	}
	engine, err := anytls.NewService(anytls.ServiceConfig{Users: users, PaddingScheme: h.padding, Logger: h.logger, Handler: streams})
	if err == nil {
		h.active.Store(engine)
	}
	return err
}

type sessionKey struct{}
type anySession struct {
	sync.Once
	conn        net.Conn
	done        context.Context
	echAccepted bool
}

func (h *anyInbound) NewConnectionEx(ctx context.Context, c net.Conn, m adapter.InboundContext, close N.CloseHandlerFunc) {
	conn, err := tls.ServerHandshake(ctx, c, h.tls)
	if err != nil {
		N.CloseOnHandshakeFailure(c, close, errSharedDenied)
		return
	}
	ctx, cancel := context.WithCancel(adapter.WithContext(ctx, &m))
	defer cancel()
	ctx = context.WithValue(ctx, sessionKey{}, &anySession{conn: conn, done: ctx, echAccepted: conn.ConnectionState().ECHAccepted})
	if h.active.Load().NewConnection(ctx, conn, m.Source, close) != nil {
		N.CloseOnHandshakeFailure(conn, close, errSharedDenied)
	}
}

type anyStreams struct {
	h      *anyInbound
	grants map[string]*dedicatedStream
}

func (a *anyStreams) NewConnectionEx(ctx context.Context, c net.Conn, src, dst sm.Socksaddr, close N.CloseHandlerFunc) {
	name, ok := auth.UserFromContext[string](ctx)
	if !ok || name == "" {
		N.CloseOnHandshakeFailure(c, close, errSharedDenied)
		return
	}
	if stream := a.grants[name]; stream != nil {
		session := ctx.Value(sessionKey{}).(*anySession)
		// TLS can legitimately negotiate without ECH for ordinary clients. Never
		// accept such a session for any stream in the ECH-only binding namespace.
		if a.h.requireECH && !session.echAccepted {
			N.CloseOnHandshakeFailure(c, close, errSharedDenied)
			session.conn.Close()
			return
		}
		session.Do(func() {
			stop := context.AfterFunc(stream.lease, func() { session.conn.Close() })
			context.AfterFunc(session.done, func() { stop() })
		})
		// Per-stream lease/owner check must precede UoT, DNS or ordinary routing.
		stream.NewConnectionEx(ctx, c, src, dst.Unwrap(), close)
		return
	}
	if _, reserved := a.h.front.lookup(ordinaryID(name)); reserved {
		N.CloseOnHandshakeFailure(c, close, errSharedDenied)
		return
	}
	a.h.router.RouteConnectionEx(ctx, c, adapter.InboundContext{Inbound: a.h.Tag(), InboundType: a.h.Type(), InboundDetour: a.h.listen.ListenOptions().Detour, Source: src, Destination: dst.Unwrap(), User: name}, close)
}
