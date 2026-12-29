package dedicated

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cedar2025/xboard-node/internal/kernel/dedicated/syncapi"
	ss "github.com/sagernet/sing-shadowsocks/shadowaead_2022"
	"github.com/sagernet/sing/common/auth"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

// Both pinned cores use sing-shadowsocks' MultiService. Keep the salt replay
// state across immutable user-map swaps, not a mutable index -> identity slice.
type Runtime struct {
	c                              config
	panel, core, listen, serverKey string
	base                           *ss.Service
	active                         atomic.Pointer[ss.MultiService[*slot]]
	listener                       net.Listener
	sockets                        sync.WaitGroup
	mu                             sync.RWMutex
	ids                            map[string]*slot
}
type slot struct {
	b       binding
	ctx     context.Context
	cancel  context.CancelFunc
	timer   *time.Timer
	end     atomic.Int64
	workers sync.WaitGroup
}

func (h *slot) live() bool { return h != nil && h.ctx.Err() == nil && time.Now().Unix() < h.end.Load() }
func userKey(id string) string {
	h := sha256.Sum256([]byte(id))
	return base64.StdEncoding.EncodeToString(h[:16])
}

func (r *Runtime) Run(ctx context.Context) error {
	if r.c.Independent {
		return r.runIndependent(ctx)
	}
	c := r.c
	book, e := openLedger(c)
	if e != nil {
		return rejected
	}
	defer book.dir.Close()
	if c.v3() {
		return r.runV3(ctx, book)
	}
	ctx, stop := context.WithCancel(ctx)
	defer book.report(ctx, c)()
	defer func() { stop(); r.withdraw(); r.sockets.Wait() }()
	log.Printf("native fixed SS2022-128 TCP enabled: core=%s node=%d", r.core, c.NodeID)
	syncapi.Poll(ctx, 5*time.Second, func() error {
		s, err := c.fetch(ctx)
		if err != nil || ctx.Err() != nil {
			r.withdraw()
			return err
		}
		// Revoke changed/removed grants before a possibly slow durable commit.
		r.retire(s.Bindings)
		if book.apply(&s) != nil || r.publish(ctx, s, r.serverKey) != nil {
			r.withdraw()
			return rejected
		}
		return nil
	})
	return nil
}

// All publication and retirement has one control writer. Delete from the
// admission table before waiting; unrelated slots can carry on transferring.
func (r *Runtime) retire(rows []binding) {
	next := make(map[string]binding, len(rows))
	for _, b := range rows {
		next[b.UUID] = b
	}
	var gone []*slot
	r.mu.Lock()
	for id, h := range r.ids {
		b, ok := next[id]
		if ok && h.live() && sameRoute(h.b, b) && *b.Remaining != 0 {
			continue
		}
		delete(r.ids, id)
		h.timer.Stop()
		h.cancel()
		gone = append(gone, h)
	}
	r.mu.Unlock()
	for _, h := range gone {
		h.workers.Wait()
	}
}
func sameRoute(a, b binding) bool {
	a.meter = nil
	b.meter = nil
	return sameBinding(a, b) && *a.Speed == *b.Speed
}
func (r *Runtime) withdraw() {
	r.active.Store(nil)
	if r.listener != nil {
		r.listener.Close()
		r.listener = nil
	}
	r.retire(nil)
}
func (r *Runtime) publish(ctx context.Context, s snapshot, key string) error {
	if len(s.Bindings) == 0 {
		r.withdraw()
		return nil
	}
	if (r.c.frontID == 0 && !validKey(key)) || ctx.Err() != nil {
		return rejected
	}
	if r.c.frontID == 0 && r.base == nil {
		service, e := ss.NewMultiServiceWithPassword[*slot]("2022-blake3-aes-128-gcm", key, 60, r, nil)
		if e != nil {
			return rejected
		}
		r.base = service.Service
		if r.c.v3() {
			r.serverKey = key
		}
	}
	if r.serverKey != key {
		return rejected
	}
	r.retire(s.Bindings)
	var users []*slot
	var keys []string
	seen := map[string]bool{key: true}
	r.mu.Lock()
	// No new admission (including an in-process shared stream) can see
	// a partial roster if publication or listener setup fails.
	defer r.mu.Unlock()
	r.active.Store(nil)
	if r.ids == nil {
		r.ids = map[string]*slot{}
	}
	for _, b := range s.Bindings {
		if *b.Remaining == 0 {
			continue
		}
		psk := userKey(b.UUID)
		if seen[psk] || b.meter == nil {
			return rejected
		}
		seen[psk] = true
		end := min(s.Expires, b.Expires)
		if time.Now().Unix() >= end {
			return rejected
		}
		h := r.ids[b.UUID]
		if h != nil {
			if h.b.meter != b.meter || !h.live() || !h.timer.Stop() {
				return rejected
			}
		} else {
			h = &slot{b: b}
			h.ctx, h.cancel = context.WithCancel(ctx)
			r.ids[b.UUID] = h
		}
		h.end.Store(end)
		h.timer = time.AfterFunc(time.Until(time.Unix(end, 0)), h.cancel)
		users = append(users, h)
		keys = append(keys, psk)
	}
	if r.c.frontID != 0 {
		return nil
	} // headless slots, no SS listener
	if len(users) == 0 {
		r.active.Store(nil)
		if r.listener != nil {
			r.listener.Close()
			r.listener = nil
		}
		return nil
	}
	next := &ss.MultiService[*slot]{Service: r.base}
	if next.UpdateUsersWithPasswords(users, keys) != nil {
		return rejected
	}
	if r.listener == nil {
		l, e := net.Listen("tcp", r.listen)
		if e != nil {
			return rejected
		}
		r.listener = l
		r.sockets.Go(func() { r.accept(ctx, l) })
	}
	r.active.Store(next)
	return nil
}
func (r *Runtime) accept(ctx context.Context, l net.Listener) {
	for {
		c, err := l.Accept()
		if err != nil {
			return
		}
		r.mu.RLock()
		engine := r.active.Load()
		r.mu.RUnlock()
		if engine == nil || ctx.Err() != nil {
			c.Close()
			continue
		}
		r.sockets.Go(func() {
			defer c.Close()
			stop := context.AfterFunc(ctx, func() { c.Close() })
			defer stop()
			c.SetReadDeadline(time.Now().Add(5 * time.Second))
			_ = engine.NewConnection0(ctx, c, M.Metadata{}, c, func() {})
		})
	}
}
func (*Runtime) NewError(context.Context, error)                                     {}
func (*Runtime) NewPacketConnection(context.Context, N.PacketConn, M.Metadata) error { return rejected }
func (r *Runtime) NewConnection(ctx context.Context, c net.Conn, m M.Metadata) error {
	h, ok := auth.UserFromContext[*slot](ctx)
	if !ok || h == nil {
		return rejected
	}
	return r.serve(ctx, h, h.b.UUID, h.b.BindingID, h.b.UserID, c, m.Destination, nil)
}
