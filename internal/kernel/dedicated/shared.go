package dedicated

import (
	"context"
	M "github.com/sagernet/sing/common/metadata"
	"net"
)

func (r *Runtime) Pair(panel string, node, port int, key string) bool {
	return r != nil && !r.c.Independent && !r.c.v3() && r.panel == panel && r.c.NodeID == node && r.c.ListenPort == port && key != r.c.SnapshotKey && key != r.serverKey
}

// The ordinary tracker owns only the main debit. The fixed meter owns only
// the plugin debit, regardless of which authenticated entry provided the TCP.
type MainMeter interface {
	Wait(context.Context, int64) error
	Count(bool, int64)
}

func (r *Runtime) Shared(ctx context.Context, id string, bid, uid int, c net.Conn, dst M.Socksaddr, m MainMeter) error {
	if r == nil || r.c.v3() || m == nil {
		return rejected
	}
	return r.serve(ctx, nil, id, bid, uid, c, dst, m)
}

// A stale authenticated stream must not inherit a new epoch of the same binding.
func (r *Runtime) SharedEpoch(ctx context.Context, id string, bid, uid int, epoch string, c net.Conn, dst M.Socksaddr, m MainMeter) error {
	if r == nil || r.c.frontID == 0 || m == nil {
		return rejected
	}
	r.mu.RLock()
	h := r.ids[id]
	r.mu.RUnlock()
	if h == nil || h.b.Period != epoch {
		return rejected
	}
	return r.serve(ctx, h, id, bid, uid, c, dst, m)
}
