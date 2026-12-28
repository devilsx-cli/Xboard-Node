package dedicated

import (
	"context"
	"time"
)

func (l *ledger) checkpoint(c config, a *account) (*v3Checkpoint, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.failed {
		return nil, rejected
	}
	x := a.Offline
	if x.Pending != nil {
		return x.Pending, nil
	}
	if !a.Retired && a.Up == x.AckUp && a.Down == x.AckDown {
		return nil, nil
	}
	g := x.Lease
	x.Pending = &v3Checkpoint{v3Hello: c.hello(l.state.Offline.Holder), ID: g.ID, Epoch: g.Epoch, Inventory: g.Inventory,
		Binding: a.Binding, User: a.User, Period: a.Period, Seq: x.Seq + 1, Up: a.Up, Down: a.Down, Final: a.Retired}
	return x.Pending, l.save()
}
func (l *ledger) receipt(a *account, r v3Receipt) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	x := a.Offline
	if l.failed || !r.Accepted || r.Node != l.state.Node || x.Pending == nil || r.v3Checkpoint != *x.Pending {
		return rejected
	}
	x.Seq = r.Seq
	x.AckUp = r.Up
	x.AckDown = r.Down
	x.Pending = nil
	if r.Final {
		if !a.Retired || r.Up != a.Up || r.Down != a.Down {
			return rejected
		}
		delete(l.state.Accounts, r.ID)
	}
	return l.save()
}

// Run only AFTER applying a fresh authority and synchronously draining old
// slots. This is the only path that acknowledges surrender of a reservation.
func (l *ledger) settleV3(ctx context.Context, c config) error {
	batch, stop := context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	for _, a := range l.state.Accounts {
		// At most one replay plus a cumulative tail. Never rebuild an ambiguous event.
		for range 2 {
			event, err := l.checkpoint(c, a)
			if err != nil {
				return err
			}
			if event == nil {
				break
			}
			var ack v3Receipt
			if err = c.exchange(batch, "settle", event, &ack); err != nil {
				return err
			}
			if l.receipt(a, ack) != nil {
				return rejected
			}
			if event.Final {
				break
			}
		}
	}
	return nil
}

// Keep a single writer fence for this process. On transport loss only the
// existing slots can be retained; a restart never republishes an old grant.
func (r *Runtime) runV3(ctx context.Context, l *ledger) error {
	c := r.c
	if l.barrier(true) != nil {
		return rejected
	}
	l.state.Offline.Blocked = true
	ctx, cancel := context.WithCancel(ctx)
	defer func() { cancel(); r.withdraw(); r.sockets.Wait() }()
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	deny := func() error { r.withdraw(); return l.denyV3() }
	for ctx.Err() == nil {
		h := c.hello(l.state.Offline.Holder)
		var s v3Roster
		err := c.exchange(ctx, "sync", h, &s)
		if ctx.Err() != nil {
			return nil
		}
		if err == nil {
			if !s.valid(c, h, time.Now()) {
				err = rejected
			} else {
				// Retire expired or replaced grants before taking a slow disk lock.
				rows := make([]binding, 0, len(s.Leases))
				for _, g := range s.Leases {
					rows = append(rows, g.Route.binding)
				}
				r.retire(rows)
				err = l.accept(c, s, h, time.Now())
			}
		}
		if err != nil && err != disconnected {
			if deny() != nil {
				return rejected
			}
		} else {
			view, e := l.viewV3(c, time.Now())
			if e != nil {
				return rejected
			}
			if len(view.Bindings) == 0 {
				r.withdraw()
			} else if err == nil && r.publish(ctx, view, view.ssKey) != nil {
				r.withdraw()
			}
			if err == nil {
				e = l.settleV3(ctx, c)
				if ctx.Err() != nil {
					return nil
				}
				if e != nil && e != disconnected && deny() != nil {
					return rejected
				}
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
	}
	return nil
}
