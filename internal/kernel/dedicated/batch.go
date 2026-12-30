package dedicated

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/google/uuid"
)

// R3 ordinary only. The panel owns the 8 MiB sliding reservation. A
// journaled slice is permission, NOT usage: only Write's returned prefix is
// consumed. After a hard crash any unresolved slice is an upper bound, never
// a guessed debit. One immutable batch may overlap new writes from the SAME
// remaining window. Neither a poll nor a timeout can replenish it.
var manualReview = errors.New("dedicated batch requires reconciliation")

var permanentRefusal = errors.New("dedicated usage conflict")
var pausedRefusal = errors.New("dedicated usage denied")

const batchInterval = 350 * time.Millisecond

const localSlice = 64 << 10
const sendAt = 2 << 20

func (a *account) signal() {
	if a.changed != nil {
		close(a.changed)
		a.changed = nil
	}
}
func (l *ledger) kick() {
	select {
	case l.notify <- struct{}{}:
	default:
	}
}
func (a *account) spendable() int64 { return a.Left + a.Exposure - a.writing }
func (a *account) dirty() bool      { return a.Pending != nil || a.Up+a.Down != 0 || a.crashed || a.Drain }

// The sequence only disambiguates retries. Authorization is the device,
// holder, tenant and exact lease on the server, never this public digest.
func (a *account) eventID() string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("dx-delivered-v1\n%s\n%d", a.Period, a.Turn)))
	var id uuid.UUID
	copy(id[:], sum[:16])
	id[6] = id[6]&15 | 64
	id[8] = id[8]&63 | 128
	return id.String()
}

func (m *meter) reserve(ctx context.Context, n int64) int64 {
	l, a := m.store, m.a
	l.mu.Lock()
	defer l.mu.Unlock()
	for ctx.Err() == nil && !l.failed && !a.held && !a.crashed && !a.Retired && !a.Drain && l.meters[a.Binding] == m {
		free := a.spendable()
		// Never truncate a read at a renewable window boundary. A genuine
		// partial last block is permitted only when no refill is outstanding.
		due := a.Pending != nil || a.Up+a.Down > 0 || a.writing > 0
		if !a.Parked && (free >= max(n, 1) || !due) {
			if free <= 0 {
				return 0
			}
			if n == 0 {
				return 1
			}
			take := min(free, n)
			if a.Exposure-a.writing < take {
				arm := min(a.Left, localSlice)
				a.Left -= arm
				a.Exposure += arm
				if l.save() != nil {
					return 0
				}
			}
			a.writing += take
			return take
		}
		if a.changed == nil {
			a.changed = make(chan struct{})
		}
		changed := a.changed
		if a.Pending == nil && a.Up+a.Down > 0 {
			l.kick()
		}
		l.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-changed:
		}
		l.mu.Lock()
	}
	return 0
}

// Every reserved range is finished exactly once, even on a short write,
// cancellation or post-reservation expiry. The next durable mutation
// includes the delivered counts and the (smaller) unresolved upper bound.
func (m *meter) written(allowed, sent int64, down bool) bool {
	l, a := m.store, m.a
	l.mu.Lock()
	defer l.mu.Unlock()
	defer a.signal()
	if allowed <= 0 || allowed > a.writing || sent < 0 || sent > allowed || l.failed {
		l.failed = true
		return false
	}
	a.writing -= allowed
	a.Exposure -= sent
	if down {
		a.Down += sent
		m.delta[1] += sent
	} else {
		a.Up += sent
		m.delta[0] += sent
	}
	if a.Pending == nil && (a.Up+a.Down >= sendAt || a.spendable() == 0) {
		l.kick()
	}
	return true
}

// Only the flush worker owns the pending batch. The sequence, payload and
// paused bit survive transport loss independently of subsequent payloads.
func (l *ledger) batch(ctx context.Context, c config, a *account) {
	l.mu.Lock()
	if l.failed || a.Refused || a.sending != nil || ctx.Err() != nil || !a.dirty() {
		l.mu.Unlock()
		return
	}
	if a.Pending == nil && a.Up+a.Down > 0 {
		// Near exhaustion park until confirmation: no second writer can spend
		// the suffix while the server has a complete, unacknowledged tail.
		a.Parked = a.spendable() < 1<<20 && a.writing == 0 && !a.crashed
		if !a.crashed {
			a.Left += a.Exposure - a.writing
			a.Exposure = a.writing
		}
		a.Pending = &usageEvent{EventID: a.eventID(), BindingID: a.Binding, UserID: a.User, PeriodID: a.Period, Upload: a.Up, Download: a.Down}
		a.Up, a.Down = 0, 0
		if l.save() != nil {
			a.signal()
			l.mu.Unlock()
			return
		}
	}
	event := usageEvent{EventID: a.eventID(), BindingID: a.Binding, UserID: a.User, PeriodID: a.Period}
	phase := "drain"
	if a.Pending != nil {
		event = *a.Pending
		phase = "batch"
		if a.Parked {
			phase = "park"
		}
		if a.Staged {
			phase = ""
		}
	} else if a.crashed {
		phase = "incident"
		event.Upload = a.Exposure
	}
	a.sending = make(chan struct{})
	l.mu.Unlock()
	var left int64
	var err error
	if phase == "batch" || phase == "park" {
		left, err = c.postMeter(ctx, event, phase)
		if err == nil && left == 0 {
			l.mu.Lock()
			a.Staged = true
			err = l.save()
			l.mu.Unlock()
			phase = ""
		} else if err == nil {
			err = rejected
		}
	}
	if err == nil {
		left, err = c.postMeter(ctx, event, phase)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	defer a.signal()
	close(a.sending)
	a.sending = nil
	if err == manualReview && !l.failed {
		// A fresh post-revocation claim is evidence, never authority to debit.
		// Its server-side audit receipt is durable. Do not turn it into a grant.
		a.Review = true
		left = 0
		err = nil
		log.Print("dedicated: unresolved tail recorded for review, no automatic debit")
	}
	if err != nil || l.failed {
		if err == permanentRefusal && !l.failed {
			// Persist the original event and any suffix without granting or
			// acknowledging a byte. A restart is not manual reconciliation.
			a.Refused, a.held = true, true
			if l.save() != nil {
				log.Print("dedicated usage state unavailable; denying traffic")
				return
			}
			log.Print("dedicated: refused batch retained for review; entitlement suspended")
			return
		}
		if err == pausedRefusal {
			a.held = true
		}
		a.retryAt = time.Now().Add(batchInterval)
		log.Print("dedicated: delivered batch unconfirmed; retrying without new credit")
		return
	}
	if phase == "drain" || phase == "incident" {
		if left != 0 {
			return
		}
		a.Exposure = 0
		a.Drain = false
		a.crashed = false
		a.Left = 0
		a.held = true
	} else {
		// A reply may have been lost *after* both ledgers advanced. The
		// pending event remains immutable until this local atomic replace.
		// Never give back bytes sent by concurrent writers during that round trip.
		unreported := a.Up + a.Down + a.Exposure
		a.Left = max(0, min(a.Left+event.Upload+event.Download, left-unreported))
		a.Turn++
		a.Pending = nil
		a.Staged = false
		a.Parked = false
		a.held = a.crashed || left == 0 || a.Review
		if left == 0 && !a.crashed {
			a.Exposure = a.writing
		}
	}
	if l.save() != nil {
		log.Print("dedicated usage state unavailable; denying traffic")
		return
	}
	if a.dirty() && (a.Up+a.Down >= sendAt || a.crashed || a.held) {
		l.kick()
	}
}

// No live stream may consume a range while we retire unused reservations.
func (l *ledger) closeBatches(ctx context.Context, c config) {
	l.mu.Lock()
	for _, m := range l.meters {
		a := m.a
		if !a.crashed && a.writing == 0 && !a.Retired {
			a.Left += a.Exposure
			a.Exposure = 0
			a.Drain = true
		}
	}
	if !l.failed {
		_ = l.save()
	}
	l.mu.Unlock()
	// At most one pending event, one accumulated suffix, and the drain.
	for i := 0; i < 3 && ctx.Err() == nil; i++ {
		l.flush(ctx, c)
	}
}
