package limiter

import "time"

// DynamicHold preserves an already imposed cap, never a previous kernel's
// cumulative counters. It is stored only inside the authenticated journal.
type DynamicHold struct {
	UUID        string
	Until       time.Time
	TriggerMbps float64
}

func (t *SpeedTracker) ActiveHolds(now time.Time) map[int]DynamicHold {
	t.mu.RLock()
	defer t.mu.RUnlock()
	p := t.policy
	if p == nil || !p.ActiveAt(now) {
		return nil
	}
	var holds map[int]DynamicHold
	var end time.Time
	for id, u := range t.users {
		if !u.until.After(now) {
			continue
		}
		if holds == nil {
			end = p.PeriodEnd(now)
			holds = make(map[int]DynamicHold)
		}
		until := u.until
		if !end.IsZero() && end.Before(until) {
			until = end
		}
		holds[id] = DynamicHold{UUID: u.uuid, Until: until, TriggerMbps: u.triggerMbps}
	}
	return holds
}

func (t *SpeedTracker) RestoreHolds(now time.Time, holds map[int]DynamicHold) {
	t.mu.Lock()
	defer t.mu.Unlock()
	p := t.policy
	if p == nil || !p.ActiveAt(now) {
		return
	}
	for id, h := range holds {
		u := t.users[id]
		if u == nil || u.uuid != h.UUID || p.Exempt[id] || !h.Until.After(now) || h.Until.Sub(now) > p.Hold || !u.until.IsZero() {
			continue
		}
		u.until = h.Until
		u.triggerMbps = h.TriggerMbps
		u.syncBucket(true, p)
		if u.base <= 0 {
			t.limited++
		}
	}
}
