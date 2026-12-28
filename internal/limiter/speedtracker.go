package limiter

import (
	"math"
	"sync"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"golang.org/x/time/rate"
)

type SpeedTrackerLogCallback func(string)

type speedUser struct {
	uuid               string
	base               int
	bucket             *rate.Limiter
	until              time.Time
	triggerMbps        float64
	start              time.Time
	baseline, previous [2]int64
}

type SpeedTracker struct {
	limiter *Limiter
	mu      sync.RWMutex
	users   map[int]*speedUser
	byUUID  map[string]*rate.Limiter
	managed bool
	policy  *config.DynamicLimitPolicy
	limited int
	logFunc SpeedTrackerLogCallback
}

func NewSpeedTracker(l *Limiter) *SpeedTracker { return &SpeedTracker{limiter: l} }

// Panel-managed connections retain a bucket even when initially unlimited.
func (t *SpeedTracker) EnablePanelUpdates() { t.managed = true }

// Replace the sampling policy in place. Existing sessions keep their bucket.
func (t *SpeedTracker) SetDynamicPolicy(p *config.DynamicLimitPolicy) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.policy = p
	t.limited = 0
	for _, u := range t.users {
		u.until = time.Time{}
		u.start = time.Time{}
		u.syncBucket(t.managed, p)
		if u.base > 0 {
			t.limited++
		}
	}
}

func (t *SpeedTracker) SetLogCallback(f SpeedTrackerLogCallback) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.logFunc = f
}

func bucketRate(mbps int) (rate.Limit, int) {
	if mbps <= 0 {
		return rate.Inf, 64 * 1024
	}
	bytes := min(mbps, math.MaxInt/125000) * 125000
	return rate.Limit(bytes), max(64*1024, bytes)
}

func (u *speedUser) syncBucket(dynamic bool, policy *config.DynamicLimitPolicy) {
	effective := u.base
	if !u.until.IsZero() && (effective <= 0 || policy.LimitMbps < effective) {
		effective = policy.LimitMbps
	}
	speed, burst := bucketRate(effective)
	if u.bucket == nil {
		if dynamic || effective > 0 {
			u.bucket = rate.NewLimiter(speed, burst)
		}
	} else if u.bucket.Limit() != speed {
		u.bucket.SetBurst(burst)
		u.bucket.SetLimit(speed)
	}
}

func (t *SpeedTracker) UpdateBuckets() {
	t.limiter.mu.RLock()
	t.mu.Lock()
	users := make(map[int]*speedUser, len(t.limiter.users))
	// GetLimiter reads under t.mu. Reuse the index, not the buckets it references.
	uuids := t.byUUID
	if uuids == nil || len(uuids) > 2*len(t.limiter.users) {
		uuids = make(map[string]*rate.Limiter, len(t.limiter.users))
	} else {
		clear(uuids)
	}
	t.limited = 0
	for id, spec := range t.limiter.users {
		if spec.UUID == "" {
			continue
		}
		dynamic := t.managed || (t.policy != nil && !t.policy.Exempt[id])
		u := t.users[id]
		if u == nil || u.uuid != spec.UUID {
			u = &speedUser{uuid: spec.UUID}
		}
		u.base = spec.SpeedLimit
		u.syncBucket(dynamic, t.policy)
		if u.base <= 0 && !dynamic {
			continue
		}
		users[id] = u
		uuids[u.uuid] = u.bucket
		if u.bucket.Limit() != rate.Inf {
			t.limited++
		}
	}
	t.users = users
	t.byUUID = uuids
	log := t.logFunc
	t.mu.Unlock()
	t.limiter.mu.RUnlock()
	if log != nil {
		log("buckets updated")
	}
}

func (t *SpeedTracker) GetLimiter(uuid string) *rate.Limiter {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.byUUID[uuid]
}
func (t *SpeedTracker) HasLimits() bool { return t.LimitedUserCount() > 0 }
func (t *SpeedTracker) LimitedUserCount() int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.limited
}

type DynamicLimitStatus struct {
	SpeedMbps        int     `json:"speed_mbps"`
	TriggerMbps      float64 `json:"trigger_mbps"`
	RemainingSeconds int     `json:"remaining_seconds"`
}

// An empty snapshot clears previous hits. A nil snapshot means disabled.
func (t *SpeedTracker) DynamicLimits(now time.Time) map[int]DynamicLimitStatus {
	t.mu.RLock()
	defer t.mu.RUnlock()
	p := t.policy
	if p == nil {
		return nil
	}
	hits := make(map[int]DynamicLimitStatus)
	if t.limited == 0 || !p.ActiveAt(now) {
		return hits
	}
	var end time.Time
	for id, u := range t.users {
		if !u.until.After(now) || (u.base > 0 && u.base <= p.LimitMbps) {
			continue
		}
		if len(hits) == 0 {
			end = p.PeriodEnd(now)
		}
		until := u.until
		if !end.IsZero() && end.Before(until) {
			until = end
		}
		hits[id] = DynamicLimitStatus{
			SpeedMbps:        p.LimitMbps,
			TriggerMbps:      math.Round(u.triggerMbps*100) / 100,
			RemainingSeconds: int(math.Ceil(until.Sub(now).Seconds())),
		}
	}
	return hits
}

// Observe reads the kernel's cumulative counters without draining accounting data.
func (t *SpeedTracker) Observe(now time.Time, traffic map[int][2]int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	p := t.policy
	if p == nil {
		return
	}
	active := p.ActiveAt(now)
	for id, u := range t.users {
		if p.Exempt[id] {
			continue
		}
		if !u.until.IsZero() {
			if active && now.Before(u.until) {
				continue
			}
			u.until = time.Time{}
			u.start = time.Time{}
			u.syncBucket(true, p)
			if u.base <= 0 {
				t.limited--
			}
		}
		counters, ok := traffic[id]
		if !active || !ok || counters[0] < 0 || counters[1] < 0 {
			u.start = time.Time{}
			continue
		}
		if u.start.IsZero() || !now.After(u.start) || counters[0] < u.previous[0] || counters[1] < u.previous[1] {
			u.start = now
			u.baseline = counters
		}
		u.previous = counters
		elapsed := now.Sub(u.start)
		if elapsed < p.Window {
			continue
		}
		bytes := float64(counters[0]-u.baseline[0]) + float64(counters[1]-u.baseline[1])
		u.start = now
		u.baseline = counters
		bytesPerSecond := bytes / elapsed.Seconds()
		if bytesPerSecond <= float64(p.TriggerMbps)*125000 || (u.base > 0 && u.base <= p.LimitMbps) {
			continue
		}
		u.triggerMbps = bytesPerSecond / 125000
		u.until = now.Add(p.Hold)
		u.syncBucket(true, p)
		if u.base <= 0 {
			t.limited++
		}
	}
}
