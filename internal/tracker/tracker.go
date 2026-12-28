package tracker

import (
	"crypto/sha256"
	"encoding/binary"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cedar2025/xboard-node/internal/nlog"
)

// snapshot is an immutable point-in-time view of tracker state.
// It is swapped atomically so readers never block writers.
type snapshot struct {
	deviceOnce sync.Once
	deviceHash [sha256.Size]byte
	devices    map[int][]string
	aliveIPs   map[int]map[string]bool // userID → set of source IPs
	online     map[int]int             // userID → distinct IP count
	connCount  int
	inSpeed    int64
	outSpeed   int64
}

// Tracker computes per-user traffic deltas from cumulative counters
// provided by the kernel, and accumulates totals for panel reporting.
//
// Architecture: the kernel maintains per-user atomic counters and IP sets.
// Each tick, the service calls Process() with cumulative per-user traffic.
// Tracker computes deltas against the previous cycle's values — O(users),
// not O(connections).
//
// Thread safety: Process() acquires mu to update internal state, then
// atomically publishes online and speed metrics. Accumulated traffic stays
// under mu until FlushTraffic transfers ownership to the reporter.
type Tracker struct {
	mu sync.Mutex

	// lastSeen stores the cumulative traffic from the previous Process() call.
	// Protected by mu — only written by Process.
	lastSeen map[int][2]int64 // userID → [upload, download] cumulative

	// pending accumulates deltas between flushes.
	// Protected by mu — written by Process, drained by FlushTraffic.
	pendingTraffic map[int][2]int64

	// live holds the current snapshot, swapped atomically.
	// Readers load this pointer without any lock.
	live atomic.Pointer[snapshot]

	// Each transport acknowledges its own view; the panel expires stale devices.
	restDevices, wsDevices deviceCursor
}

func New() *Tracker {
	t := &Tracker{
		lastSeen:       make(map[int][2]int64),
		pendingTraffic: make(map[int][2]int64),
	}
	// Publish initial empty snapshot.
	t.live.Store(&snapshot{
		aliveIPs: make(map[int]map[string]bool),
		online:   make(map[int]int),
	})
	return t
}

// Process computes per-user traffic deltas from cumulative kernel counters.
// Also stores alive IPs and connection count. O(users).
//
// This is the only writer to lastSeen and pendingTraffic.
// After computing deltas, it publishes a new snapshot for lock-free reads.
func (t *Tracker) Process(
	cumTraffic map[int][2]int64,
	kernelAliveIPs map[int]map[string]bool,
	connCount int,
) {
	t.mu.Lock()
	defer t.mu.Unlock()

	var cycleIn, cycleOut int64

	for uid, cum := range cumTraffic {
		prev := t.lastSeen[uid]
		deltaUp := cum[0] - prev[0]
		deltaDown := cum[1] - prev[1]

		// Guard against counter reset (kernel restart).
		if deltaUp < 0 {
			deltaUp = cum[0]
		}
		if deltaDown < 0 {
			deltaDown = cum[1]
		}

		t.lastSeen[uid] = cum

		if deltaUp > 0 || deltaDown > 0 {
			cur := t.pendingTraffic[uid]
			cur[0] += deltaUp
			cur[1] += deltaDown
			t.pendingTraffic[uid] = cur

			cycleOut += deltaUp
			cycleIn += deltaDown
		}
	}

	// Compute online from alive IPs.
	online := make(map[int]int, len(kernelAliveIPs))
	for uid, ips := range kernelAliveIPs {
		online[uid] = len(ips)
	}

	// Publish new snapshot (readers will see this atomically).
	t.live.Store(&snapshot{
		aliveIPs:  kernelAliveIPs, // kernel provides fresh copy each tick
		online:    online,
		connCount: connCount,
		inSpeed:   cycleIn,
		outSpeed:  cycleOut,
	})
}

// FlushTraffic returns accumulated per-user traffic and resets the pending buffer.
func (t *Tracker) FlushTraffic() map[int][2]int64 {
	t.mu.Lock()
	data := t.pendingTraffic
	t.pendingTraffic = make(map[int][2]int64, len(data))
	t.mu.Unlock()
	return data
}

// RestoreTraffic adds traffic back (used when push to panel fails).
func (t *Tracker) RestoreTraffic(data map[int][2]int64) {
	t.mu.Lock()
	for uid, d := range data {
		cur := t.pendingTraffic[uid]
		cur[0] += d[0]
		cur[1] += d[1]
		t.pendingTraffic[uid] = cur
	}
	t.mu.Unlock()
}

// HasTraffic returns true if there is accumulated traffic to report.
func (t *Tracker) HasTraffic() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.pendingTraffic) > 0
}

type deviceCursor struct {
	hash [sha256.Size]byte
	sent time.Time
}

func (s *snapshot) prepareDevices() {
	s.devices = make(map[int][]string, len(s.aliveIPs))
	ids := make([]int, 0, len(s.aliveIPs))
	// One backing array per immutable snapshot, with each user's capacity fenced.
	total := 0
	for _, ips := range s.aliveIPs {
		total += len(ips)
	}
	pool := make([]string, total)
	for uid, ips := range s.aliveIPs {
		ids = append(ids, uid)
		list := pool[:0:len(ips)]
		pool = pool[len(ips):]
		for ip := range ips {
			list = append(list, ip)
		}
		sort.Strings(list)
		s.devices[uid] = list
	}
	sort.Ints(ids)
	h := sha256.New()
	var uidBytes [8]byte
	for _, id := range ids {
		binary.BigEndian.PutUint64(uidBytes[:], uint64(id))
		h.Write(uidBytes[:])
		for _, ip := range s.devices[id] {
			h.Write([]byte(ip))
			h.Write([]byte{0})
		}
		h.Write([]byte{0})
	}
	copy(s.deviceHash[:], h.Sum(nil))
}

// Device snapshots are immutable while REST and WS encode them concurrently.
func (t *Tracker) deviceReport(cursor *deviceCursor, now time.Time) map[int][]string {
	s := t.live.Load()
	s.deviceOnce.Do(s.prepareDevices)
	t.mu.Lock()
	defer t.mu.Unlock()
	if cursor.hash == s.deviceHash && now.Sub(cursor.sent) < 2*time.Minute {
		return nil
	}
	*cursor = deviceCursor{s.deviceHash, now}
	return s.devices
}
func (t *Tracker) FlushAliveIPs() map[int][]string { return t.deviceReport(&t.restDevices, time.Now()) }
func (t *Tracker) WSDevices() map[int][]string     { return t.deviceReport(&t.wsDevices, time.Now()) }
func (t *Tracker) RetryAliveIPs() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.restDevices = deviceCursor{}
}

// CurrentOnline returns a snapshot copy of user_id → device count (distinct IPs).
// Lock-free: reads from live snapshot.
func (t *Tracker) CurrentOnline() map[int]int {
	s := t.live.Load()
	cp := make(map[int]int, len(s.online))
	for k, v := range s.online {
		cp[k] = v
	}
	return cp
}

// LogStats logs current tracking statistics.
// Lock-free: reads from live snapshot.
func (t *Tracker) LogStats() {
	s := t.live.Load()
	nlog.TrackerStats(s.connCount, len(s.online))
}

// ActiveConnections returns the last observed active connection count.
// Lock-free: reads from live snapshot.
func (t *Tracker) ActiveConnections() int {
	return t.live.Load().connCount
}

// TotalConnections is deprecated — no longer tracked per-connection.
// Returns 0 for backward compatibility.
func (t *Tracker) TotalConnections() int64 {
	return 0
}

// InboundSpeed returns the last observed inbound (download) speed in bytes/second.
// Lock-free: reads from live snapshot.
func (t *Tracker) InboundSpeed() int64 {
	return t.live.Load().inSpeed / 10
}

// OutboundSpeed returns the last observed outbound (upload) speed in bytes/second.
// Lock-free: reads from live snapshot.
func (t *Tracker) OutboundSpeed() int64 {
	return t.live.Load().outSpeed / 10
}
