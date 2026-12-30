package singbox

import (
	"context"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing/common/buf"
	singM "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"golang.org/x/time/rate"

	"github.com/cedar2025/xboard-node/internal/nlog"
)

// ipPool caches ipSnapshot maps to reduce allocations.
var ipPool = sync.Pool{
	New: func() interface{} {
		return make(map[string]struct{}, 16)
	},
}

// ─── Per-user statistics ────────────────────────────────────────────────────

// userStats holds per-user traffic counters and alive IP tracking.
// Traffic counters are lock-free atomics (read on every packet).
// IP tracking uses a lightweight mutex (only touched at connect/disconnect).
type userStats struct {
	// Post-write batches already charge the main plan on the panel.
	dedicatedUp, dedicatedDown atomic.Int64
	upload                     atomic.Int64
	download                   atomic.Int64

	mu        sync.RWMutex   // RWMutex for concurrent reads
	ips       map[string]int // sourceIP → refcount (number of active conns from that IP)
	connCount int            // total active connections
}

// addConn registers a new connection from sourceIP.
func (u *userStats) addConn(sourceIP string) {
	u.mu.Lock()
	// Allocate on first use and reuse across reconnects.
	if u.ips == nil {
		u.ips = make(map[string]int)
	}
	u.connCount++
	u.ips[sourceIP]++
	u.mu.Unlock()
}

// removeConn unregisters a connection from sourceIP.
func (u *userStats) removeConn(sourceIP string) {
	u.mu.Lock()
	u.connCount--
	u.ips[sourceIP]--
	if u.ips[sourceIP] <= 0 {
		delete(u.ips, sourceIP)
	}
	u.mu.Unlock()
}

// distinctIPs returns the number of distinct IPs currently connected.
func (u *userStats) distinctIPs() int {
	u.mu.Lock()
	n := len(u.ips)
	u.mu.Unlock()
	return n
}

// ipSnapshot returns a pooled copy of the current IP set.
func (u *userStats) ipSnapshot() map[string]struct{} {
	cp := ipPool.Get().(map[string]struct{})
	for k := range cp {
		delete(cp, k)
	}
	u.mu.Lock()
	for ip := range u.ips {
		cp[ip] = struct{}{}
	}
	u.mu.Unlock()
	return cp
}

// releaseIPSnapshot returns the snapshot to pool.
// Large maps are discarded to prevent memory bloat.
func releaseIPSnapshot(m map[string]struct{}) {
	// Discard large maps to prevent pool memory bloat
	if len(m) > 64 {
		return
	}
	ipPool.Put(m)
}

// aliveIPList returns the set of alive IPs as a boolean map (for reporting).
func (u *userStats) aliveIPList() (map[string]bool, int) {
	u.mu.RLock()
	defer u.mu.RUnlock()
	if len(u.ips) == 0 {
		return nil, u.connCount
	}
	result := make(map[string]bool, len(u.ips))
	for ip := range u.ips {
		result[ip] = true
	}
	return result, u.connCount
}

// ─── ConnTracker ────────────────────────────────────────────────────────────

// ConnTracker provides per-user traffic counting, alive IP tracking, device
// limit gate-keeping, and per-user speed limiting for the sing-box kernel.
//
// Traffic collection only reads per-user counters. Connections are indexed
// separately, so revoking a user only visits that user's active sessions.
//
// The per-connection wrapper (trackedConn) is still needed for:
//   - Hooking into sing's ReadCounter/WriteCounter for zero-copy byte counting
//   - Close callback to decrement IP refcounts
//   - Per-connection rate limit token accumulation (amortized WaitN)
type ConnTracker struct {
	usersMu           sync.RWMutex
	users             map[int]*userStats
	uuidMap           map[string]int
	managedInbound    string
	connMap           map[uint64]connectionRef
	connectionsByUUID map[string]map[uint64]struct{}

	guardSS2022 atomic.Bool
	idCounter   atomic.Uint64
	// Size periodic snapshots for users with recorded traffic.
	lastTrafficSize atomic.Int64

	// speedLimitFunc resolves a user UUID to a *rate.Limiter.
	speedLimitFunc atomic.Pointer[func(uuid string) *rate.Limiter]

	// deviceLimitFunc resolves a user UUID to their device limit.
	deviceLimitFunc atomic.Pointer[func(uuid string) (int, bool)]

	// Multi-node device state from panel
	globalDevices    map[int]map[string]bool // userID → IP → exists
	globalMu         sync.RWMutex
	globalLastUpdate time.Time
}

type connectionRef struct {
	uuid   string
	closer io.Closer
}

// NewConnTracker creates a tracker.
func NewConnTracker(_ int) *ConnTracker {
	return &ConnTracker{
		users:             make(map[int]*userStats),
		uuidMap:           make(map[string]int),
		connMap:           make(map[uint64]connectionRef),
		connectionsByUUID: make(map[string]map[uint64]struct{}),
		globalDevices:     make(map[int]map[string]bool),
	}
}

// SetSpeedLimitFunc configures the per-user speed limit lookup.
func (t *ConnTracker) SetSpeedLimitFunc(fn func(uuid string) *rate.Limiter) {
	t.speedLimitFunc.Store(&fn)
}

// SetDeviceLimitFunc configures the per-user device limit lookup for gate-keeping.
func (t *ConnTracker) SetDeviceLimitFunc(fn func(uuid string) (int, bool)) {
	t.deviceLimitFunc.Store(&fn)
}

// SetUserMap replaces the UUID→userID mapping and ensures per-user stats
// structs exist for all users. A removed credential cannot register new
// sessions on the managed inbound. Its final traffic remains reportable.
func (t *ConnTracker) SetUserMap(m map[string]int, managedInbound string) {
	t.usersMu.Lock()
	var revoked []io.Closer
	for uuid, uid := range t.uuidMap {
		if m[uuid] != uid {
			revoked = t.appendUserConnectionsLocked(revoked, uuid)
		}
	}
	t.uuidMap = m
	t.managedInbound = managedInbound
	for _, uid := range m {
		if _, ok := t.users[uid]; !ok {
			t.users[uid] = &userStats{}
		}
	}
	t.usersMu.Unlock()
	for _, conn := range revoked {
		_ = conn.Close()
	}
}

// UpdateGlobalDevices syncs global device state from panel.
func (t *ConnTracker) UpdateGlobalDevices(users map[int][]string) {
	t.globalMu.Lock()
	t.globalDevices = make(map[int]map[string]bool, len(users))
	for uid, ips := range users {
		m := make(map[string]bool, len(ips))
		for _, ip := range ips {
			m[ip] = true
		}
		t.globalDevices[uid] = m
	}
	t.globalLastUpdate = time.Now()
	t.globalMu.Unlock()
	nlog.Core().Debug("global device state updated", "users", len(users))
}

// ClearGlobalDevices resets global device state (on WS disconnect).
func (t *ConnTracker) ClearGlobalDevices() {
	t.globalMu.Lock()
	t.globalDevices = make(map[int]map[string]bool)
	t.globalLastUpdate = time.Time{}
	t.globalMu.Unlock()
	nlog.Core().Debug("global device state cleared")
}

// ─── adapter.ConnectionTracker ──────────────────────────────────────────────

// RoutedConnection wraps a TCP conn to count bytes per-user, track IPs,
// and optionally rate-limit. Gate-keeps device limits at connection time.
func (t *ConnTracker) RoutedConnection(
	ctx context.Context, conn net.Conn,
	metadata adapter.InboundContext,
	_ adapter.Rule, _ adapter.Outbound,
) net.Conn {
	return t.routedTCP(ctx, conn, metadata, 0)
}

// Recheck the exact main principal before device admission or debit. The
// ordinary map may change between resolving a front lease and registering it.
func (t *ConnTracker) routedTCP(ctx context.Context, conn net.Conn, metadata adapter.InboundContext, expectedUID int) net.Conn {
	uuid := metadata.User
	sourceIP := metadata.Source.Addr.String()

	t.usersMu.RLock()
	uid := t.uuidMap[uuid]
	us := t.users[uid]
	t.usersMu.RUnlock()
	if expectedUID != 0 && (uid != expectedUID || us == nil) {
		conn.Close()
		return conn
	}
	// Device limit gate-keeping
	if dlf := t.deviceLimitFunc.Load(); dlf != nil {
		if limit, hasLimit := (*dlf)(uuid); hasLimit {
			if t.checkDeviceGate(us, uid, sourceIP, limit) {
				nlog.Core().Info("singbox: device limit gate-keep, rejecting connection",
					"user", uuid, "ip", sourceIP, "limit", limit)
				conn.Close()
				return conn
			}
		}
	}

	connID := t.idCounter.Add(1)

	var lim *rate.Limiter
	if slf := t.speedLimitFunc.Load(); slf != nil {
		lim = (*slf)(uuid)
	}

	if t.guardSS2022.Load() && (metadata.InboundType == "shadowsocks" || metadata.Inbound == "shadowsocks-in") {
		conn = &ssSession{Conn: conn}
	}
	tracked := &trackedConn{
		Conn:     conn,
		tracker:  t,
		us:       us,
		connID:   connID,
		sourceIP: sourceIP,
		limiter:  lim,
		ctx:      ctx,
	}
	if !t.registerConnection(uuid, metadata.Inbound, sourceIP, uid, us, connID, tracked) {
		_ = conn.Close()
		return conn
	}
	return tracked
}

// RoutedPacketConnection tracks UDP traffic and registers its session for revocation.
func (t *ConnTracker) RoutedPacketConnection(
	ctx context.Context, conn N.PacketConn,
	metadata adapter.InboundContext,
	_ adapter.Rule, _ adapter.Outbound,
) N.PacketConn {
	uuid := metadata.User
	sourceIP := metadata.Source.Addr.String()

	t.usersMu.RLock()
	uid := t.uuidMap[uuid]
	us := t.users[uid]
	t.usersMu.RUnlock()

	// Device limit gate-keeping
	if dlf := t.deviceLimitFunc.Load(); dlf != nil {
		if limit, hasLimit := (*dlf)(uuid); hasLimit {
			if t.checkDeviceGate(us, uid, sourceIP, limit) {
				nlog.Core().Info("singbox: device limit gate-keep, rejecting UDP connection",
					"user", uuid, "ip", sourceIP, "limit", limit)
				conn.Close()
				return conn
			}
		}
	}

	connID := t.idCounter.Add(1)

	var lim *rate.Limiter
	if slf := t.speedLimitFunc.Load(); slf != nil {
		lim = (*slf)(uuid)
	}

	tracked := &trackedPacketConn{
		PacketConn: conn,
		tracker:    t,
		us:         us,
		connID:     connID,
		sourceIP:   sourceIP,
		limiter:    lim,
		ctx:        ctx,
	}
	if !t.registerConnection(uuid, metadata.Inbound, sourceIP, uid, us, connID, tracked) {
		_ = conn.Close()
		return conn
	}
	return tracked
}

func (t *ConnTracker) registerConnection(uuid, inbound, sourceIP string, uid int, stats *userStats, id uint64, conn io.Closer) bool {
	t.usersMu.Lock()
	defer t.usersMu.Unlock()
	if uid != t.uuidMap[uuid] || (uid == 0 && uuid != "" && t.managedInbound != "" && inbound == t.managedInbound) {
		return false
	}
	if stats != nil {
		stats.addConn(sourceIP)
		ids := t.connectionsByUUID[uuid]
		if ids == nil {
			ids = make(map[uint64]struct{})
			t.connectionsByUUID[uuid] = ids
		}
		ids[id] = struct{}{}
	}
	t.connMap[id] = connectionRef{uuid: uuid, closer: conn}
	return true
}

// checkDeviceGate rejects connections exceeding device limit.
// Strategy: merge local + global state when fresh; local-only when stale.
func (t *ConnTracker) checkDeviceGate(us *userStats, userID int, sourceIP string, limit int) bool {
	if us == nil || limit <= 0 {
		return false
	}

	us.mu.RLock()
	defer us.mu.RUnlock()
	if us.ips[sourceIP] > 0 {
		return false
	}

	// Global IP sets are immutable after publication.
	t.globalMu.RLock()
	var globalIPs map[string]bool
	if time.Since(t.globalLastUpdate) <= 60*time.Second {
		globalIPs = t.globalDevices[userID]
	}
	t.globalMu.RUnlock()
	if globalIPs[sourceIP] || len(us.ips)+len(globalIPs) < limit {
		return false
	}

	// A new IP wins a slot if fewer than limit distinct IPs sort before it.
	earlier := 0
	for ip := range us.ips {
		if ip < sourceIP {
			earlier++
			if earlier == limit {
				return true
			}
		}
	}
	for ip := range globalIPs {
		if ip < sourceIP && us.ips[ip] == 0 {
			earlier++
			if earlier == limit {
				return true
			}
		}
	}
	return false
}

// ─── Public API ─────────────────────────────────────────────────────────────

// GetUserTraffic returns per-user cumulative traffic and alive IPs.
// This is O(users), not O(connections).
func (t *ConnTracker) GetUserTraffic() (traffic map[int][2]int64, aliveIPs map[int]map[string]bool, connCount int) {
	t.usersMu.RLock()
	traffic = make(map[int][2]int64, int(t.lastTrafficSize.Load()))
	aliveIPs = make(map[int]map[string]bool, len(t.connectionsByUUID))
	for uid, us := range t.users {
		up := us.upload.Load()
		down := us.download.Load()
		if up > 0 || down > 0 {
			traffic[uid] = [2]int64{up, down}
		}

		ips, count := us.aliveIPList()
		if ips != nil {
			aliveIPs[uid] = ips
		}

		connCount += count
	}
	t.usersMu.RUnlock()
	t.lastTrafficSize.Store(int64(len(traffic)))
	return
}

// CloseByID force-closes a connection by its ID.
func (t *ConnTracker) CloseByID(externalID string) bool {
	digits, ok := strings.CutPrefix(externalID, "sb-")
	if !ok || len(digits) == 0 || len(digits) > 13 {
		return false
	}
	id, err := strconv.ParseUint(digits, 36, 64)
	if err != nil || id == 0 || strconv.FormatUint(id, 36) != digits {
		return false
	}
	t.usersMu.RLock()
	ref, ok := t.connMap[id]
	t.usersMu.RUnlock()
	if !ok {
		return false
	}
	_ = ref.closer.Close()
	return true
}

// CloseByUUID force-closes ALL connections for a given user UUID.
func (t *ConnTracker) CloseByUUID(uuid string) int {
	t.usersMu.RLock()
	connections := t.appendUserConnectionsLocked(nil, uuid)
	t.usersMu.RUnlock()
	for _, conn := range connections {
		_ = conn.Close()
	}
	return len(connections)
}

func (t *ConnTracker) appendUserConnectionsLocked(conns []io.Closer, uuid string) []io.Closer {
	for id := range t.connectionsByUUID[uuid] {
		conns = append(conns, t.connMap[id].closer)
	}
	return conns
}

// ActiveCount returns the total number of active connections.
func (t *ConnTracker) ActiveCount() int {
	t.usersMu.RLock()
	total := 0
	for _, us := range t.users {
		us.mu.Lock()
		total += us.connCount
		us.mu.Unlock()
	}
	t.usersMu.RUnlock()
	return total
}

// removeConnRef removes the connection reference from connMap on close.
func (t *ConnTracker) removeConnRef(connID uint64) {
	t.usersMu.Lock()
	if ref, ok := t.connMap[connID]; ok {
		ids := t.connectionsByUUID[ref.uuid]
		delete(ids, connID)
		if len(ids) == 0 {
			delete(t.connectionsByUUID, ref.uuid)
		}
	}
	delete(t.connMap, connID)
	t.usersMu.Unlock()
}

// ─── trackedConn (TCP) ──────────────────────────────────────────────────────

// RateLimitedWriter wraps a Writer with non-blocking rate limiting.
// Uses AllowN for instant checks and context-aware waiting when needed.
type RateLimitedWriter struct {
	writer  io.Writer
	limiter *rate.Limiter
	ctx     context.Context
}

// waitBytes splits accounting into chunks small enough for a rate change on a live
// connection. All finite buckets in SpeedTracker have a burst of at least 64 KiB.
func waitBytes(ctx context.Context, bucket *rate.Limiter, size int64) error {
	if bucket == nil || size <= 0 || bucket.Limit() == rate.Inf {
		return nil
	}
	for size > 0 {
		burst := bucket.Burst()
		chunk := int(min(size, int64(burst), int64(64*1024)))
		if chunk <= 0 {
			return io.ErrNoProgress
		}
		if !bucket.AllowN(time.Now(), chunk) {
			if err := bucket.WaitN(ctx, chunk); err != nil {
				return err
			}
		}
		size -= int64(chunk)
	}
	return nil
}

func writeLimited(ctx context.Context, bucket *rate.Limiter, writer io.Writer, data []byte) (int, error) {
	if bucket == nil || bucket.Limit() == rate.Inf {
		return writer.Write(data)
	}
	written := 0
	for len(data) > 0 {
		n := min(len(data), 64*1024)
		if err := waitBytes(ctx, bucket, int64(n)); err != nil {
			return written, err
		}
		count, err := writer.Write(data[:n])
		written += count
		if err != nil {
			return written, err
		}
		if count != n {
			return written, io.ErrShortWrite
		}
		data = data[n:]
	}
	return written, nil
}

func (w *RateLimitedWriter) Write(b []byte) (int, error) {
	return writeLimited(w.ctx, w.limiter, w.writer, b)
}

// RateLimitedReadCloser wraps a Reader with non-blocking rate limiting.
type RateLimitedReadCloser struct {
	reader  io.Reader
	limiter *rate.Limiter
	ctx     context.Context
}

func (r *RateLimitedReadCloser) Read(b []byte) (int, error) {
	n, err := r.reader.Read(b)
	if waitErr := waitBytes(r.ctx, r.limiter, int64(n)); waitErr != nil {
		return n, waitErr
	}
	return n, err
}

type trackedConn struct {
	net.Conn
	tracker  *ConnTracker
	us       *userStats // per-user stats (upload/download atomics + IP tracking)
	connID   uint64
	sourceIP string
	limiter  *rate.Limiter
	ctx      context.Context
	closed   atomic.Bool
}

func (c *trackedConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if c.us != nil {
		c.us.upload.Add(int64(n))
	}
	if waitErr := waitBytes(c.ctx, c.limiter, int64(n)); waitErr != nil {
		return n, waitErr
	}
	return n, err
}

func (c *trackedConn) Write(b []byte) (int, error) {
	n, err := writeLimited(c.ctx, c.limiter, c.Conn, b)
	if c.us != nil {
		c.us.download.Add(int64(n))
	}
	return n, err
}

func (c *trackedConn) Close() error {
	if !c.closed.CompareAndSwap(false, true) {
		return nil
	}
	if c.us != nil {
		c.us.removeConn(c.sourceIP)
	}
	c.tracker.removeConnRef(c.connID)
	return c.Conn.Close()
}

// The sing counter callback runs after each successful transfer.
func countTraffic(ctx context.Context, bucket *rate.Limiter, counter *atomic.Int64) N.CountFunc {
	if bucket == nil {
		return func(n int64) { counter.Add(n) }
	}
	return func(n int64) { counter.Add(n); _ = waitBytes(ctx, bucket, n) }
}

func (c *trackedConn) UnwrapReader() (io.Reader, []N.CountFunc) {
	if c.us == nil {
		return c.Conn, nil
	}
	return c.Conn, []N.CountFunc{countTraffic(c.ctx, c.limiter, &c.us.upload)} // 从入站读取 = 用户上传
}

func (c *trackedConn) UnwrapWriter() (io.Writer, []N.CountFunc) {
	if c.us == nil {
		return c.Conn, nil
	}
	return c.Conn, []N.CountFunc{countTraffic(c.ctx, c.limiter, &c.us.download)} // 向入站写入 = 用户下载
}

func (c *trackedConn) Upstream() any           { return c.Conn }
func (c *trackedConn) ReaderReplaceable() bool { return true }
func (c *trackedConn) WriterReplaceable() bool { return true }

// ─── trackedPacketConn (UDP / QUIC) ─────────────────────────────────────────

type trackedPacketConn struct {
	N.PacketConn
	tracker  *ConnTracker
	us       *userStats
	connID   uint64
	sourceIP string
	limiter  *rate.Limiter
	ctx      context.Context
	closed   atomic.Bool
}

func (c *trackedPacketConn) ReadPacket(buffer *buf.Buffer) (singM.Socksaddr, error) {
	dest, err := c.PacketConn.ReadPacket(buffer)
	if err != nil {
		return dest, err
	}
	n := int64(buffer.Len())
	if c.us != nil {
		c.us.upload.Add(n)
	}
	return dest, waitBytes(c.ctx, c.limiter, n)
}

func (c *trackedPacketConn) WritePacket(buffer *buf.Buffer, dest singM.Socksaddr) error {
	n := int64(buffer.Len())
	if err := waitBytes(c.ctx, c.limiter, n); err != nil {
		return err
	}
	err := c.PacketConn.WritePacket(buffer, dest)
	if err == nil && c.us != nil {
		c.us.download.Add(n)
	}
	return err
}

func (c *trackedPacketConn) Close() error {
	if !c.closed.CompareAndSwap(false, true) {
		return nil
	}
	if c.us != nil {
		c.us.removeConn(c.sourceIP)
	}
	c.tracker.removeConnRef(c.connID)
	return c.PacketConn.Close()
}

func (c *trackedPacketConn) UnwrapPacketReader() (N.PacketReader, []N.CountFunc) {
	if c.us == nil {
		return c.PacketConn, nil
	}
	return c.PacketConn, []N.CountFunc{countTraffic(c.ctx, c.limiter, &c.us.upload)}
}

func (c *trackedPacketConn) UnwrapPacketWriter() (N.PacketWriter, []N.CountFunc) {
	if c.us == nil {
		return c.PacketConn, nil
	}
	return c.PacketConn, []N.CountFunc{countTraffic(c.ctx, c.limiter, &c.us.download)}
}

func (c *trackedPacketConn) Upstream() any           { return c.PacketConn }
func (c *trackedPacketConn) ReaderReplaceable() bool { return true }

// sing/network unwraps replaceable packet writers before collecting write
// counters. Keep this layer until UnwrapPacketWriter supplies its callback.
func (c *trackedPacketConn) WriterReplaceable() bool { return false }

// ssSession serializes teardown with the core's lazy response writer and reader.
// Interrupt blocked I/O before waiting. Keep full duplex and normal tracker accounting.
type ssSession struct {
	net.Conn
	readMu, writeMu sync.Mutex
	closing         atomic.Bool
}

func (c *ssSession) Read(p []byte) (int, error) {
	c.readMu.Lock()
	defer c.readMu.Unlock()
	if c.closing.Load() {
		return 0, net.ErrClosed
	}
	return c.Conn.Read(p)
}
func (c *ssSession) Write(p []byte) (int, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.closing.Load() {
		return 0, net.ErrClosed
	}
	return c.Conn.Write(p)
}
func (c *ssSession) Close() error {
	if !c.closing.CompareAndSwap(false, true) {
		return nil
	}
	_ = c.Conn.SetDeadline(time.Now())
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	c.readMu.Lock()
	defer c.readMu.Unlock()
	return c.Conn.Close()
}
