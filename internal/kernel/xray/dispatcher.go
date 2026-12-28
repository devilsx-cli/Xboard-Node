package xray

import (
	"context"
	"errors"
	"reflect"

	"sync"
	"sync/atomic"
	_ "unsafe"

	xrayDispatcher "github.com/xtls/xray-core/app/dispatcher"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/bandwidth"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/pipe"
	"golang.org/x/time/rate"

	"github.com/cedar2025/xboard-node/internal/nlog"
)

// Access xray's internal config creator registry so we can replace the
// default dispatcher factory with ours. This runs AFTER xray's init()
// functions because our package imports xray (dependency order guarantee).
//
//go:linkname typeCreatorRegistry github.com/xtls/xray-core/common.typeCreatorRegistry
var typeCreatorRegistry map[reflect.Type]common.ConfigCreator

var origDispatcherFactory common.ConfigCreator

// globalLimitDispatcher is set when the factory creates a LimitDispatcher.
// The Xray kernel reads it to configure limits and get connections.
var globalLimitDispatcher atomic.Pointer[LimitDispatcher]

func init() {
	configType := reflect.TypeOf((*xrayDispatcher.Config)(nil))
	origDispatcherFactory = typeCreatorRegistry[configType]
	typeCreatorRegistry[configType] = limitDispatcherFactory
}

func limitDispatcherFactory(ctx context.Context, config interface{}) (interface{}, error) {
	orig, err := origDispatcherFactory(ctx, config)
	if err != nil {
		return nil, err
	}
	inner, ok := orig.(routing.Dispatcher)
	if !ok {
		return orig, nil
	}
	ld := &LimitDispatcher{
		inner:     orig,
		innerDisp: inner,
		activeIPs: make(map[string]map[string]int),
	}
	globalLimitDispatcher.Store(ld)
	nlog.Core().Debug("xray: limit dispatcher installed")
	return ld, nil
}

// LimitDispatcher wraps xray's DefaultDispatcher to enforce per-user
// admission checks before a request is dispatched into xray-core.
//
// It intentionally does NOT mutate transport.Link.Reader/Writer. Xray's
// mux/XUDP close path requires the original concrete *pipe.Reader to remain
// intact, so the dispatcher is limited to gate-keeping and safe connection
// lifecycle bookkeeping.
type LimitDispatcher struct {
	inner     interface{}        // original DefaultDispatcher (Feature + Dispatcher)
	innerDisp routing.Dispatcher // same object, typed as Dispatcher

	// mu protects routing admission and the set of active links.
	mu             sync.RWMutex
	activeIPs      map[string]map[string]int // email → sourceIP → refcount
	deviceLimits   map[string]int            // email → max devices
	emailToUID     map[string]int            // email → panel user ID
	managedInbound string
	accounts       map[string]protocol.Account
	activeLinks    map[string]map[*closeTrackingWriter]struct{}

	connCount atomic.Int64 // total active connections tracked by dispatcher
}

// ─── routing.Dispatcher ──────────────────────────────────────────────────────

func (d *LimitDispatcher) Dispatch(ctx context.Context, dest net.Destination) (*transport.Link, error) {
	email, sourceIP, isTCP, err := d.identifyAndCheck(ctx, dest)
	if err != nil {
		return nil, err
	}

	link, err := d.innerDisp.Dispatch(ctx, dest)
	if err != nil {
		if email != "" && isTCP {
			d.delConn(email, sourceIP)
		}
		return nil, err
	}

	if email != "" && !d.trackLink(ctx, link, email, sourceIP, isTCP) {
		return nil, errors.New("user removed during routing")
	}
	return link, nil
}

func (d *LimitDispatcher) DispatchLink(ctx context.Context, dest net.Destination, link *transport.Link) error {
	email, sourceIP, isTCP, err := d.identifyAndCheck(ctx, dest)
	if err != nil {
		return err
	}

	if email != "" && !d.trackLink(ctx, link, email, sourceIP, isTCP) {
		return errors.New("user removed during routing")
	}
	// The pinned core throttles both sides of Dispatch(), but WrapLink in
	// DispatchLink only throttles downstream. Preserve the original link for
	// teardown and keep mux pipe readers untouched.
	if email != "" && link.Reader != nil {
		if _, isPipe := link.Reader.(*pipe.Reader); !isPipe {
			if inst := core.FromContext(ctx); inst != nil {
				if bm, ok := inst.GetFeature(bandwidth.ManagerType()).(bandwidth.Manager); ok {
					if bucket := bm.GetUserLimiter(email); bucket != nil {
						link = &transport.Link{Reader: &uplinkReader{Reader: link.Reader, ctx: ctx, bucket: bucket}, Writer: link.Writer}
					}
				}
			}
		}
	}
	err = d.innerDisp.DispatchLink(ctx, dest, link)
	if err != nil && email != "" {
		common.Interrupt(link.Writer)
	}
	return err
}

// identifyAndCheck extracts user identity from the session context, enforces
// device limits, and returns the user's email, source IP, and TCP flag.
// Returns a non-nil error only when the connection should be rejected.
func (d *LimitDispatcher) identifyAndCheck(ctx context.Context, dest net.Destination) (email, sourceIP string, isTCP bool, err error) {
	si := session.InboundFromContext(ctx)
	if si == nil || si.User == nil || len(si.User.Email) == 0 {
		return "", "", false, nil
	}
	email = si.User.Email
	d.mu.RLock()
	allowed := d.userAllowedLocked(si, email)
	d.mu.RUnlock()
	if !allowed {
		return "", "", false, errors.New("user no longer authorized")
	}
	sourceIP = si.Source.Address.IP().String()
	isTCP = dest.Network == net.Network_TCP

	if d.checkDeviceLimit(email, sourceIP, isTCP) {
		nlog.Core().Debug("xray: device limit exceeded", "email", email, "ip", sourceIP)
		return "", "", false, errors.New("device limit exceeded for " + email)
	}
	return email, sourceIP, isTCP, nil
}

// trackLink records connection lifecycle without mutating xray-core owned
// transport primitives. This keeps mux/XUDP compatible while still allowing
// the dispatcher to release device-limit state when the link closes.
func (d *LimitDispatcher) trackLink(ctx context.Context, link *transport.Link, email, sourceIP string, isTCP bool) bool {
	inbound := session.InboundFromContext(ctx)
	d.mu.Lock()
	if !d.userAllowedLocked(inbound, email) {
		d.mu.Unlock()
		if isTCP {
			d.delConn(email, sourceIP)
		}
		common.Interrupt(link.Reader)
		common.Interrupt(link.Writer)
		return false
	}
	var inboundConn net.Conn
	if inbound != nil {
		inboundConn = inbound.Conn
	}
	writer := &closeTrackingWriter{
		Writer: link.Writer, reader: link.Reader, inboundConn: inboundConn,
		dispatcher: d, email: email, sourceIP: sourceIP, isTCP: isTCP,
	}
	if d.activeLinks == nil {
		d.activeLinks = make(map[string]map[*closeTrackingWriter]struct{})
	}
	if d.activeLinks[email] == nil {
		d.activeLinks[email] = make(map[*closeTrackingWriter]struct{})
	}
	d.activeLinks[email][writer] = struct{}{}
	d.connCount.Add(1)
	link.Writer = writer
	d.mu.Unlock()
	return true
}

func (d *LimitDispatcher) userAllowedLocked(inbound *session.Inbound, email string) bool {
	if inbound == nil || d.managedInbound == "" || inbound.Tag != d.managedInbound || d.emailToUID == nil {
		return true
	}
	if d.emailToUID[email] == 0 {
		return false
	}
	account := d.accounts[email]
	return account == nil || (inbound.User != nil && inbound.User.Account != nil && account.Equals(inbound.User.Account))
}

// ─── features.Feature (delegated) ───────────────────────────────────────────

func (d *LimitDispatcher) Type() interface{} { return routing.DispatcherType() }

func (d *LimitDispatcher) Start() error {
	if s, ok := d.inner.(interface{ Start() error }); ok {
		return s.Start()
	}
	return nil
}

func (d *LimitDispatcher) Close() error {
	if c, ok := d.inner.(interface{ Close() error }); ok {
		return c.Close()
	}
	return nil
}

// ─── Limit management (called by Xray kernel) ──────────────────────────────

func (d *LimitDispatcher) UpdateLimits(emailToUID map[string]int, deviceLimits map[string]int, accounts map[string]protocol.Account) {
	d.mu.Lock()
	var revoked []*closeTrackingWriter
	for email, links := range d.activeLinks {
		old, current := d.accounts[email], accounts[email]
		if (d.emailToUID[email] != 0 && emailToUID[email] == 0) ||
			(old != nil && current != nil && !old.Equals(current)) {
			for link := range links {
				revoked = append(revoked, link)
			}
		}
	}
	d.emailToUID = emailToUID
	d.deviceLimits = deviceLimits
	d.accounts = accounts
	d.mu.Unlock()
	for _, link := range revoked {
		link.revoke()
	}
}

func (d *LimitDispatcher) closeUser(email string) {
	d.mu.RLock()
	links := make([]*closeTrackingWriter, 0, len(d.activeLinks[email]))
	for link := range d.activeLinks[email] {
		links = append(links, link)
	}
	d.mu.RUnlock()
	for _, link := range links {
		link.revoke()
	}
}

func (d *LimitDispatcher) ResetConns() {
	d.mu.Lock()
	d.activeIPs = make(map[string]map[string]int)
	d.activeLinks = nil
	d.connCount.Store(0)
	d.mu.Unlock()
}

// GetConnectionState returns dispatcher-tracked alive IPs and connection count.
// Traffic bytes are intentionally left to xray's built-in stats pipeline.
func (d *LimitDispatcher) GetConnectionState() (aliveIPs map[int]map[string]bool, connCount int) {
	aliveIPs = make(map[int]map[string]bool)
	d.mu.RLock()
	// UpdateLimits replaces this map. It does not mutate a published mapping.
	emailToUID := d.emailToUID

	for email, ipsMap := range d.activeIPs {
		uid := emailToUID[email]
		if uid == 0 {
			continue
		}
		ipSet := make(map[string]bool, len(ipsMap))
		for ip := range ipsMap {
			ipSet[ip] = true
		}
		if len(ipSet) > 0 {
			aliveIPs[uid] = ipSet
		}
	}
	d.mu.RUnlock()

	connCount = int(d.connCount.Load())
	return
}

// ─── Internal helpers ───────────────────────────────────────────────────────

// Keep TCP references across policy changes. UDP checks never reserve slots.
func (d *LimitDispatcher) checkDeviceLimit(email, sourceIP string, isTCP bool) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	ips := d.activeIPs[email]
	if limit := d.deviceLimits[email]; limit > 0 && len(ips) >= limit && ips[sourceIP] == 0 {
		// Preserve lexicographic priority without sorting or allocating a slice.
		earlier := 0
		for ip := range ips {
			if ip < sourceIP {
				earlier++
				if earlier == limit {
					return true
				}
			}
		}
	}
	if isTCP {
		if ips == nil {
			ips = make(map[string]int)
			d.activeIPs[email] = ips
		}
		ips[sourceIP]++
	}
	return false
}
func (d *LimitDispatcher) delConn(email, sourceIP string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.releaseIPLocked(email, sourceIP)
}
func (d *LimitDispatcher) releaseIPLocked(email, sourceIP string) {
	ips := d.activeIPs[email]
	if ips[sourceIP] > 1 {
		ips[sourceIP]--
		return
	}
	delete(ips, sourceIP)
	if len(ips) == 0 {
		delete(d.activeIPs, email)
	}
}

type closeTrackingWriter struct {
	buf.Writer
	reader      buf.Reader
	inboundConn net.Conn
	dispatcher  *LimitDispatcher
	email       string
	sourceIP    string
	isTCP       bool
	closed      atomic.Bool
}

func (w *closeTrackingWriter) untrack() {
	d := w.dispatcher
	if !w.closed.CompareAndSwap(false, true) || d == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	links := d.activeLinks[w.email]
	if _, exists := links[w]; exists {
		if w.isTCP {
			d.releaseIPLocked(w.email, w.sourceIP)
		}
		delete(links, w)
		d.connCount.Add(-1)
		if len(links) == 0 {
			delete(d.activeLinks, w.email)
		}
	}
}

func (w *closeTrackingWriter) revoke() {
	common.Interrupt(w.reader)
	w.Interrupt()
	if w.inboundConn != nil {
		_ = w.inboundConn.Close()
	}
}

func (w *closeTrackingWriter) Close() error {
	w.untrack()
	return common.Close(w.Writer)
}

func (w *closeTrackingWriter) Interrupt() {
	w.untrack()
	common.Interrupt(w.Writer)
}

// Share the panel's per-user bucket with the core's downstream writer.
type uplinkReader struct {
	buf.Reader
	ctx    context.Context
	bucket *rate.Limiter
}

func (r *uplinkReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	mb, err := r.Reader.ReadMultiBuffer()
	for left := int(mb.Len()); left > 0; {
		n := min(left, r.bucket.Burst())
		if n <= 0 {
			buf.ReleaseMulti(mb)
			return nil, errors.New("invalid bandwidth burst")
		}
		if wait := r.bucket.WaitN(r.ctx, n); wait != nil {
			buf.ReleaseMulti(mb)
			return nil, wait
		}
		left -= n
	}
	return mb, err
}
func (r *uplinkReader) Interrupt()   { common.Interrupt(r.Reader) }
func (r *uplinkReader) Close() error { return common.Close(r.Reader) }
