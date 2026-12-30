package singbox

import (
	"context"
	"fmt"
	"github.com/cedar2025/xboard-node/internal/kernel/dedicated"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cedar2025/xboard-node/internal/kernel/dedicated/syncapi"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/cedar2025/xboard-node/internal/nlog"
	wireUUID "github.com/gofrs/uuid/v5"
	"github.com/google/uuid"
)

type sharedUser struct {
	epoch     string
	BindingID int    `json:"binding_id"`
	UserID    int    `json:"user_id"`
	UUID      string `json:"uuid"`
	Expires   int64  `json:"expires_at"`
}

type sharedSnapshot struct {
	Version int          `json:"version"`
	NodeID  int          `json:"node_id"`
	FrontID int          `json:"front_id"`
	Expires int64        `json:"expires_at"`
	Users   []sharedUser `json:"users"`
}

type sharedLease struct {
	gateway int
	epoch   string
	ctx     context.Context
	revoke  context.CancelFunc
	until   time.Time
	timer   *time.Timer
}

// There is one controller per matched kernel, not one per ordinary user or
// inbound generation. Full configuration reloads must not lose UUID history.
type sharedFront struct {
	fromNode bool
	machine  *dedicated.Machine
	auto     atomic.Pointer[dedicated.Runtime]
	protocol string
	sink     rosterSink
	*sharedConfig
	fixed       *dedicated.Runtime
	connections atomic.Int64
	stopPoll    context.CancelFunc // start/stop serialized by SingBox.mu
	done        chan struct{}

	mu           sync.RWMutex
	lastSnapshot syncapi.SnapshotMark
	active       map[uuid.UUID]*sharedLease
	owners       map[int]int       // binding -> user
	assigned     map[uuid.UUID]int // fixed gateway route key -> binding, including revoked identities
	ordinary     map[uuid.UUID]bool
	tracker      *ConnTracker
	trackerMap   map[string]int
}

func (f *sharedFront) kind() string {
	if f.protocol != "" {
		return f.protocol
	}
	return "vless"
}

func (f *sharedFront) frontID() int { return f.machine.ResolvedFront(f.auto.Load(), f.FrontID) }

func (f *sharedFront) gatewayID() int {
	if f.machine != nil {
		return f.auto.Load().FrontGateway(f.frontID())
	}
	return f.NodeID
}

func (f *sharedFront) start(port int, sink rosterSink, flow string) {
	if f.protocol != "" {
		f.stop()
		f.mu.Lock()
		f.sink = sink
		f.mu.Unlock()
	}
	if f.stopPoll != nil {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	f.stopPoll = cancel
	f.done = make(chan struct{})
	go func() {
		defer close(f.done)
		defer f.replace(ctx, nil)
		if f.protocol != "" {
			publish := func(expires int64, grants []dedicated.Grant) bool {
				if grants == nil {
					return f.replace(ctx, nil)
				}
				users := make([]sharedUser, 0, len(grants))
				for _, g := range grants {
					users = append(users, sharedUser{BindingID: g.BindingID, UserID: g.UserID, UUID: g.UUID, Expires: g.Expires, epoch: g.Epoch})
				}
				return f.replace(ctx, &sharedSnapshot{Version: 2, NodeID: f.gatewayID(), FrontID: f.frontID(), Expires: expires, Users: users})
			}
			if f.machine != nil {
				profile := f.protocol
				if h, ok := sink.(*anyInbound); ok && h.requireECH {
					profile = "anytls-ech"
				} else if f.protocol == "vless" && flow == "xtls-rprx-vision" {
					profile = "vless-vision"
				}
				f.machine.RunFront(ctx, port, profile, f.connections.Load, publish, f.auto.Store)
				return
			}
			err := f.fixed.RunFront(ctx, f.protocol, port, f.connections.Load, publish)
			if err != nil {
				nlog.Core().Warn("independent front unavailable; dedicated access denied")
			}
			return
		}
		syncapi.Poll(ctx, 5*time.Second, func() error {
			err := f.refreshOnce(ctx)
			if err != nil && ctx.Err() == nil {
				nlog.Core().Warn("shared front control unavailable; dedicated access denied")
			}
			return err
		})
	}()
}

func (f *sharedFront) stop() {
	if f == nil || f.stopPoll == nil {
		return
	}
	f.stopPoll()
	<-f.done
	f.stopPoll = nil
}

func (f *sharedFront) refresh(ctx context.Context) bool { return f.refreshOnce(ctx) == nil }

func (f *sharedFront) refreshOnce(ctx context.Context) error {
	endpoint := fmt.Sprintf("%s/api/v1/dedicated-exit/front/%d/%d", strings.TrimRight(f.PanelURL, "/"), f.NodeID, f.FrontID)
	var s sharedSnapshot
	if err := syncapi.GetSharedFront(ctx, endpoint, f.PairKey, &s, f.connections.Load()); err != nil {
		f.replace(ctx, nil)
		return err
	}
	if !f.replace(ctx, &s) {
		return errSharedDenied
	}
	return nil
}

// Xray's VLESS validator at the fixed gateway ignores the route bytes. A
// credential differing only in those bytes must never identify another grant.
func routeKey(id uuid.UUID) uuid.UUID { id[6], id[7] = 0, 0; return id }

func (f *sharedFront) validate(s *sharedSnapshot, now int64) (map[uuid.UUID]sharedUser, bool) {
	gateway := f.gatewayID()
	if s == nil || (f.machine != nil && gateway <= 0) || s.NodeID != gateway || s.FrontID != f.frontID() || s.Version != 2 || s.Expires <= now || s.Expires > now+60 || s.Users == nil {
		return nil, false
	}
	users := make(map[uuid.UUID]sharedUser, len(s.Users))
	bindings := make(map[int]bool, len(s.Users))
	routes := make(map[uuid.UUID]bool, len(s.Users))
	for _, u := range s.Users {
		id, err := uuid.Parse(u.UUID)
		key := routeKey(id)
		if err != nil || key == uuid.Nil || id.String() != u.UUID || routes[key] || u.BindingID <= 0 || bindings[u.BindingID] || u.UserID <= 0 || u.Expires <= now ||
			(f.owners[u.BindingID] != 0 && f.owners[u.BindingID] != u.UserID) || (f.assigned[key] != 0 && f.assigned[key] != u.BindingID) {
			return nil, false
		}
		routes[key], bindings[u.BindingID] = true, true
		users[id] = u
	}
	return users, true
}

func (f *sharedFront) replace(ctx context.Context, s *sharedSnapshot) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	now := time.Now()
	users, ok := f.validate(s, now.Unix())
	if ctx.Err() != nil {
		users, ok = nil, false
	} else if ok {
		mark := syncapi.SnapshotMark{Expires: s.Expires, Empty: len(users) == 0}
		if f.lastSnapshot.Allows(mark) {
			f.lastSnapshot = mark
		} else {
			users, ok = nil, false
		}
	}
	if f.owners == nil {
		f.owners = make(map[int]int)
		f.assigned = make(map[uuid.UUID]int)
	}
	next := make(map[uuid.UUID]*sharedLease, len(users))
	refilter := false
	for id, u := range users {
		key := routeKey(id)
		if f.ordinary[key] && f.assigned[key] == 0 {
			refilter = true
		}
		f.owners[u.BindingID], f.assigned[key] = u.UserID, u.BindingID
		if f.ordinary[key] {
			continue
		}
		// Only continuously authorized, identical credentials retain sockets.
		lease := f.active[id]
		if lease == nil || lease.gateway != s.NodeID || lease.epoch != u.epoch || !now.Before(lease.until) || lease.ctx.Err() != nil || !lease.timer.Stop() {
			lease = &sharedLease{gateway: s.NodeID, epoch: u.epoch}
			lease.ctx, lease.revoke = context.WithCancel(ctx)
		}
		lease.until = time.Unix(min(s.Expires, u.Expires), 0)
		lease.timer = time.AfterFunc(time.Until(lease.until), lease.revoke)
		next[id] = lease
	}
	changed := len(f.active) != len(next)
	for id, old := range f.active {
		if old != next[id] {
			changed = true
			old.timer.Stop()
			old.revoke()
		}
	}
	f.active = next
	if changed && f.sink != nil && f.sink.install(next) != nil {
		ok = false
	}
	if refilter {
		f.syncTrackerLocked()
	}
	return ok
}

// reserved is deliberately distinct from authorized. Neither an expired lease
// nor a controller outage may let a previously dedicated UUID become ordinary.
func (f *sharedFront) lookup(id uuid.UUID) (lease context.Context, reserved bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if g := f.active[id]; g != nil && time.Now().Before(g.until) && g.ctx.Err() == nil {
		return g.ctx, true
	}
	return nil, f.assigned[routeKey(id)] != 0
}

// Match the wire identity normalization used by the pinned native VLESS service.
func ordinaryID(name string) uuid.UUID {
	id, err := wireUUID.FromString(name)
	if err != nil {
		id = wireUUID.NewV5(wireUUID.Nil, name)
	}
	return uuid.UUID(id)
}

// Ambiguous credentials are denied in both directions regardless of which
// control stream arrived first. SetUserMap also retires existing ordinary
// sockets and prevents late handshakes from registering a revoked identity.
func (s *SingBox) setTrackerUsers(users []model.UserSpec) {
	if !s.SharedFrontEnabled(s.nodeConfig) {
		s.connTracker.SetUserMap(buildUserMap(users), s.nodeConfig.Protocol+"-in")
		return
	}
	f := s.shared
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tracker = s.connTracker
	f.trackerMap = buildUserMap(users)
	f.ordinary = make(map[uuid.UUID]bool, len(users))
	for _, u := range users {
		f.ordinary[routeKey(ordinaryID(u.UUID))] = true
	}
	for id, grant := range f.active {
		if f.ordinary[routeKey(id)] {
			grant.timer.Stop()
			grant.revoke()
			delete(f.active, id)
		}
	}
	f.syncTrackerLocked()
}

func (f *sharedFront) syncTrackerLocked() {
	allowed := make(map[string]int, len(f.trackerMap))
	for name, uid := range f.trackerMap {
		if f.assigned[routeKey(ordinaryID(name))] == 0 {
			allowed[name] = uid
		}
	}
	f.tracker.SetUserMap(allowed, f.kind()+"-in")
}
