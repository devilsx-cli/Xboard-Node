package dedicated

import (
	"context"
	"crypto/cipher"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/cedar2025/xboard-node/internal/kernel/dedicated/syncapi"
	"github.com/google/uuid"
	"github.com/xtls/xray-core/common/buf"
	"golang.org/x/time/rate"
)

// One node, one durable ledger, one writer. The state contains no bearer
// keys, VLESS UUIDs or exit credentials. Never recreate a missing journal
// in a pre-existing directory: missing state could mean unreported use.
type account struct {
	Offline  *v3Account `json:",omitempty"`
	Binding  int
	User     int
	Period   string
	Left     int64
	Retired  bool
	Up, Down int64
	Pending  *usageEvent
	Turn     uint64 `json:",omitempty"`
	Staged   bool   `json:",omitempty"`
	Parked   bool   `json:",omitempty"`
	Exposure int64  `json:",omitempty"`
	Review   bool   `json:",omitempty"`
	Refused  bool   `json:",omitempty"`
	retryAt  time.Time
	writing  int64
	changed  chan struct{}
	crashed  bool
	Drain    bool `json:",omitempty"`
	held     bool
	sending  chan struct{}
}

type book struct {
	PostWrite    bool     `json:",omitempty"`
	Holder       string   `json:",omitempty"`
	Origin       string   `json:",omitempty"`
	Offline      *v3State `json:",omitempty"`
	Version      int
	Node         int
	Front        int `json:",omitempty"`
	Accounts     map[string]*account
	Owners       map[int]int
	Credentials  map[string]int
	LastSnapshot syncapi.SnapshotMark
}

type envelope struct {
	Payload  json.RawMessage
	Checksum [32]byte
}

type ledger struct {
	seal   cipher.AEAD
	boot   string
	mu     sync.Mutex
	dir    *os.File
	state  book
	meters map[int]*meter
	failed bool
	notify chan struct{}
}

type meter struct {
	upGate, downGate sync.Mutex
	delta            [2]int64
	upload, download *rate.Limiter
	store            *ledger
	a                *account
	speed            int64
}

func accountKey(bindingID int, period string) string { return fmt.Sprintf("%d:%s", bindingID, period) }

func openLedger(c config) (*ledger, error) {
	err := os.Mkdir(c.StateDir, 0700)
	fresh := err == nil
	if !fresh && !os.IsExist(err) {
		return nil, rejected
	}
	info, err := os.Lstat(c.StateDir)
	if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return nil, rejected
	}
	dir, err := os.Open(c.StateDir)
	if err != nil {
		return nil, rejected
	}
	ok := false
	defer func() {
		if !ok {
			dir.Close()
		}
	}()
	if syscall.Flock(int(dir.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) != nil {
		return nil, rejected
	}
	l := &ledger{dir: dir, meters: make(map[int]*meter), state: book{Version: 2, Node: c.NodeID, Accounts: make(map[string]*account), Owners: make(map[int]int), Credentials: make(map[string]int)}}
	if c.ordinary {
		l.state.PostWrite = true
		l.notify = make(chan struct{}, 1)
	}
	if c.v3() && l.initV3(c) != nil {
		return nil, rejected
	}
	if l.seal == nil {
		l.state.Origin = credentialKey(c.SnapshotURL)
	}
	if fresh {
		if c.Independent {
			l.state.Holder = uuid.NewString()
			if c.ordinary {
				l.state.Front = c.frontID
			}
		}
		if err := l.save(); err != nil {
			return nil, rejected
		}
		parent, err := os.Open(filepath.Dir(c.StateDir))
		if err != nil {
			return nil, rejected
		}
		defer parent.Close()
		if parent.Sync() != nil {
			return nil, rejected
		}
	} else {
		raw, err := os.ReadFile(filepath.Join(c.StateDir, "ledger.json"))
		if l.seal != nil {
			if err != nil || l.loadV3(raw) != nil {
				return nil, rejected
			}
			ok = true
			return l, nil
		}
		var e envelope
		var b book
		if err != nil || json.Unmarshal(raw, &e) != nil || sha256.Sum256(e.Payload) != e.Checksum || json.Unmarshal(e.Payload, &b) != nil || b.Version != 2 || b.PostWrite != c.ordinary || b.Node != c.NodeID || b.Accounts == nil || b.Owners == nil || b.Credentials == nil {
			return nil, rejected
		}
		for key, a := range b.Accounts {
			if a != nil {
				a.held = a.Pending != nil || a.Up != 0 || a.Down != 0
				if c.ordinary {
					if a.Left < 0 || a.Left > onlineWindow || a.Exposure < 0 || a.Exposure > onlineWindow || a.Up > onlineWindow || a.Down > onlineWindow || (a.Pending == nil && (a.Parked || a.Staged)) {
						return nil, rejected
					}
					used := a.Left + a.Exposure + a.Up + a.Down
					if e := a.Pending; e != nil {
						if !e.valid(a) || e.EventID != a.eventID() || e.Upload > onlineWindow || e.Download > onlineWindow {
							return nil, rejected
						}
						used += e.Upload + e.Download
					}
					if used > onlineWindow {
						return nil, rejected
					}
					a.crashed = a.Exposure != 0
					if a.Refused && !a.dirty() {
						return nil, rejected
					}
					a.held = a.held || a.crashed || a.Review || a.Refused
				} else if a.Pending != nil && (!a.Pending.valid(a) || a.Up != 0 || a.Down != 0) {
					return nil, rejected
				}
			}
			if a == nil || a.User <= 0 || !validPeriod(a.Period) || a.Binding <= 0 || b.Owners[a.Binding] != a.User || key != accountKey(a.Binding, a.Period) || a.Left < -1 || a.Up < 0 || a.Down < 0 {
				return nil, rejected
			}
		}
		// The legacy V2 journal pins node ID but not panel. Never transmit its
		// pending charges across tenants. Adoption is opt-in under the held
		// lock, with the exact operator-reviewed preimage; pin before POST.
		adopt := b.Origin == ""
		if adopt {
			if fmt.Sprintf("%x", sha256.Sum256(raw)) != os.Getenv("XBOARD_DEDICATED_LEGACY_SHA256") {
				return nil, rejected
			}
			b.Origin = l.state.Origin
		}
		if b.Origin != l.state.Origin || b.Offline != nil || (c.Independent && (adopt || uuid.Validate(b.Holder) != nil)) || (!c.Independent && b.Holder != "") {
			return nil, rejected
		}
		// Front is a routing hint only. The preexisting Origin check above
		// still pins the complete tenant and sync route for older journals.
		if b.Front != 0 && (!c.Independent || !c.ordinary || b.Front != c.frontID) {
			return nil, rejected
		}
		pinFront := c.Independent && c.ordinary && b.Front == 0 && c.frontID > 0
		if pinFront {
			b.Front = c.frontID
		}
		l.state = b
		if (adopt || pinFront) && l.save() != nil {
			return nil, rejected
		}
	}
	ok = true
	return l, nil
}

// Commit before delivering the byte range to either endpoint. An I/O failure poisons
// the process, including already authenticated connections, until restart.
func (l *ledger) save() (err error) {
	defer func() {
		if err != nil {
			l.failed = true
		}
	}()
	data, err := json.Marshal(l.state)
	if err != nil {
		return err
	}
	var raw []byte
	if l.seal != nil {
		raw = l.seal.Seal(nil, nil, data, nil)
	} else {
		raw, err = json.Marshal(envelope{data, sha256.Sum256(data)})
	}
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(l.dir.Name(), ".ledger-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	if _, err = tmp.Write(raw); err != nil {
		return err
	}
	if err = tmp.Sync(); err != nil {
		return err
	}
	if err = tmp.Close(); err != nil {
		return err
	}
	if err = os.Rename(tmp.Name(), filepath.Join(l.dir.Name(), "ledger.json")); err != nil {
		return err
	}
	return l.dir.Sync()
}

// Preserve credential ownership across refreshes and restarts without
// journaling reusable VLESS credentials. Rotation on the same binding is OK.
func credentialKey(id string) string { return fmt.Sprintf("%x", sha256.Sum256([]byte(id))) }

// Never let a stale refresh, a renewal, or a switch to unlimited credit
// bytes back to an active period. Retain old period IDs as tombstones.
func (l *ledger) apply(s *snapshot) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	mark := syncapi.SnapshotMark{Expires: s.Expires, Empty: len(s.Bindings) == 0}
	if l.failed || s.NodeID != l.state.Node || s.Bindings == nil || !l.state.LastSnapshot.Allows(mark) {
		return rejected
	}
	for _, b := range s.Bindings {
		if b.BindingID <= 0 || b.UserID <= 0 || !b.limitsValid() {
			return rejected
		}
		if owner := l.state.Owners[b.BindingID]; owner != 0 && owner != b.UserID {
			return rejected
		}
		if id := l.state.Credentials[credentialKey(b.UUID)]; id != 0 && id != b.BindingID {
			return rejected
		}
		if a := l.state.Accounts[accountKey(b.BindingID, b.Period)]; a != nil && a.Retired {
			return rejected
		}
	}
	changed := l.state.LastSnapshot != mark
	l.state.LastSnapshot = mark
	if mark.Empty {
		clear(l.meters)
	}
	for i := range s.Bindings {
		b := &s.Bindings[i]
		fingerprint := credentialKey(b.UUID)
		if l.state.Credentials[fingerprint] == 0 {
			l.state.Credentials[fingerprint] = b.BindingID
			l.state.Owners[b.BindingID] = b.UserID
			changed = true
		}
		key := accountKey(b.BindingID, b.Period)
		a := l.state.Accounts[key]
		if a == nil {
			for _, old := range l.state.Accounts {
				if old.Binding == b.BindingID {
					old.Retired = true
				}
			}
			a = &account{Binding: b.BindingID, User: b.UserID, Period: b.Period, Left: *b.Remaining}
			l.state.Accounts[key] = a
			changed = true
		} else if n := *b.Remaining; n >= 0 && (a.Left < 0 || n < a.Left) {
			a.Left = n
			changed = true
		}
		m := l.meters[b.BindingID]
		if m == nil || m.a != a || m.speed != *b.Speed {
			m = l.newMeter(a, *b.Speed)
			l.meters[b.BindingID] = m
		}
		b.meter = m
	}
	if changed {
		return l.save()
	}
	return nil
}

func (l *ledger) newMeter(a *account, speed int64) *meter {
	m := &meter{store: l, a: a, speed: speed}
	if m.speed > 0 {
		// Decimal Mbit/s, one 8 KiB burst shared by all streams.
		limit := rate.Limit(m.speed) * 1e6 / 8
		m.upload = rate.NewLimiter(limit, buf.Size)
		m.download = rate.NewLimiter(limit, buf.Size)
	}
	return m
}

// A report in flight is not a revocation. Wait without holding the ledger
// lock, then recheck the same meter, quota, lease and report outcome.
func (m *meter) available(ctx context.Context) bool {
	if m.store.notify != nil {
		return m.reserve(ctx, 0) > 0
	}
	l := m.store
	for {
		l.mu.Lock()
		if ctx.Err() != nil || !m.ready() {
			l.mu.Unlock()
			return false
		}
		done := m.a.sending
		l.mu.Unlock()
		if done == nil {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-done:
		}
	}
}

// Caller holds l.mu. Check time independently of Left: the final paid
// prefix can legitimately consume the last byte before the post-sync check.
func (m *meter) withinLease() bool {
	if m.a.Offline != nil {
		now := time.Now()
		if !m.store.state.Offline.trusted(m.store.boot, now) {
			// This may be the only observation of a clock jump between two
			// polls. ready holds l.mu; save failures poison all meters.
			_ = m.store.blockClock()
			return false
		}
		return now.Unix() < m.a.Offline.Lease.Until
	}
	return true
}

func (m *meter) ready() bool {
	return m.withinLease() && !m.a.held && !m.store.failed && !m.a.Retired && m.a.Left != 0 && m.store.meters[m.a.Binding] == m
}

func (m *meter) charge(ctx context.Context, n int64, down bool) int64 {
	limiter, gate := m.upload, &m.upGate
	if down {
		limiter, gate = m.download, &m.downGate
	}
	// Do not bank one pre-approved speed burst per waiting connection while
	// a usage request or filesystem sync stalls. Only serialize one direction.
	if limiter != nil {
		gate.Lock()
		defer gate.Unlock()
	}
	if m.store.notify != nil {
		if n <= 0 || n > 8192 || limiter != nil && limiter.WaitN(ctx, int(n)) != nil {
			return 0
		}
		return m.reserve(ctx, n)
	}
	l := m.store
	for {
		l.mu.Lock()
		if ctx.Err() != nil || !m.ready() || n <= 0 {
			l.mu.Unlock()
			return 0
		}
		if done := m.a.sending; done != nil {
			l.mu.Unlock()
			select {
			case <-ctx.Done():
				return 0
			case <-done:
			}
			continue
		}
		if m.a.Left >= 0 {
			n = min(n, m.a.Left)
		}
		if limiter == nil {
			break
		}
		l.mu.Unlock()
		if limiter.WaitN(ctx, int(n)) != nil {
			return 0
		}
		l.mu.Lock()
		if ctx.Err() != nil || !m.ready() {
			l.mu.Unlock()
			return 0
		}
		if m.a.sending != nil {
			l.mu.Unlock()
			continue
		}
		break
	}
	defer l.mu.Unlock()
	if m.a.Left >= 0 {
		n = min(n, m.a.Left)
		m.a.Left -= n
	}
	if down {
		m.a.Down += n
	} else {
		m.a.Up += n
	}
	if l.save() != nil {
		return 0
	}
	if down {
		m.delta[1] += n
	} else {
		m.delta[0] += n
	}
	// A slow fsync may span expiry or clock loss. Keep the committed debit
	// (as after a crash), but never release that block on stale authority.
	if ctx.Err() != nil || !m.withinLease() {
		return 0
	}
	return n
}
