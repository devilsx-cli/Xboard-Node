package dedicated

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"golang.org/x/sys/unix"
)

// One sealed atomic journal contains the accepted authority, local balance,
// denial watermark and every unconfirmed immutable cumulative checkpoint.
type v3State struct {
	Blocked                 bool
	ServerKey               string
	Holder                  string
	Revision, Issued, Epoch int64
	Boot                    string
	Offset                  int64
}
type v3Account struct {
	Lease               v3Lease
	AckUp, AckDown, Seq int64
	Pending             *v3Checkpoint
}

func (c config) stateCipher() (cipher.AEAD, error) {
	// The original fixed bearer is a random 256-bit value. Domain-separate
	// the local journal from the signed wire format and other authorities.
	key := sha256.Sum256(fmt.Appendf(nil, "dx-state-v3\x00%t\x00%s\x00%s\x00%s\x00%d\x00%d\x00%d", c.OfflineSS2022, c.SnapshotKey, c.OfflineTenant, c.SnapshotURL, c.NodeID, c.ListenPort, c.OfflineSeconds))
	block, err := aes.NewCipher(key[:])
	if err != nil {
		return nil, err
	}
	return cipher.NewGCMWithRandomNonce(block)
}

// CLOCK_BOOTTIME includes suspend. A reboot requires online authority;
// a service restart during the same boot never resets the absolute expiry.
func clockOffset(now time.Time) int64 {
	var t unix.Timespec
	if unix.ClockGettime(unix.CLOCK_BOOTTIME, &t) != nil {
		return 0
	}
	return now.UnixNano() - t.Nano()
}
func (v *v3State) trusted(boot string, now time.Time) bool {
	return v.trustedSample(boot, now, clockOffset(now))
}

func (v *v3State) trustedSample(boot string, now time.Time, offset int64) bool {
	delta := offset - v.Offset
	return !v.Blocked && boot != "" && boot == v.Boot && v.Offset > 0 && delta >= -int64(time.Second) && delta <= int64(time.Second) && now.Unix() >= v.Issued-1
}
func (l *ledger) initV3(c config) error {
	if !c.valid() || !c.validV3() {
		return rejected
	}
	raw, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil || len(raw) < 32 {
		return rejected
	}
	l.boot = string(raw)
	l.seal, err = c.stateCipher()
	if err != nil {
		return rejected
	}
	l.state.Version = 3
	l.state.Offline = &v3State{Holder: randomID()}
	return nil
}

// Write the control barrier before dispatch. A crash between receiving a
// withdrawal and committing the denial cannot resurrect the old authority.
func (l *ledger) barrier(start bool) error {
	path := filepath.Join(l.dir.Name(), "control.pending")
	if start {
		f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			return err
		}
		if err = f.Close(); err != nil {
			return err
		}
	} else if err := os.Remove(path); err != nil {
		return err
	}
	return l.dir.Sync()
}

// l.mu held, or still inside openLedger before publication.
func (l *ledger) blockClock() error {
	v := l.state.Offline
	if v.Blocked {
		return nil
	}
	v.Blocked = true
	return l.save()
}

func (l *ledger) loadV3(raw []byte) error {
	data, err := l.seal.Open(nil, nil, raw, nil)
	if err != nil {
		return rejected
	}
	var b book
	if json.Unmarshal(data, &b) != nil || b.Node != l.state.Node || b.Version != 3 || b.Offline == nil || !hexID(b.Offline.Holder, 32) || b.Accounts == nil || b.Owners == nil || b.Credentials == nil {
		return rejected
	}
	for key, a := range b.Accounts {
		if a == nil || a.Offline == nil {
			return rejected
		}
		g := a.Offline.Lease
		route := g.Route.binding
		if key != g.ID || g.Epoch > b.Offline.Epoch || a.Period != route.Period || b.Owners[a.Binding] != a.User || a.Binding != route.BindingID || a.User != route.UserID || a.Up < 0 || a.Down < 0 || a.Left < 0 || a.Left != g.Budget-a.Up-a.Down || !route.limitsValid() {
			return rejected
		}
	}
	l.state = b
	if _, err := os.Lstat(filepath.Join(l.dir.Name(), "control.pending")); err == nil {
		if l.blockClock() != nil || l.barrier(false) != nil {
			return rejected
		}
	} else if !os.IsNotExist(err) {
		return rejected
	}
	return nil
}

func (a *account) live(now time.Time) bool {
	return !a.Retired && a.Left > 0 && now.Before(time.Unix(a.Offline.Lease.Until, 0))
}

// The new authority must never give bytes back, including after an ACK
// has been lost. Only a fresh, independent lease may start a new budget.
func (l *ledger) accept(c config, s v3Roster, h v3Hello, now time.Time) error {
	// Pair wall and boot clock samples before contention on a durable write.
	// Revalidate at acquisition as well: waiting must never extend freshness.
	offset := clockOffset(now)
	l.mu.Lock()
	defer l.mu.Unlock()
	v := l.state.Offline
	locked := time.Now()
	probe := v3State{Boot: l.boot, Issued: s.Issued, Offset: offset}
	if !probe.trusted(l.boot, locked) || (locked.Unix() != now.Unix() && !s.valid(c, h, locked)) {
		return rejected
	}
	if l.failed || !s.valid(c, h, now) || h.Holder != v.Holder || s.Revision <= v.Revision || s.Issued < v.Issued {
		return rejected
	}
	// A changed identifier must not reset an active physical reservation or
	// unconfirmed same-window spend. Only an already-dispatched final can
	// legitimately overlap its successor (lost receipt); viewV3 fences that
	// successor until replay, across restart as well.
	occupied := make(map[int64]bool)
	reserved := make(map[string]bool)
	for _, a := range l.state.Accounts {
		x := a.Offline
		if a.Retired && x.Pending != nil && x.Pending.Final {
			continue
		}
		if now.Unix() < x.Lease.Until {
			occupied[x.Lease.Inventory] = true
		}
		reserved[accountKey(a.Binding, a.Period)] = true
	}
	epoch := v.Epoch
	for _, g := range s.Leases {
		b := g.Route.binding
		owner := l.state.Owners[b.BindingID]
		id := l.state.Credentials[credentialKey(b.UUID)]
		if (owner != 0 && owner != b.UserID) || (id != 0 && id != b.BindingID) {
			return rejected
		}
		a := l.state.Accounts[g.ID]
		if a == nil {
			if g.Epoch <= v.Epoch || g.Budget != *b.Remaining || occupied[g.Inventory] || reserved[accountKey(b.BindingID, b.Period)] {
				return rejected
			}
			epoch = max(epoch, g.Epoch)
		} else {
			old := a.Offline.Lease
			if old.Epoch != g.Epoch || old.Inventory != g.Inventory || old.Term != g.Term || old.Budget != g.Budget || !sameBinding(old.Route.binding, b) || *old.Route.Speed != *b.Speed || *b.Remaining < a.Left {
				return rejected
			}
		}
	}
	keep := make(map[string]bool)
	for _, g := range s.Leases {
		b := g.Route.binding
		keep[g.ID] = true
		l.state.Owners[b.BindingID] = b.UserID
		l.state.Credentials[credentialKey(b.UUID)] = b.BindingID
		a := l.state.Accounts[g.ID]
		if a == nil {
			a = &account{Binding: b.BindingID, User: b.UserID, Period: b.Period, Left: g.Budget, Offline: &v3Account{}}
			l.state.Accounts[g.ID] = a
		}
		// A previously denied lease can only drain, even if the panel never saw the outage.
		if a.Retired {
			continue
		}
		g.Until = min(g.Until, s.Issued+c.OfflineSeconds)
		a.Offline.Lease = g
	}
	for k, a := range l.state.Accounts {
		if !keep[k] {
			a.Retired = true
		}
	}
	v.Blocked = false
	v.ServerKey = s.ServerKey
	v.Revision = s.Revision
	v.Issued = s.Issued
	v.Epoch = epoch
	v.Boot = l.boot
	v.Offset = offset
	return l.save()
}

// Durable withdrawal, never erase pending traffic. A valid empty response
// uses accept() instead so that its strictly newer watermark also survives.
func (l *ledger) denyV3() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.failed {
		return rejected
	}
	changed := false
	for _, a := range l.state.Accounts {
		if !a.Retired {
			a.Retired = true
			changed = true
		}
	}
	clear(l.meters)
	if !changed {
		return nil
	}
	return l.save()
}

func (l *ledger) viewV3(c config, now time.Time) (snapshot, error) {
	// Do not compare a pre-lock wall time to a post-lock boot time. Require
	// both pairs to be trustworthy, including any jump during the wait.
	offset := clockOffset(now)
	l.mu.Lock()
	defer l.mu.Unlock()
	s := snapshot{ssKey: l.state.Offline.ServerKey, Version: 3, NodeID: c.NodeID, Port: c.ListenPort}
	if l.failed {
		return s, rejected
	}
	locked := time.Now()
	trusted := l.state.Offline.trustedSample(l.boot, now, offset) && l.state.Offline.trusted(l.boot, locked)
	if !trusted && l.blockClock() != nil {
		return s, rejected
	}
	draining := make(map[string]bool)
	for _, a := range l.state.Accounts {
		if a.Retired {
			draining[accountKey(a.Binding, a.Period)] = true
		}
	}
	next := make(map[int]*meter)
	for _, a := range l.state.Accounts {
		if !trusted || !a.live(now) || !a.live(locked) || draining[accountKey(a.Binding, a.Period)] {
			continue
		}
		g := a.Offline.Lease
		b := g.Route.binding
		b.Expires = g.Until
		left := a.Left
		b.Remaining = &left
		m := l.meters[a.Binding]
		if m == nil || m.a != a {
			m = l.newMeter(a, *b.Speed)
		}
		b.meter = m
		next[a.Binding] = m
		s.Bindings = append(s.Bindings, b)
		s.Expires = max(s.Expires, g.Until)
	}
	l.meters = next
	if !validBindings(s.Bindings, now.Unix()) {
		return snapshot{}, rejected
	}
	return s, nil
}
