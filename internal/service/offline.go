package service

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/cedar2025/xboard-node/internal/controlplane"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/cedar2025/xboard-node/internal/nlog"
	"github.com/cedar2025/xboard-node/internal/panel"
	"github.com/google/uuid"
)

type continuity struct {
	*offlineStore
	auth            authority
	restored        bool
	discoverPending bool
	boot            string
	highWater       time.Time
	denied          chan struct{}
	once            sync.Once
	result          chan reconciliation
	revision        uint64
	mu              sync.Mutex // journal only; never held across network or kernel calls
	usage           trafficJournal
}

func (s *Service) enableOffline() error {
	if _, ok := s.source.(*controlplane.PanelControlPlane); !ok {
		return errors.New("offline: ordinary panel control plane required")
	}
	d, err := openOffline(s.cfg)
	if err != nil {
		return err
	}
	boot, _, err := bootStamp()
	if err != nil {
		d.lock.Close()
		return err
	}
	s.offline = &continuity{offlineStore: d, boot: boot, denied: make(chan struct{}), result: make(chan reconciliation, 1)}
	o := s.offline
	s.source.(*controlplane.PanelControlPlane).Guard(func() { o.once.Do(func() { close(o.denied) }) }, o.claimTransport)
	if err = d.read(".usage", &o.usage); err != nil {
		d.lock.Close()
		return err
	}
	o.highWater = o.usage.Observed
	if err = d.read(".auth", &o.auth); err != nil {
		d.lock.Close()
		return err
	}
	if o.auth.Config != nil && (o.auth.Generation == "" || o.auth.Generation != o.usage.Authorization) {
		o.auth = authority{}
		if err = o.invalidate(); err != nil {
			d.lock.Close()
			return err
		}
	}
	return nil
}

func (s *Service) bootstrap(ctx context.Context) (controlplane.Bootstrap, error) {
	b, err := s.source.Initial(ctx, s.wsMetrics, s.wsEvents, s.wsStatusCh)
	o := s.offline
	if o == nil {
		return b, err
	}
	if err != nil {
		if o.rejected() || b.Users != nil && computeUserHash(b.Users) != computeUserHash(o.auth.Users) {
			// An explicit change has priority even if fetching its companion config failed.
			if e := o.invalidate(); e != nil {
				return b, e
			}
			return b, err
		}
		if !panel.Unavailable(err) || ctx.Err() != nil {
			return b, err
		}
		a := o.auth
		if s.leaseLeft() <= 0 {
			if e := o.invalidate(); e != nil {
				return b, e
			}
			return b, err
		}
		if shorter := a.Issued.Add(s.cfg.Offline.MaxAge); shorter.Before(a.Until) {
			o.auth.Until = shorter
			if e := o.publish(); e != nil {
				return b, e
			}
		}
		if e := model.ValidateNodeSpec(a.Config, s.cfg.Kernel); e != nil {
			return b, e
		}
		o.restored = true
		nlog.Core().Warn("panel unavailable: restoring bounded authorization", "until", a.Until)
		return controlplane.Bootstrap{Push: b.Push, Config: a.Config, Users: a.Users, PushInterval: a.PushInterval, PullInterval: a.PullInterval}, nil
	}
	if b.Config != nil {
		if err = o.invalidate(); err != nil {
			return b, err
		}
		if !validRoster(b.Users) {
			return b, errors.New("offline: missing initial users")
		}
		if err = s.newLease(); err != nil {
			return b, err
		}
	}
	return b, nil
}
func (s *Service) saveAuthority() error {
	o := s.offline
	if len(s.lastUsers) == 0 || s.lastConfig == nil || !s.kernel.IsRunning() {
		o.auth = authority{}
		return o.invalidate()
	}
	o.auth.Config = s.lastConfig
	o.auth.Users = s.lastUsers
	o.auth.PushInterval = s.pushInterval
	o.auth.PullInterval = s.pullInterval
	return o.publish()
}

// The journal commits which encrypted authorization is current. A crash
// between files, a missing journal, or copying back a revoked .auth file
// can remove offline availability, but cannot restore old permissions.
func (o *continuity) publish() error {
	o.auth.Generation = uuid.NewString()
	if err := o.write(".auth", o.auth); err != nil {
		return err
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.usage.Authorization = o.auth.Generation
	return o.commitJournal()
}
func (o *continuity) invalidate() error {
	err := o.offlineStore.invalidate()
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.usage.Authorization != "" {
		o.usage.Authorization = ""
		err = errors.Join(err, o.commitJournal())
	}
	return err
}

func (s *Service) newLease() error {
	boot, at, err := bootStamp()
	if err != nil {
		return err
	}
	now := time.Now().Round(0)
	o := s.offline
	o.highWater = now
	o.auth = authority{Boot: boot, BootAt: at, Issued: now, Until: now.Add(s.cfg.Offline.MaxAge), LastConfigWS: o.auth.LastConfigWS, LastUsersWS: o.auth.LastUsersWS}
	return nil
}
func (s *Service) leaseLeft() time.Duration {
	o := s.offline
	now := time.Now().Round(0)
	if now.Before(o.highWater) {
		return 0
	}
	o.highWater = now
	_, elapsed, err := bootStamp()
	if err != nil {
		return 0
	}
	return o.auth.left(now, s.cfg.Offline.MaxAge, o.boot, elapsed)
}

// Remove the durable grant before touching the listener; never roll back a
// revocation to a previously working, but no longer authorized, user list.
func (s *Service) revoke(ctx context.Context) error {
	o := s.offline
	o.revision++
	err := o.invalidate()
	o.auth = authority{}
	if s.kernel.IsRunning() || len(s.lastUsers) != 0 {
		s.applyUserUpdate(ctx, []model.UserSpec{}, "")
	}
	return err
}

func (o *continuity) rejected() bool {
	select {
	case <-o.denied:
		return true
	default:
		return false
	}
}
func (s *Service) closeOffline() {
	if s.wsCancel != nil {
		s.wsCancel()
	}
	s.pushMu.Lock()
	defer s.pushMu.Unlock()
	if s.offline.rejected() {
		if err := s.offline.invalidate(); err != nil {
			nlog.Core().Error("cannot disarm revoked authorization", "error", err)
		}
	}
	s.offline.lock.Close()
}
