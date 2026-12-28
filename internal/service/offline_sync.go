package service

import (
	"context"
	"strings"
	"time"

	"github.com/cedar2025/xboard-node/internal/controlplane"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/cedar2025/xboard-node/internal/nlog"
)

func validRoster(users []model.UserSpec) bool {
	if users == nil {
		return false
	}
	ids := make(map[int]bool, len(users))
	keys := make(map[string]bool, len(users))
	for _, u := range users {
		if u.ID <= 0 || strings.TrimSpace(u.UUID) == "" || u.DeviceLimit < 0 || u.SpeedLimit < 0 || ids[u.ID] || keys[u.UUID] {
			return false
		}
		ids[u.ID] = true
		keys[u.UUID] = true
	}
	return true
}

type reconciliation struct {
	revision   uint64
	snapshot   controlplane.Snapshot
	err        error
	discovered bool
	push       controlplane.PushClient
}

// Only this goroutine does recovery I/O. In particular a slow handshake must
// never block the event loop while the authorization deadline approaches.
func (s *Service) reconcileAsync(ctx context.Context, discovery bool) {
	o := s.offline
	o.discoverPending = o.discoverPending || discovery
	if !s.pullActive.CompareAndSwap(false, true) {
		return
	}
	r := reconciliation{revision: o.revision}
	discover := (o.discoverPending || o.restored) && (s.wsClient == nil || !s.wsDisconnectAt.IsZero() && time.Since(s.wsDisconnectAt) > 10*time.Minute)
	o.discoverPending = false
	go func() {
		if discover {
			var err error
			r.push, err = s.source.Discover(ctx, s.wsMetrics, s.wsEvents, s.wsStatusCh)
			r.discovered = err == nil
		}
		if ctx.Err() != nil || o.rejected() {
			return
		}
		r.snapshot, r.err = s.source.Poll(ctx)
		select {
		case o.result <- r:
		case <-ctx.Done():
		}
	}()
}

// A partial sync may reduce privileges but can never grant a new credential
// or extend the time window. Retain only unchanged identities and limits.
func intersect(current, updated []model.UserSpec) []model.UserSpec {
	keep := make(map[model.UserSpec]bool, len(updated))
	for _, u := range updated {
		keep[u] = true
	}
	out := make([]model.UserSpec, 0, len(current))
	for _, u := range current {
		if keep[u] {
			out = append(out, u)
		}
	}
	return out
}
func (s *Service) acceptReconciliation(ctx context.Context, r reconciliation) error {
	o := s.offline
	s.wsResyncPending.Store(false)
	if o.rejected() || ctx.Err() != nil {
		return nil
	}
	if r.discovered {
		o.restored = false
		if s.wsClient == nil && r.push != nil || s.wsClient != nil && !s.wsClient.IsConnected() {
			if s.wsCancel != nil {
				s.wsCancel()
			}
			s.metricsMu.Lock()
			s.wsClient = r.push
			s.wsDisconnectAt = time.Time{}
			s.metricsMu.Unlock()
			s.startWSClient(ctx)
		}
	}
	if r.revision != o.revision {
		return nil
	} // late REST cannot undo a WS change
	snap := r.snapshot
	if !validRoster(snap.Users) {
		return nil
	}
	if len(snap.Users) == 0 {
		return s.revoke(ctx)
	}
	complete := r.err == nil && snap.Config != nil
	if complete {
		hash := computeConfigHash(snap.Config)
		if hash != s.lastConfigHash || s.cert.CertRenewed() {
			if err := o.invalidate(); err != nil {
				return err
			}
			// Reload installs lastUsers on the replacement listener. Revoke
			// removed or rotated credentials first; grant additions only after
			// the new configuration has actually been accepted.
			survivors := intersect(s.lastUsers, snap.Users)
			if len(survivors) != len(s.lastUsers) {
				expected := computeUserHash(survivors)
				s.applyUserUpdate(ctx, survivors, expected)
				if s.lastUserHash != expected || (len(survivors) > 0 && !s.kernel.IsRunning()) {
					return s.revoke(ctx)
				}
			}
			if o.rejected() {
				return s.revoke(ctx)
			}
			s.trackAndEnforce(ctx)
			complete = s.applyConfig(ctx, snap.Config, hash, false)
		}
	}
	if !complete {
		snap.Users = intersect(s.lastUsers, snap.Users)
		if len(snap.Users) == 0 {
			return s.revoke(ctx)
		}
	}
	return s.installRoster(ctx, snap.Users, complete)
}

func (s *Service) installRoster(ctx context.Context, users []model.UserSpec, renew bool) error {
	o := s.offline
	if len(users) == 0 {
		return s.revoke(ctx)
	}
	hash := computeUserHash(users)
	if hash != s.lastUserHash || !s.kernel.IsRunning() {
		if err := o.invalidate(); err != nil {
			return err
		}
		s.applyUserUpdate(ctx, users, hash)
		if s.lastUserHash != hash || !s.kernel.IsRunning() {
			nlog.Core().Error("failed to apply authority, stopping listener")
			return s.revoke(ctx)
		}
	}
	if renew {
		if err := s.newLease(); err != nil {
			return err
		}
	}
	return s.saveAuthority()
}

// WS updates are authoritative changes to the active roster, not proof that
// both the config and the complete list just synchronized. Keep the old TTL.
func (s *Service) acceptOfflineEvent(ctx context.Context, e controlplane.Event) error {
	o := s.offline
	if o.rejected() {
		return nil
	}
	if e.Type == controlplane.EventSyncDevices {
		s.handleWSEvent(ctx, e)
		return nil
	}
	if o.auth.Issued.IsZero() || s.leaseLeft() <= 0 {
		o.revision++
		s.pullViaAPIAsync(ctx)
		return nil
	}
	var users []model.UserSpec
	switch e.Type {
	case controlplane.EventSyncConfig:
		if e.Config == nil || e.Config.ServerPort <= 0 || e.Config.ServerPort > 65535 || (e.Timestamp > 0 && e.Timestamp < o.auth.LastConfigWS) {
			return nil
		}
		o.auth.LastConfigWS = max(o.auth.LastConfigWS, e.Timestamp)
		o.revision++
		hash := computeConfigHash(e.Config)
		if hash == s.lastConfigHash {
			return nil
		}
		if err := o.invalidate(); err != nil {
			return err
		}
		if !s.applyConfig(ctx, e.Config, hash, false) {
			return nil
		}
		return s.saveAuthority()
	case controlplane.EventSyncUsers:
		users = e.Users
	case controlplane.EventSyncUserDelta:
		if len(e.DeltaUsers) == 0 {
			return nil
		}
		switch e.DeltaAction {
		case "remove":
			users = subtractUsers(s.lastUsers, e.DeltaUsers)
		case "add":
			users, _, _ = mergeUsers(s.lastUsers, e.DeltaUsers)
		default:
			return nil
		}
	default:
		return nil
	}
	if !validRoster(users) || (e.Timestamp > 0 && e.Timestamp < o.auth.LastUsersWS) {
		return nil
	}
	o.auth.LastUsersWS = max(o.auth.LastUsersWS, e.Timestamp)
	o.revision++
	return s.installRoster(ctx, users, false)
}
