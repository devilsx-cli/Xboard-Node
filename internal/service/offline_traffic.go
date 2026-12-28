package service

import (
	"errors"
	"time"

	"github.com/cedar2025/xboard-node/internal/limiter"
	"github.com/cedar2025/xboard-node/internal/nlog"
	"github.com/google/uuid"
)

// Only deltas cross a restart. A new kernel's cumulative baseline is zero.
// The immutable batch sent to the panel and the next delta set are separate;
// sampling can continue while a report is blocked on the network.
type trafficJournal struct {
	Authorization string
	Holds         map[int]limiter.DynamicHold `json:",omitempty"`
	ConfigHash    string
	Observed      time.Time
	ID, Confirmed string
	Batch, Queued map[int][2]int64
	Attempt       string // "legacy" is an ambiguous non-idempotent submission
}

func (o *continuity) commitJournal() error {
	if err := o.write(".usage", &o.usage); err != nil {
		nlog.Core().Error("offline: cannot checkpoint usage, stopping authorization", "error", err)
		o.once.Do(func() { close(o.denied) })
		return err
	}
	return nil
}

func (s *Service) checkpoint() {
	o := s.offline
	o.mu.Lock()
	defer o.mu.Unlock()
	j := &o.usage
	delta := s.tracker.FlushTraffic()
	if len(delta) == 0 && time.Since(j.Observed) < time.Minute {
		return
	}
	if j.Queued == nil {
		j.Queued = make(map[int][2]int64, len(delta))
	}
	for id, d := range delta {
		t := j.Queued[id]
		t[0] += d[0]
		t[1] += d[1]
		j.Queued[id] = t
	}
	j.Observed = time.Now().Round(0)
	j.Holds = s.speedTracker.ActiveHolds(j.Observed)
	j.ConfigHash = s.lastConfigHash
	_ = o.commitJournal()
}

// Freeze before I/O, never regenerate an ID after timeout, crash, or lost ACK.
func (s *Service) beginBatch() error {
	o := s.offline
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.rejected() {
		return errors.New("offline: reporting disabled after denial")
	}
	j := &o.usage
	if j.Attempt == "legacy" {
		return errors.New("legacy traffic acknowledgement uncertain: manual reconciliation required")
	}
	if j.ID == "" && len(j.Queued) > 0 {
		j.ID = uuid.NewString()
		j.Batch, j.Queued = j.Queued, nil
		if err := o.commitJournal(); err != nil {
			return err
		}
	}
	s.pendingTraffic, s.pendingReportID, s.confirmedReportID = j.Batch, j.ID, j.Confirmed
	return nil
}

// Guard the actual transport, not an earlier observation of handshake mode.
// Never downgrade a possibly accepted v2 report to the unkeyed legacy route.
func (o *continuity) claimTransport(legacy bool) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	j := &o.usage
	if j.Attempt == "v2" && !legacy {
		return nil
	}
	if j.Attempt != "" {
		return errors.New("offline: cannot replay batch across transports")
	}
	j.Attempt = "v2"
	if legacy {
		j.Attempt = "legacy"
	}
	return o.commitJournal()
}
func (o *continuity) ackBatch() error {
	o.mu.Lock()
	defer o.mu.Unlock()
	j := &o.usage
	j.Confirmed, j.ID, j.Batch, j.Attempt = j.ID, "", nil, ""
	return o.commitJournal()
}
func (o *continuity) queued() bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return len(o.usage.Queued) > 0
}
