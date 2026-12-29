package dedicated

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/cedar2025/xboard-node/internal/kernel/dedicated/syncapi"
	"github.com/google/uuid"
)

type usageEvent struct {
	EventID   string `json:"event_id"`
	BindingID int    `json:"binding_id"`
	UserID    int    `json:"user_id"`
	PeriodID  string `json:"period_id"`
	Upload    int64  `json:"upload_bytes"`
	Download  int64  `json:"download_bytes"`
}

func (e usageEvent) valid(a *account) bool {
	return e.BindingID == a.Binding && e.UserID == a.User && e.PeriodID == a.Period && uuid.Validate(e.EventID) == nil && e.Upload >= 0 && e.Download >= 0 && (e.Upload > 0 || e.Download > 0)
}

var usageClient = &http.Client{
	Timeout:       4 * time.Second,
	Transport:     &http.Transport{IdleConnTimeout: time.Minute},
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

func (c config) postUsage(ctx context.Context, event usageEvent) (int64, error) {
	if c.UsageURL == "" || (!c.Independent && !c.valid()) {
		return 0, rejected
	}
	var payload any = event
	if c.Independent {
		payload = struct {
			usageEvent
			Holder string `json:"holder"`
		}{event, c.holder}
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return 0, rejected
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.UsageURL, bytes.NewReader(body))
	if err != nil {
		return 0, rejected
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.SnapshotKey)
	resp, err := usageClient.Do(req)
	if err != nil {
		return 0, rejected
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, rejected
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4097))
	var ack struct {
		Data struct {
			Accepted  bool   `json:"accepted"`
			Remaining *int64 `json:"remaining_bytes"`
		} `json:"data"`
	}
	if err != nil || len(raw) > 4096 || syncapi.StrictJSON(raw, &ack) != nil || !ack.Data.Accepted || ack.Data.Remaining == nil || *ack.Data.Remaining < -1 || (c.Independent && (*ack.Data.Remaining < 0 || *ack.Data.Remaining > onlineWindow)) {
		return 0, rejected
	}
	return *ack.Data.Remaining, nil
}

// Promote accumulated reservations to an immutable event before network I/O.
// An ambiguous result leaves the event on disk and freezes this entitlement.
func (l *ledger) sendOne(ctx context.Context, c config, a *account) {
	l.mu.Lock()
	if l.failed || a.sending != nil || ctx.Err() != nil {
		l.mu.Unlock()
		return
	}
	if a.Pending == nil {
		if a.Up == 0 && a.Down == 0 {
			l.mu.Unlock()
			return
		}
		a.Pending = &usageEvent{EventID: uuid.NewString(), BindingID: a.Binding, UserID: a.User, PeriodID: a.Period, Upload: a.Up, Download: a.Down}
		a.Up, a.Down = 0, 0
		if l.save() != nil {
			l.mu.Unlock()
			return
		}
	}
	a.sending = make(chan struct{})
	event := *a.Pending
	l.mu.Unlock()
	left, err := c.postUsage(ctx, event)
	l.mu.Lock()
	defer l.mu.Unlock()
	close(a.sending)
	a.sending = nil
	if err != nil || l.failed || (left < 0 && a.Left >= 0) {
		a.held = true
		log.Print("dedicated usage unconfirmed; entitlement suspended")
		return
	}
	if c.Independent {
		// charge waits for the in-flight immutable event. Only the confirmed
		// prefix may replenish the local sliding budget, never more than its ACK.
		a.Left = min(left, a.Left+event.Upload+event.Download)
	} else if left >= 0 && (a.Left < 0 || left < a.Left) {
		a.Left = left
	}
	a.Pending = nil
	a.held = false
	if l.save() != nil {
		log.Print("dedicated usage state unavailable; denying traffic")
	}
}

func (l *ledger) flush(ctx context.Context, c config) {
	l.mu.Lock()
	var records []*account
	for _, a := range l.state.Accounts {
		if a.Pending != nil || a.Up != 0 || a.Down != 0 {
			records = append(records, a)
		}
	}
	l.mu.Unlock()
	if len(records) == 0 {
		return
	}
	if len(records) == 1 {
		l.sendOne(ctx, c, records[0])
		return
	}
	// One slow POST must not freeze the whole restart backlog. Keep the
	// concurrency bounded per gateway, not per user. sendOne still locks
	// reservations per account and never mutates an unacknowledged event.
	jobs := make(chan *account)
	var workers sync.WaitGroup
	for range 2 {
		workers.Go(func() {
			for a := range jobs {
				l.sendOne(ctx, c, a)
			}
		})
	}
	defer workers.Wait()
	defer close(jobs)
	for _, a := range records {
		select {
		case jobs <- a:
		case <-ctx.Done():
			return
		}
	}
}

func (l *ledger) report(ctx context.Context, c config) func() {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			l.flush(ctx, c)
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
		}
	}()
	return func() {
		cancel()
		<-done
		last, stop := context.WithTimeout(context.Background(), 2*time.Second)
		defer stop()
		l.flush(last, c)
	}
}
