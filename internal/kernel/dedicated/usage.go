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
	return c.postMeter(ctx, event, "")
}
func (c config) postMeter(ctx context.Context, event usageEvent, phase string) (int64, error) {
	if c.UsageURL == "" || (!c.Independent && !c.valid()) {
		return 0, rejected
	}
	var payload any = event
	if c.Independent {
		payload = struct {
			usageEvent
			Holder string `json:"holder"`
			Phase  string `json:"phase,omitempty"`
		}{event, c.holder, phase}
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
		if c.ordinary && resp.StatusCode >= 400 && resp.StatusCode < 500 && resp.StatusCode != 408 && resp.StatusCode != 425 && resp.StatusCode != 429 {
			// Only a typed, immutable scope or event conflict is terminal.
			// Authorization may be restored; pause this lease while retrying.
			var denial struct {
				Error string `json:"error"`
			}
			b, e := io.ReadAll(io.LimitReader(resp.Body, 4097))
			if e == nil && len(b) <= 4096 && syncapi.StrictJSON(b, &denial) == nil {
				switch denial.Error {
				case "event_conflict", "grant_mismatch", "meter_mismatch", "grant_budget", "drain_scope", "review_scope", "review_bound", "tail_review", "wrong_tail", "wrong_instance", "unknown_period", "unknown_binding", "delivery_mode", "invalid_input":
					return 0, permanentRefusal
				}
			}
			return 0, pausedRefusal
		}
		return 0, rejected
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4097))
	var ack struct {
		Data struct {
			Accepted  bool   `json:"accepted"`
			Review    bool   `json:"review,omitempty"`
			Remaining *int64 `json:"remaining_bytes"`
		} `json:"data"`
	}
	if err != nil || len(raw) > 4096 || syncapi.StrictJSON(raw, &ack) != nil || !ack.Data.Accepted || ack.Data.Remaining == nil || *ack.Data.Remaining < -1 || (c.Independent && (*ack.Data.Remaining < 0 || *ack.Data.Remaining > onlineWindow)) {
		return 0, rejected
	}
	if ack.Data.Review {
		if !c.ordinary || *ack.Data.Remaining != 0 || (phase != "batch" && phase != "park" && phase != "incident") {
			return 0, rejected
		}
		return 0, manualReview
	}
	return *ack.Data.Remaining, nil
}

// Promote accumulated reservations to an immutable event before network I/O.
// An ambiguous result leaves the event on disk and freezes this entitlement.
func (l *ledger) sendOne(ctx context.Context, c config, a *account) {
	if c.ordinary {
		l.batch(ctx, c, a)
		return
	}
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
		if a.dirty() && !a.Refused {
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

// Live ordinary reporting cannot wait for an entire flush round: a peer's
// HTTP timeout (4s) is longer than a healthy stream's frame deadline. Keep
// two slots per gateway and at most one active POST sequence per binding,
// including older periods. Only the scheduler owns busy. Cancellation joins
// all senders before the synchronous final flush or ledger close.
func (l *ledger) reportBatches(ctx context.Context, c config) {
	const slots = 2
	tick := time.NewTicker(batchInterval)
	defer tick.Stop()
	busy := make(map[int]bool)
	done := make(chan int, slots)
	defer func() {
		for len(busy) != 0 {
			delete(busy, <-done)
		}
	}()
	periodic := true
	for ctx.Err() == nil {
		if len(busy) < slots {
			l.mu.Lock()
			now := time.Now()
			for _, a := range l.state.Accounts {
				if len(busy) == slots || l.failed {
					break
				}
				if busy[a.Binding] || a.Refused || !a.dirty() || now.Before(a.retryAt) {
					continue
				}
				// Don't turn every completion into a per-packet POST. Timer ticks
				// cover small tails even if neither stream reaches sendAt.
				if !periodic && a.Pending == nil && !a.crashed && !a.Drain && !a.held && a.Up+a.Down < sendAt && a.spendable() >= 8192 {
					continue
				}
				busy[a.Binding] = true
				go func(a *account) { l.batch(ctx, c, a); done <- a.Binding }(a)
			}
			l.mu.Unlock()
		}
		periodic = false
		select {
		case <-ctx.Done():
			return
		case id := <-done:
			delete(busy, id)
		case <-tick.C:
			periodic = true
		case <-l.notify:
		}
	}
}

func (l *ledger) report(ctx context.Context, c config) func() {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		if c.ordinary {
			l.reportBatches(ctx, c)
			return
		}
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			l.flush(ctx, c)
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			case <-l.notify:
			}
		}
	}()
	return func() {
		cancel()
		<-done
		last, stop := context.WithTimeout(context.Background(), 2*time.Second)
		defer stop()
		if c.ordinary {
			l.closeBatches(last, c)
		} else {
			l.flush(last, c)
		}
	}
}
