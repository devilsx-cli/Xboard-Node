package dedicated

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// One controller, one journal, two bindings of the same owner. No modifications
// to HTTP deadlines; healthy must cross the window before a 4s timeout returns.
func TestFastIsolation(t *testing.T) {
	for _, mode := range []string{"timeout", "refused"} {
		t.Run(mode, func(t *testing.T) {
			var bad, ack, maximum, pending atomic.Int32
			var delivered atomic.Int64
			var released atomic.Bool
			began := make(chan struct{})
			unblock := make(chan struct{})
			l, c, m := ordinaryTestLedger(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var e struct {
					usageEvent
					Phase string `json:"phase"`
				}
				if json.NewDecoder(r.Body).Decode(&e) != nil {
					t.Error("wire")
					w.WriteHeader(400)
					return
				}
				if e.BindingID == 5 && e.Phase != "drain" {
					count := bad.Add(1)
					if count == 1 {
						close(began)
					}
					if e.Upload != 8192 || e.Download != 0 || e.Phase != "batch" {
						t.Error("bad event drift")
					}
					k := pending.Add(1)
					defer pending.Add(-1)
					if k > maximum.Load() {
						maximum.Store(k)
					}
					if mode == "timeout" && !released.Load() {
						select {
						case <-unblock:
						case <-r.Context().Done():
							return
						}
					}
					if mode == "refused" {
						w.Header().Set("Content-Type", "application/json")
						w.WriteHeader(409)
						fmt.Fprint(w, `{"error":"event_conflict"}`)
						return
					}
					if mode == "timeout" {
						w.WriteHeader(503)
						return
					}
				}
				balance := 0
				if e.BindingID == 6 && e.Phase == "" {
					ack.Add(1)
					delivered.Add(e.Upload + e.Download)
					balance = onlineWindow
				}
				fmt.Fprintf(w, `{"data":{"accepted":true,"remaining_bytes":%d}}`, balance)
			}))
			a := &account{Binding: 6, User: 101, Period: strings.Repeat("d", 32) + ":" + strings.Repeat("e", 32), Left: onlineWindow}
			l.state.Accounts[accountKey(6, a.Period)] = a
			l.state.Owners[6] = 101
			h := l.newMeter(a, 0)
			l.meters[6] = h
			if m.charge(t.Context(), 8192, false) != 8192 || !m.written(8192, 8192, false) {
				t.Fatal("bad seed")
			}
			stop := l.report(t.Context(), c)
			defer func() { released.Store(true); close(unblock); stop() }()
			select {
			case <-began:
			case <-time.After(time.Second):
				t.Fatal("no fault")
			}
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			start := time.Now()
			for i := 0; i < 9<<20; i += 8192 {
				if h.charge(ctx, 8192, false) != 8192 || !h.written(8192, 8192, false) {
					t.Fatalf("healthy blocked at %d bytes, bad=%d healthy_acks=%d", i, bad.Load(), ack.Load())
				}
			}
			elapsed := time.Since(start)
			for delivered.Load() < (9<<20) && ctx.Err() == nil {
				time.Sleep(10 * time.Millisecond)
			}
			if delivered.Load() != 9<<20 || ack.Load() == 0 || ctx.Err() != nil {
				t.Fatalf("healthy confirmation not independent: bytes=%d", delivered.Load())
			}
			if mode == "timeout" {
				limit := start.Add(6 * time.Second)
				for bad.Load() < 2 && time.Now().Before(limit) {
					time.Sleep(20 * time.Millisecond)
				}
				if bad.Load() != 2 || maximum.Load() != 1 {
					t.Fatalf("wrong timeout retry count %d overlap %d", bad.Load(), maximum.Load())
				}
			} else {
				time.Sleep(780 * time.Millisecond)
			}
			l.mu.Lock()
			defer l.mu.Unlock()
			if m.a.Pending == nil || m.a.Pending.Upload != 8192 || m.a.Pending.EventID != m.a.eventID() || m.a.spendable() != onlineWindow-8192 || m.a.Turn != 0 || l.failed || h.a.held {
				t.Fatal("pending lost, excess credit, or healthy held")
			}
			if mode == "refused" && (!m.a.held || bad.Load() != 1) {
				t.Fatalf("definitive refusal not isolated: retries=%d held=%v", bad.Load()-1, m.a.held)
			}
			t.Logf("PASS %s healthy crossed 9MiB in %s healthy_bytes=%d acks=%d bad_calls=%d preserved pending and credit", mode, elapsed, delivered.Load(), ack.Load(), bad.Load())
		})
	}
}
