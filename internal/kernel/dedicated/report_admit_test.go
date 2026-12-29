package dedicated

import (
	"context"
	"testing"
	"time"
)

func TestReportAdmission(t *testing.T) {
	for _, kind := range []string{"ack", "held", "empty", "retired", "cancel", "replaced", "failed"} {
		t.Run(kind, func(t *testing.T) {
			l := &ledger{meters: make(map[int]*meter)}
			a := &account{Binding: 1, Left: 99, sending: make(chan struct{})}
			m := &meter{store: l, a: a}
			l.meters[1] = m
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			res := make(chan bool, 1)
			go func() { res <- m.available(ctx) }()
			select {
			case v := <-res:
				t.Fatalf("returned %v before ACK", v)
			case <-time.After(25 * time.Millisecond):
			}
			if kind == "cancel" {
				cancel()
			} else {
				l.mu.Lock()
				switch kind {
				case "held":
					a.held = true
				case "empty":
					a.Left = 0
				case "retired":
					a.Retired = true
				case "failed":
					l.failed = true
				case "replaced":
					delete(l.meters, 1)
				}
				close(a.sending)
				a.sending = nil
				l.mu.Unlock()
			}
			select {
			case v := <-res:
				if v != (kind == "ack") || ctx.Err() != nil && v {
					t.Fatalf("admission %v", v)
				}
			case <-time.After(500 * time.Millisecond):
				t.Fatal("stuck")
			}
		})
	}
}
