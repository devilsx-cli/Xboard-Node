package dedicated

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func ordinaryTestLedger(t *testing.T, h http.Handler) (*ledger, config, *meter) {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	c := IndependentFront(srv.URL, 8, 9, strings.Repeat("b", 64), filepath.Join(t.TempDir(), "v4")).c
	c.ordinary = true
	c.SnapshotURL = srv.URL + "/api/v1/dedicated-exit/v4/sync/8/9"
	c.UsageURL = srv.URL + "/api/v1/dedicated-exit/v4/usage/8/9"
	l, e := openLedger(c)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { l.dir.Close() })
	c.holder = l.state.Holder
	a := &account{Binding: 5, User: 101, Period: strings.Repeat("a", 32) + ":" + strings.Repeat("b", 32), Left: onlineWindow}
	l.state.Accounts[accountKey(5, a.Period)] = a
	l.state.Owners[5] = 101
	m := l.newMeter(a, 0)
	l.meters[5] = m
	return l, c, m
}
func TestBatchNoWireBeforeWrite(t *testing.T) {
	var calls atomic.Int32
	_, _, m := ordinaryTestLedger(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		time.Sleep(100 * time.Millisecond)
		fmt.Fprint(w, `{"data":{"accepted":true,"remaining_bytes":0}}`)
	}))
	if n := m.charge(t.Context(), 8192, false); n != 8192 {
		t.Fatal(n)
	}
	if calls.Load() != 0 || m.a.Up != 0 || m.a.Down != 0 {
		t.Fatalf("reserved but not written: HTTP=%d billed=%d", calls.Load(), m.a.Up)
	}
}

func TestBatchPostWriteAndRetry(t *testing.T) {
	type msg struct {
		usageEvent
		Phase string `json:"phase"`
	}
	var calls atomic.Int32
	wire := make(chan msg, 8)
	l, c, m := ordinaryTestLedger(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var x msg
		if json.NewDecoder(r.Body).Decode(&x) != nil {
			t.Error("wire")
			w.WriteHeader(400)
			return
		}
		wire <- x
		if calls.Add(1) == 2 {
			w.WriteHeader(503)
			return
		}
		left := 0
		if x.Phase == "" {
			left = onlineWindow
		}
		fmt.Fprintf(w, `{"data":{"accepted":true,"remaining_bytes":%d}}`, left)
	}))
	ctx := t.Context()
	take := func(up bool, used int64) {
		if m.charge(ctx, 8192, !up) != 8192 {
			t.Fatal("budget")
		}
		if !m.written(8192, used, !up) {
			t.Fatal("journal")
		}
	}
	take(true, 0)
	take(true, 4000)
	take(false, 23)
	if len(wire) != 0 {
		t.Fatal("sync call")
	}
	l.flush(ctx, c)
	x, y := <-wire, <-wire
	if x.Upload != 4000 || x.Download != 23 || x.usageEvent != y.usageEvent || y.Phase != "" || m.a.Pending == nil {
		t.Fatal("reserved bytes billed or lost journal")
	}
	take(false, 500)
	if l.save() != nil {
		t.Fatal("disk")
	}
	l.dir.Close()
	l2, e := openLedger(c)
	if e != nil {
		t.Fatal(e)
	}
	defer l2.dir.Close()
	l2.flush(ctx, c)
	z := <-wire
	if z != y {
		t.Fatal("retry changed after crash")
	}
	for _, a := range l2.state.Accounts {
		if a.Down != 500 || a.Pending != nil || !a.held || a.Exposure == 0 {
			t.Fatal("crash exposure silently lost or charged")
		}
	}
}

func TestBatchColdDrain(t *testing.T) {
	var received atomic.Int32
	var stopping atomic.Bool
	l, c, m := ordinaryTestLedger(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var e struct {
			usageEvent
			Phase string `json:"phase"`
		}
		if json.NewDecoder(r.Body).Decode(&e) != nil || e.Phase != "drain" || e.Upload+e.Download != 0 {
			t.Error("billed unused credit")
		}
		if stopping.Load() {
			w.WriteHeader(503)
			return
		}
		received.Add(1)
		fmt.Fprint(w, `{"data":{"accepted":true,"remaining_bytes":0}}`)
	}))
	ctx := t.Context()
	if m.charge(ctx, 8192, true) != 8192 || !m.written(8192, 0, true) {
		t.Fatal("zero write")
	}
	stopping.Store(true)
	l.closeBatches(ctx, c)
	l.dir.Close()
	stopping.Store(false)
	l2, err := openLedger(c)
	if err != nil {
		t.Fatal(err)
	}
	defer l2.dir.Close()
	l2.flush(ctx, c)
	l2.flush(ctx, c)
	if received.Load() != 1 {
		t.Fatal("cold drain lost after failed shutdown")
	}
}
func TestBatchCrashBound(t *testing.T) {
	var received atomic.Int32
	l, c, m := ordinaryTestLedger(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var e struct {
			usageEvent
			Phase string `json:"phase"`
		}
		if json.NewDecoder(r.Body).Decode(&e) != nil || e.Phase != "incident" || e.Upload != localSlice || e.Download != 0 {
			t.Error("settled undelivered range")
		}
		received.Add(1)
		fmt.Fprint(w, `{"data":{"accepted":true,"remaining_bytes":0,"review":true}}`)
	}))
	if m.charge(t.Context(), 8192, true) != 8192 {
		t.Fatal("reserve")
	}
	l.dir.Close()
	l2, err := openLedger(c)
	if err != nil {
		t.Fatal(err)
	}
	defer l2.dir.Close()
	l2.flush(t.Context(), c)
	l2.flush(t.Context(), c)
	for _, a := range l2.state.Accounts {
		if !a.Review || a.Left != 0 || !a.held || a.dirty() || received.Load() != 1 {
			t.Fatal("review not retained")
		}
	}
}
