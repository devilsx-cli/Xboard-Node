package dedicated

import (
	"context"
	"encoding/json"
	"fmt"

	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestOrdinaryColdSettlement(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	paid := make(chan usageEvent, 1)
	ready := make(chan struct{})
	var key, holder string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/dedicated-exit/ordinary/report":
			w.WriteHeader(401)
		case "/api/v1/dedicated-exit/v4/usage/8/9":
			<-ready
			var ev struct {
				usageEvent
				Holder string `json:"holder"`
			}
			if json.NewDecoder(r.Body).Decode(&ev) != nil || ev.Holder != holder || r.Header.Get("Authorization") != "Bearer "+key {
				t.Error("wrong settlement scope")
				w.WriteHeader(401)
				return
			}
			paid <- ev.usageEvent
			fmt.Fprint(w, `{"data":{"accepted":true,"remaining_bytes":0}}`)
		default:
			t.Error("unexpected configuration request")
			w.WriteHeader(403)
		}
	}))
	defer server.Close()
	m := Machine{ordinary: true, node: 915, base: server.URL, dir: filepath.Join(t.TempDir(), "state"), role: "front", proto: "anytls-ech"}
	var err error
	key, err = m.device()
	if err != nil {
		t.Fatal(err)
	}
	c := IndependentFront(server.URL, 8, 9, key, filepath.Join(m.dir, "v4")).c
	c.ordinary = true
	c.SnapshotURL = server.URL + "/api/v1/dedicated-exit/v4/sync/8/9"
	l, err := openLedger(c)
	if err != nil {
		t.Fatal(err)
	}
	holder = l.state.Holder
	close(ready)
	period := strings.Repeat("a", 32) + ":" + strings.Repeat("b", 32)
	id := (&account{Period: period}).eventID()
	l.state.Accounts[accountKey(5, period)] = &account{Binding: 5, User: 101, Period: period, Left: 10, Staged: true, Pending: &usageEvent{EventID: id, UserID: 101, BindingID: 5, PeriodID: period, Upload: 2, Download: 3}}
	l.state.Owners[5] = 101
	if l.save() != nil {
		t.Fatal("fixture journal")
	}
	l.dir.Close()
	done := make(chan struct{})
	go func() {
		defer close(done)
		m.supervise(ctx, 24009, func(context.Context, decision, string) { t.Error("restarted forwarding") })
	}()
	select {
	case <-ctx.Done():
		t.Fatal("unconfirmed journal not retried after permanent revocation")
	case ev := <-paid:
		if ev.EventID != id || ev.Upload != 2 || ev.Download != 3 {
			t.Fatal("not same event")
		}
	}
	time.Sleep(60 * time.Millisecond)
	cancel()
	<-done
	again, e := openLedger(c)
	if e != nil {
		t.Fatal(e)
	}
	defer again.dir.Close()
	a := again.state.Accounts[accountKey(5, period)]
	if a.Pending != nil || a.Left != 0 {
		t.Fatal("debt or credit remains")
	}
}

func TestOrdinaryColdSettlementCheckpoint(t *testing.T) {
	type message struct {
		usageEvent
		Phase string `json:"phase"`
	}
	events := make(chan message, 4)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var e message
		if json.NewDecoder(r.Body).Decode(&e) != nil || r.URL.Path != "/api/v1/dedicated-exit/v4/usage/8/9" {
			t.Error("unexpected request")
			w.WriteHeader(400)
			return
		}
		events <- e
		if e.Phase == "park" && len(events) == 1 {
			w.WriteHeader(503)
			return
		}
		fmt.Fprint(w, `{"data":{"accepted":true,"remaining_bytes":0}}`)
	}))
	defer s.Close()
	m := Machine{ordinary: true, node: 915, base: s.URL, dir: filepath.Join(t.TempDir(), "device"), role: "front"}
	key, e := m.device()
	if e != nil {
		t.Fatal(e)
	}
	c := IndependentFront(s.URL, 8, 9, key, filepath.Join(m.dir, "v4")).c
	c.ordinary = true
	c.SnapshotURL = s.URL + "/api/v1/dedicated-exit/v4/sync/8/9"
	c.UsageURL = strings.Replace(c.SnapshotURL, "/sync/", "/usage/", 1)
	l, e := openLedger(c)
	if e != nil {
		t.Fatal(e)
	}
	c.holder = l.state.Holder

	a := &account{Binding: 5, User: 101, Period: strings.Repeat("a", 32) + ":" + strings.Repeat("b", 32), Left: 13}
	l.state.Accounts[accountKey(5, a.Period)] = a
	l.state.Owners[5] = 101
	mt := l.newMeter(a, 0)
	l.meters[5] = mt
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if mt.charge(ctx, 3, false) != 3 || !mt.written(3, 3, false) || mt.charge(ctx, 5, true) != 5 || !mt.written(5, 5, true) {
		t.Fatal("local writes")
	}
	l.flush(ctx, c)
	if !a.Parked || a.Pending == nil || len(events) != 1 {
		t.Fatal("missing durable outstanding batch")
	}
	l.dir.Close()
	if m.settle(ctx, key) || len(events) != 3 {
		t.Fatal("post-write checkpoint not recovered")
	}
	x, y, z := <-events, <-events, <-events
	if x.Phase != "park" || x.Upload != 3 || x.Download != 5 || x != y || z.Phase != "" || z.usageEvent != x.usageEvent {
		t.Fatal("checkpoint id or prefix changed")
	}
	if m.settle(ctx, key) || len(events) != 0 {
		t.Fatal("already settled")
	}
}
