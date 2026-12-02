package singbox

import (
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"
)

func TestDeviceGateCountsOverlappingIPsOnceAndExpiresGlobalState(t *testing.T) {
	tracker := NewConnTracker(0)
	stats := &userStats{ips: map[string]int{"192.0.2.1": 2}}
	tracker.UpdateGlobalDevices(map[int][]string{1: {"192.0.2.1", "192.0.2.3"}})
	if tracker.checkDeviceGate(stats, 1, "192.0.2.2", 2) {
		t.Fatal("overlapping IPs consumed two device slots")
	}
	if !tracker.checkDeviceGate(stats, 1, "192.0.2.4", 2) {
		t.Fatal("expected two distinct earlier IPs to fill the limit")
	}
	tracker.globalLastUpdate = time.Now().Add(-2 * time.Minute)
	if tracker.checkDeviceGate(stats, 1, "192.0.2.4", 2) {
		t.Fatal("stale global IPs consumed a slot")
	}
}

func TestTrafficSnapshotDuringConnectionChurn(t *testing.T) {
	const users, rounds = 64, 100
	tracker := NewConnTracker(0)
	ids := make(map[string]int, users)
	for id := 1; id <= users; id++ {
		ids[strconv.Itoa(id)] = id
	}
	tracker.SetUserMap(ids, "vless-in")
	var workers sync.WaitGroup
	for uuid := range ids {
		workers.Add(1)
		go func() {
			defer workers.Done()
			meta := testInboundContext(uuid, "192.0.2.1")
			for i := 0; i < rounds; i++ {
				conn := tracker.RoutedConnection(t.Context(), &testConn{}, meta, nil, nil)
				if _, err := conn.Write([]byte{1}); err != nil {
					t.Error(err)
				}
				conn.Close()
			}
		}()
	}
	for i := 0; i < rounds; i++ {
		tracker.GetUserTraffic()
	}
	workers.Wait()
	traffic, ips, active := tracker.GetUserTraffic()
	if active != 0 || len(ips) != 0 || len(tracker.connMap) != 0 || len(tracker.connectionsByUUID) != 0 {
		t.Fatal("closed connections still appear in the snapshot or connection indexes")
	}
	for _, id := range ids {
		if traffic[id] != [2]int64{0, rounds} {
			t.Fatalf("user %d counters %v", id, traffic[id])
		}
	}
}

func BenchmarkDeviceGate(b *testing.B) {
	tracker := NewConnTracker(0)
	stats := &userStats{ips: make(map[string]int)}
	var global []string
	for i := 0; i < 32; i++ {
		ip := fmt.Sprintf("192.0.2.%d", i+1)
		stats.addConn(ip)
		global = append(global, ip, fmt.Sprintf("198.51.100.%d", i+1))
	}
	tracker.UpdateGlobalDevices(map[int][]string{1: global})
	for _, ip := range []string{"192.0.2.1", "203.0.113.1"} {
		b.Run(ip, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				tracker.checkDeviceGate(stats, 1, ip, 48)
			}
		})
	}
}

func BenchmarkTrafficSnapshot(b *testing.B) {
	users := make(map[string]int, 10000)
	for i := 1; i <= 10000; i++ {
		users[strconv.Itoa(i)] = i
	}
	tracker := NewConnTracker(0)
	tracker.SetUserMap(users, "vless-in")
	for i := 1; i <= 100; i++ {
		conn := tracker.RoutedConnection(b.Context(), &testConn{}, testInboundContext(strconv.Itoa(i), "192.0.2.1"), nil, nil)
		b.Cleanup(func() { conn.Close() })
		tracker.users[i].upload.Add(1024)
	}
	b.ReportAllocs()
	for b.Loop() {
		tracker.GetUserTraffic()
	}
}

func BenchmarkConnectionChurn(b *testing.B) {
	tracker := NewConnTracker(0)
	tracker.SetUserMap(map[string]int{"user": 1}, "vless-in")
	meta := testInboundContext("user", "192.0.2.1")
	ctx := b.Context()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		base := &testConn{}
		for pb.Next() {
			tracker.RoutedConnection(ctx, base, meta, nil, nil).Close()
		}
	})
}
