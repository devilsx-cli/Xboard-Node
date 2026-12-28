package singbox

import (
	"strconv"
	"testing"
)

func TestIdleRoster(t *testing.T) {
	tr := NewConnTracker(0)
	tr.SetUserMap(map[string]int{"a": 1, "b": 2}, "vless-in")
	for _, u := range tr.users {
		if u.ips != nil {
			t.Fatal("idle user already allocated IP state")
		}
	}
	u := tr.users[1]
	const ip = "192.0.2.5"
	u.addConn(ip)
	u.addConn(ip)
	u.removeConn(ip)
	_, alive, count := tr.GetUserTraffic()
	if count != 1 || len(alive) != 1 || !alive[1][ip] {
		t.Fatal("shared IP lost")
	}
	u.upload.Add(123)
	u.removeConn(ip)
	traffic, alive, count := tr.GetUserTraffic()
	if count != 0 || len(alive) != 0 || traffic[1][0] != 123 {
		t.Fatal("bad final report")
	}
}
func BenchmarkIdleRoster(b *testing.B) {
	users := make(map[string]int, 10000)
	for i := 1; i <= 10000; i++ {
		users[strconv.Itoa(i)] = i
	}
	b.ReportAllocs()
	for b.Loop() {
		tr := NewConnTracker(0)
		tr.SetUserMap(users, "vless-in")
	}
}
