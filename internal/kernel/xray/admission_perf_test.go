package xray

import (
	"strconv"
	"testing"
)

func TestHotDevicePolicy(t *testing.T) {
	d := newTestDispatcher()
	ids := map[string]int{"u": 1}
	d.UpdateLimits(ids, nil, nil)
	if d.checkDeviceLimit("u", "a", true) {
		t.Fatal("initial")
	}
	d.UpdateLimits(ids, map[string]int{"u": 1}, nil)
	if !d.checkDeviceLimit("u", "b", true) {
		t.Fatal("active device lost when enabling limit")
	}
	if d.checkDeviceLimit("u", "a", true) {
		t.Fatal("same address")
	}
	d.delConn("u", "a")
	if !d.checkDeviceLimit("u", "b", false) {
		t.Fatal("released too early")
	}
	d.UpdateLimits(ids, nil, nil)
	d.delConn("u", "a")
	if ip, _ := d.GetConnectionState(); len(ip) > 0 {
		t.Fatal("stale IP")
	}
}
func BenchmarkAdmission(b *testing.B) {
	for _, n := range []int{0, 32} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			d := newTestDispatcher()
			d.UpdateLimits(map[string]int{"u": 1}, map[string]int{"u": n}, nil)
			for i := 0; i < 32; i++ {
				d.checkDeviceLimit("u", strconv.Itoa(i), true)
			}
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					if !d.checkDeviceLimit("u", "z", true) {
						d.delConn("u", "z")
					}
				}
			})
		})
	}
}
