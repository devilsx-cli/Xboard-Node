package tracker

import "testing"

func deviceRoster() *snapshot {
	s := &snapshot{aliveIPs: make(map[int]map[string]bool)}
	for i := 1; i <= 10000; i++ {
		s.aliveIPs[i] = map[string]bool{"b": true, "a": true}
	}
	return s
}
func TestCompactReport(t *testing.T) {
	s := deviceRoster()
	if a := testing.AllocsPerRun(3, s.prepareDevices); a > 500 {
		t.Fatalf("per-user report allocations: %v", a)
	}
	for i := 1; i <= 10000; i++ {
		v := s.devices[i]
		if len(v) != 2 || v[0] != "a" || v[1] != "b" || cap(v) != 2 {
			t.Fatal("unordered or overlapping slice capacity")
		}
	}
}
func BenchmarkDeviceReport(b *testing.B) {
	s := deviceRoster()
	b.ReportAllocs()
	for b.Loop() {
		s.prepareDevices()
	}
}
