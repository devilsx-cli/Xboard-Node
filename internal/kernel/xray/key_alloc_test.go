package xray

import (
	"encoding/base64"
	"strings"
	"testing"
)

var keySink string

func TestKeyAlloc(t *testing.T) {
	for _, size := range []int{16, 32} {
		for _, id := range []string{"short", strings.Repeat("x", 36)} {
			raw := make([]byte, size)
			copy(raw, id)
			if ss2022UserKey(id, size) != base64.StdEncoding.EncodeToString(raw) {
				t.Fatal("key mismatch")
			}
			if n := testing.AllocsPerRun(100, func() { keySink = ss2022UserKey(id, size) }); n > 1 {
				t.Errorf("%d bytes: %.0f allocations", size, n)
			}
		}
	}
}
func BenchmarkKey2022(b *testing.B) {
	for b.Loop() {
		keySink = ss2022UserKey("10000000-aaaa-4444-8888-000000000000", 32)
	}
}
