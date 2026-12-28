package limiter

import (
	"github.com/cedar2025/xboard-node/internal/model"
	"strconv"
	"testing"
)

func rosterPerf() *SpeedTracker {
	l := New()
	st := NewSpeedTracker(l)
	st.EnablePanelUpdates()
	users := make([]model.UserSpec, 10000)
	for i := range users {
		users[i] = model.UserSpec{ID: i + 1, UUID: strconv.Itoa(i + 1), SpeedLimit: 5}
	}
	l.UpdateUsers(users)
	st.UpdateBuckets()
	return st
}
func TestIndexReuse(t *testing.T) {
	st := rosterPerf()
	old := st.GetLimiter("1")
	if a := testing.AllocsPerRun(5, st.UpdateBuckets); a > 50 {
		t.Fatalf("allocations rebuilding unchanged buckets: %v", a)
	}
	st.limiter.UpdateUsers([]model.UserSpec{{ID: 1, UUID: "1", SpeedLimit: 9}})
	st.UpdateBuckets()
	if old == nil || old != st.GetLimiter("1") || st.GetLimiter("2") != nil || st.LimitedUserCount() != 1 {
		t.Fatal("lost live limiter or stale mapping")
	}
}
func BenchmarkBucketIndex(b *testing.B) {
	st := rosterPerf()
	b.ReportAllocs()
	for b.Loop() {
		st.UpdateBuckets()
	}
}
