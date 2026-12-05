package limiter

import (
	"github.com/cedar2025/xboard-node/internal/config"
	"golang.org/x/time/rate"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/model"
)

func TestSpeedTracker_UpdateBuckets(t *testing.T) {
	l := New()
	st := NewSpeedTracker(l)

	users := []model.UserSpec{
		{ID: 1, UUID: "u1", SpeedLimit: 3, DeviceLimit: 0},  // 3 Mbps
		{ID: 2, UUID: "u2", SpeedLimit: 0, DeviceLimit: 0},  // unlimited
		{ID: 3, UUID: "u3", SpeedLimit: 10, DeviceLimit: 2}, // 10 Mbps
	}
	l.UpdateUsers(users)
	st.UpdateBuckets()

	// User 1: 3 Mbps = 375000 bytes/sec
	b1 := st.GetLimiter("u1")
	if b1 == nil {
		t.Fatal("expected bucket for user 1")
	}
	expectedRate := float64(3 * 1000000 / 8)
	if float64(b1.Limit()) != expectedRate {
		t.Errorf("user 1 rate: got %v, want %v", float64(b1.Limit()), expectedRate)
	}
	// Burst should be max(bytesPerSec, 64KB) = max(375000, 65536) = 375000
	expectedBurst := 3 * 1000000 / 8
	if b1.Burst() != expectedBurst {
		t.Errorf("user 1 burst: got %v, want %v", b1.Burst(), expectedBurst)
	}

	// User 2: no speed limit, no bucket
	b2 := st.GetLimiter("u2")
	if b2 != nil {
		t.Fatal("expected no bucket for user 2")
	}

	// User 3: 10 Mbps = 1250000 bytes/sec
	b3 := st.GetLimiter("u3")
	if b3 == nil {
		t.Fatal("expected bucket for user 3")
	}
	expectedRate3 := float64(10 * 1000000 / 8)
	if float64(b3.Limit()) != expectedRate3 {
		t.Errorf("user 3 rate: got %v, want %v", float64(b3.Limit()), expectedRate3)
	}
	// Burst should be max(1250000, 64KB) = 1250000
	expectedBurst3 := 10 * 1000000 / 8
	if b3.Burst() != expectedBurst3 {
		t.Errorf("user 3 burst: got %v, want %v", b3.Burst(), expectedBurst3)
	}
}

func TestSpeedTracker_UpdateBuckets_PreservesExisting(t *testing.T) {
	l := New()
	st := NewSpeedTracker(l)

	users := []model.UserSpec{
		{ID: 1, UUID: "u1", SpeedLimit: 3, DeviceLimit: 0},
	}
	l.UpdateUsers(users)
	st.UpdateBuckets()

	b1 := st.GetLimiter("u1")
	if b1 == nil {
		t.Fatal("expected bucket for user 1")
	}

	// Update same user with different speed — should reuse same *rate.Limiter pointer
	users2 := []model.UserSpec{
		{ID: 1, UUID: "u1", SpeedLimit: 5, DeviceLimit: 0},
	}
	l.UpdateUsers(users2)
	st.UpdateBuckets()

	b1After := st.GetLimiter("u1")
	if b1After == nil {
		t.Fatal("expected bucket for user 1 after update")
	}
	if b1 != b1After {
		t.Error("expected same rate.Limiter instance to be reused")
	}

	// Rate should be updated
	expectedRate := float64(5 * 1000000 / 8)
	if float64(b1After.Limit()) != expectedRate {
		t.Errorf("user 1 updated rate: got %v, want %v", float64(b1After.Limit()), expectedRate)
	}
}

func TestSpeedTracker_UpdateBuckets_RemovesUsers(t *testing.T) {
	l := New()
	st := NewSpeedTracker(l)

	users := []model.UserSpec{
		{ID: 1, UUID: "u1", SpeedLimit: 3, DeviceLimit: 0},
		{ID: 2, UUID: "u2", SpeedLimit: 5, DeviceLimit: 0},
	}
	l.UpdateUsers(users)
	st.UpdateBuckets()

	if st.GetLimiter("u1") == nil || st.GetLimiter("u2") == nil {
		t.Fatal("expected buckets for both users")
	}

	// Remove user 2
	users2 := []model.UserSpec{
		{ID: 1, UUID: "u1", SpeedLimit: 3, DeviceLimit: 0},
	}
	l.UpdateUsers(users2)
	st.UpdateBuckets()

	if st.GetLimiter("u1") == nil {
		t.Fatal("expected bucket for user 1")
	}
	if st.GetLimiter("u2") != nil {
		t.Error("expected no bucket for removed user 2")
	}
}

// Regression: log callback must not run while UpdateBuckets holds t.mu.Lock,
// otherwise callbacks that call LimitedUserCount() self-deadlock on RWMutex.
func TestSpeedTracker_UpdateBuckets_LogCallbackMayCallLimitedUserCount(t *testing.T) {
	l := New()
	st := NewSpeedTracker(l)
	l.UpdateUsers([]model.UserSpec{{ID: 1, UUID: "u1", SpeedLimit: 1}})
	st.SetLogCallback(func(msg string) {
		_ = st.LimitedUserCount()
	})

	done := make(chan struct{})
	go func() {
		st.UpdateBuckets()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("deadlock: UpdateBuckets did not finish (log callback vs RWMutex)")
	}
}

func TestDynamicLimitsFollowUsersAndRestoreCurrentPlan(t *testing.T) {
	l := New()
	st := NewSpeedTracker(l)
	policy, err := (&config.DynamicLimitConfig{Enabled: true, WhiteUserIDs: []int{3}}).Policy()
	if err != nil {
		t.Fatal(err)
	}
	st.SetDynamicPolicy(policy)
	users := []model.UserSpec{{ID: 1, UUID: "a"}, {ID: 2, UUID: "b", SpeedLimit: 10}, {ID: 3, UUID: "c"}}
	l.UpdateUsers(users)
	st.UpdateBuckets()
	a := st.GetLimiter("a")
	if a == nil || a.Limit() != rate.Inf || st.GetLimiter("c") != nil {
		t.Fatal("initial or exempt limit")
	}
	now := time.Now()
	sample := func(sec int, up, down int64) {
		st.Observe(now.Add(time.Duration(sec)*time.Second), map[int][2]int64{1: {up, down}, 2: {up, down}, 3: {up, down}})
	}
	sample(0, 0, 0)
	sample(60, 375000000, 375000000)
	if a.Limit() != rate.Inf {
		t.Fatal("threshold equality should not trigger")
	}
	sample(120, 750000001, 750000000)
	hits := st.DynamicLimits(now.Add(120 * time.Second))
	if len(hits) != 1 || hits[1] != (DynamicLimitStatus{SpeedMbps: 30, TriggerMbps: 100, RemainingSeconds: 600}) {
		t.Fatalf("unexpected dynamic limits: %+v", hits)
	}
	if a.Limit() != 3750000 || st.GetLimiter("b").Limit() != 1250000 || st.GetLimiter("c") != nil {
		t.Fatal("effective cap or exemption")
	}
	users[0].SpeedLimit = 50
	l.UpdateUsers(users)
	st.UpdateBuckets()
	if st.GetLimiter("a") != a || a.Limit() != 3750000 {
		t.Fatal("hot update lost active limit")
	}
	sample(719, 0, 0)
	sample(720, 0, 0)
	if hits := st.DynamicLimits(now.Add(720 * time.Second)); hits == nil || len(hits) != 0 {
		t.Fatal("expiry must send an empty snapshot")
	}
	st.SetDynamicPolicy(nil)
	if st.DynamicLimits(now) != nil {
		t.Fatal("disabled policy still reporting")
	}
	if a.Limit() != 6250000 || st.LimitedUserCount() != 2 {
		t.Fatal("expiry didn't restore current plan")
	}
	users[0].UUID = "replacement"
	l.UpdateUsers(users)
	st.UpdateBuckets()
	if st.GetLimiter("a") != nil || st.GetLimiter("replacement") == a {
		t.Fatal("UUID rotation reused state")
	}
}

func TestDynamicLimitWindowResetAndSchedule(t *testing.T) {
	p, err := (&config.DynamicLimitConfig{Enabled: true, Duration: "20:00-24:00,00:00-02:00"}).Policy()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 1, 17, 55, 0, 0, time.UTC) // 01:55 Beijing
	l := New()
	st := NewSpeedTracker(l)
	st.SetDynamicPolicy(p)
	l.UpdateUsers([]model.UserSpec{{ID: 1, UUID: "a"}})
	st.UpdateBuckets()
	a := st.GetLimiter("a")
	observe := func(s int, up int64) { st.Observe(now.Add(time.Duration(s)*time.Second), map[int][2]int64{1: {up, 0}}) }
	observe(0, 600000000)
	observe(30, 1200000000)
	observe(60, 900000000)
	observe(90, 1300000000)
	if a.Limit() != rate.Inf {
		t.Fatal("counter reset did not reset observation")
	}
	st.Observe(now.Add(100*time.Second), nil)
	observe(110, 3000000000)
	observe(170, 4000000000)
	if hit := st.DynamicLimits(now.Add(170 * time.Second))[1]; hit.RemainingSeconds != 130 {
		t.Fatal("report must end at the schedule boundary", hit)
	}
	if !p.PeriodEnd(now.Add(-3 * time.Hour)).Equal(now.Add(5 * time.Minute)) {
		t.Fatal("adjacent windows should continue through midnight")
	}
	if a.Limit() == rate.Inf {
		t.Fatal("missing trigger")
	}
	observe(300, 4000000000)
	if a.Limit() != rate.Inf || st.HasLimits() {
		t.Fatal("end of scheduled period")
	}
	for _, c := range []config.DynamicLimitConfig{{Enabled: true, Duration: "22:00-02:00"}, {Enabled: true, Time: -2}, {Enabled: true, Speed: 100}, {Enabled: true, WhiteUserIDs: []int{-1}}} {
		if _, err := c.Policy(); err == nil {
			t.Fatal("invalid policy accepted", c)
		}
	}
}

func TestConcurrentDynamicSamplesAndUserRefresh(t *testing.T) {
	l := New()
	st := NewSpeedTracker(l)
	p, err := (&config.DynamicLimitConfig{Enabled: true}).Policy()
	if err != nil {
		t.Fatal(err)
	}
	st.SetDynamicPolicy(p)
	users := []model.UserSpec{{ID: 1, UUID: "one"}, {ID: 2, UUID: "two", SpeedLimit: 10}}
	l.UpdateUsers(users)
	st.UpdateBuckets()
	var wg sync.WaitGroup
	for worker := 0; worker < 12; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				bucket := st.GetLimiter("one")
				if bucket == nil {
					t.Error("lost limiter")
					return
				}
				bucket.AllowN(time.Now(), 256)
				if i%10 == 0 {
					st.DynamicLimits(time.Unix(int64(i)*60, 0))
				}
			}
		}()
	}
	for i := 0; i < 500; i++ {
		users[0].SpeedLimit = i % 101
		l.UpdateUsers(users)
		st.UpdateBuckets()
		st.Observe(time.Unix(int64(i)*60, 0), map[int][2]int64{1: {int64(i) * 900000000, 0}})
	}
	wg.Wait()
}
func BenchmarkObserveDynamic10000(b *testing.B) {
	l := New()
	st := NewSpeedTracker(l)
	p, _ := (&config.DynamicLimitConfig{Enabled: true}).Policy()
	st.SetDynamicPolicy(p)
	users := make([]model.UserSpec, 10000)
	sample := make(map[int][2]int64, 10000)
	for i := range users {
		users[i] = model.UserSpec{ID: i + 1, UUID: strconv.Itoa(i + 1)}
		sample[i+1] = [2]int64{1000, 2000}
	}
	l.UpdateUsers(users)
	st.UpdateBuckets()
	now := time.Now()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		st.Observe(now.Add(time.Duration(i)*10*time.Second), sample)
	}
}
