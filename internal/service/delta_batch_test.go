package service

import (
	"fmt"
	"github.com/cedar2025/xboard-node/internal/model"
	"testing"
)

func TestDeltaBatchLastWrite(t *testing.T) {
	k := &fakeKernel{running: true}
	s := newTestService(k)
	s.lastConfig = &model.NodeSpec{Protocol: "vless"}
	s.updateUserState([]model.UserSpec{{ID: 1, UUID: "base"}})
	k.onAddUsers = func(users []model.UserSpec) {
		if len(users) != 2 || users[0].UUID != "final" || users[1].ID != 3 {
			t.Fatalf("expected final entries only, received %d", len(users))
		}
	}
	s.applyUserDelta(t.Context(), "add", []model.UserSpec{{ID: 2, UUID: "obsolete"}, {ID: 3, UUID: "other"}, {ID: 2, UUID: "final"}})
	if len(s.lastUsers) != 3 || s.lastUsers[0].ID != 1 || s.lastUsers[1].UUID != "final" || k.addCalls != 1 {
		t.Fatal("inconsistent state or order")
	}
}
func BenchmarkDeltaBatch(b *testing.B) {
	k := &fakeKernel{running: true}
	s := newTestService(k)
	s.lastConfig = &model.NodeSpec{Protocol: "vless"}
	base := make([]model.UserSpec, 10000)
	for i := range base {
		base[i] = model.UserSpec{ID: i + 1, UUID: fmt.Sprint(i + 1)}
	}
	s.updateUserState(base)
	delta := append([]model.UserSpec(nil), base[9000:]...)
	b.ReportAllocs()
	for b.Loop() {
		s.applyUserDelta(b.Context(), "add", delta)
	}
}
func TestBatchRetryPoll(t *testing.T) {
	k := &fakeKernel{running: true, updateErr: fmt.Errorf("temporary failure"), startErr: fmt.Errorf("cannot start")}
	s := newTestService(k)
	s.lastConfig = &model.NodeSpec{Protocol: "vless"}
	src := &testUserETagSource{}
	s.source = src
	s.updateUserState([]model.UserSpec{{ID: 1, UUID: "base"}})
	next := []model.UserSpec{{ID: 2, UUID: "next"}}
	poll := func() {
		s.applyPullResult(t.Context(), pullResult{users: next, userRevision: s.userRevision, userHash: computeUserHash(next)})
	}
	poll()
	if src.resets != 1 || s.lastUsers[0].ID != 1 {
		t.Fatalf("retry not requested, resets=%d", src.resets)
	}
	k.updateErr = nil
	poll()
	if src.resets != 1 || s.lastUsers[0].ID != 2 {
		t.Fatal("retry not applied")
	}
}
