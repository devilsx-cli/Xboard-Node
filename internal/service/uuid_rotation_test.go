package service

import (
	"context"
	"testing"

	"github.com/cedar2025/xboard-node/internal/model"
)

func TestApplyUserDeltaRotatesTheOnlyUserInOneKernelUpdate(t *testing.T) {
	k := &fakeKernel{running: true}
	s := newTestService(k)
	s.lastConfig = &model.NodeSpec{Protocol: "vless"}
	s.updateUserState([]model.UserSpec{{ID: 1, UUID: "old"}})
	rotated := model.UserSpec{ID: 1, UUID: "new"}

	s.applyUserDelta(context.Background(), "add", []model.UserSpec{rotated})

	if k.addCalls != 0 || k.removeCalls != 0 || k.updateCalls != 1 {
		t.Fatalf("expected a single replacement update, got add=%d remove=%d update=%d", k.addCalls, k.removeCalls, k.updateCalls)
	}
	if len(s.lastUsers) != 1 || s.lastUsers[0] != rotated {
		t.Fatalf("rotation did not update applied user state: %+v", s.lastUsers)
	}
}
