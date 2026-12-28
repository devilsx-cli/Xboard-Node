package singbox

import (
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/google/uuid"
	sm "github.com/sagernet/sing/common/metadata"
	"net"
	"testing"
	"time"
)

func TestNoVisionDedicatedAdvertisement(t *testing.T) {
	s := SingBox{shared: &sharedFront{sharedConfig: &sharedConfig{GatewayPort: 8888}}}
	n := &model.NodeSpec{ServerPort: 8443, Protocol: "vless", TLS: 2, TLSSettings: map[string]any{}, Network: "tcp"}
	if !s.SharedFrontEnabled(n) {
		t.Fatal("ordinary Reality pairing lost")
	}
	n.Flow = "xtls-rprx-vision"
	if s.SharedFrontEnabled(n) {
		t.Fatal("advertises unsafe dedicated Vision")
	}
}
func TestNoSharedChargeOnPrincipalSwitch(t *testing.T) {
	id := uuid.New()
	name := uuid.NewString()
	tr := NewConnTracker(1)
	tr.SetUserMap(map[string]int{name: 102}, "vless-in")
	accessed := false
	tr.SetDeviceLimitFunc(func(string) (int, bool) { accessed = true; return 0, false })
	// The front resolved 101, but ordinary account changed just before registration.
	f := &sharedFront{tracker: tr, trackerMap: map[string]int{name: 101}, active: map[uuid.UUID]*sharedLease{id: {ctx: t.Context(), until: time.Now().Add(time.Minute)}}, assigned: map[uuid.UUID]int{routeKey(id): 7}, owners: map[int]int{7: 101}}
	a, b := net.Pipe()
	defer b.Close()
	s := dedicatedStream{front: f, lease: t.Context(), id: id}
	s.NewConnectionEx(t.Context(), a, sm.ParseSocksaddr("127.0.0.1:9000"), sm.ParseSocksaddr("example.test:80"), nil)
	if accessed {
		t.Fatal("another ordinary principal reached device/account gate")
	}
}
