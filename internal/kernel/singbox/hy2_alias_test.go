package singbox

import (
	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/model"
	"reflect"
	"testing"
)

func TestExplicitHysteria2(t *testing.T) {
	users := []model.UserSpec{{ID: 1, UUID: "fixture"}}
	n := model.NodeSpec{Protocol: "hysteria2", ServerPort: 443}
	got := buildInbound(&n, users, kernel.TLSCert{})
	if got["type"] != "hysteria2" || got["tag"] != "hysteria2-in" {
		t.Fatal("missing explicit hy2 inbound")
	}
	n.Protocol = "hysteria"
	n.Version = 2
	want := buildInbound(&n, users, kernel.TLSCert{})
	want["tag"] = "hysteria2-in"
	if !reflect.DeepEqual(got, want) {
		t.Fatal("different HY2 configuration")
	}
	n.Version = 1
	if buildInbound(&n, users, kernel.TLSCert{})["type"] != "hysteria" {
		t.Fatal("changed v1")
	}
}
