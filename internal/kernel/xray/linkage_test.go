package xray

import (
	"testing"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/model"
	ss2022 "github.com/xtls/xray-core/proxy/shadowsocks_2022"
)

func TestSS2022RuntimeAccountUsesTheColdStartKey(t *testing.T) {
	for _, cipher := range []string{"2022-blake3-aes-128-gcm", "2022-blake3-aes-256-gcm"} {
		spec := &model.NodeSpec{Protocol: "shadowsocks", Cipher: cipher}
		user := model.UserSpec{ID: 1, UUID: "1cd2508f-c2af-4cd0-919f-f28c7b4fb57b"}
		account, err := toMemoryUser("shadowsocks", spec, user)
		if err != nil {
			t.Fatal(err)
		}
		inbound := buildShadowsocks(M{}, spec, []model.UserSpec{user})
		password := inbound["settings"].(M)["clients"].([]M)[0]["password"]
		if account.Account.(*ss2022.MemoryAccount).Key != password {
			t.Fatalf("%s: hot account key differs from the cold-start key", cipher)
		}
	}
}

func TestRealityTargetAndDNSPanelRules(t *testing.T) {
	settings := buildRealitySettings(&model.NodeSpec{TLSSettings: map[string]any{"server_name": "example.test", "server_port": "8443"}})
	if settings["dest"] != "example.test:8443" {
		t.Fatalf("unexpected Reality target %v", settings["dest"])
	}
	route := model.RouteRule{Match: []string{"example.test"}, Action: "dns", ActionValue: "192.0.2.53"}
	if rules := compilePanelRouteRule(route); len(rules) != 0 {
		t.Fatal("DNS rule should not route client traffic to the block outbound")
	}
	servers := panelDNSServers([]model.RouteRule{route})
	if len(servers) != 1 || servers[0]["address"] != "192.0.2.53" {
		t.Fatalf("unexpected DNS upstreams: %v", servers)
	}
	cfg := buildConfig(config.KernelConfig{}, &model.NodeSpec{Protocol: "socks", Routes: []model.RouteRule{route}}, nil, kernel.TLSCert{})
	defaultExit, dnsExit := cfg["outbounds"].([]M)[0], cfg["outbounds"].([]M)[2]
	if defaultExit["tag"] != "direct" || defaultExit["settings"] != nil || dnsExit["settings"].(M)["domainStrategy"] != "ForceIP" {
		t.Fatalf("unexpected direct or DNS outbound: %v %v", defaultExit, dnsExit)
	}
	rules := cfg["routing"].(M)["rules"].([]M)
	if rules[0]["outboundTag"] != "block" || rules[1]["outboundTag"] != dnsExit["tag"] || rules[1]["domain"].([]string)[0] != "domain:example.test" {
		t.Fatalf("unexpected DNS rule priority or matcher: %v", rules)
	}
}
