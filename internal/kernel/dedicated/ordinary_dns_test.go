package dedicated

import (
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	cfg "github.com/cedar2025/xboard-node/internal/config"
)

const ordinaryDNSFixture = `{"dns":{"servers":[{"tag":"base","address":"127.0.0.1"},{"tag":"split","address":"https://resolver.test/dns-query","address_resolver":"base"}],"rules":[{"domain_suffix":["demo.test"],"server":"split"}],"strategy":"prefer_ipv4"}}`

func ordinaryConfig(t *testing.T) *cfg.Config {
	t.Helper()
	c := &cfg.Config{Panel: cfg.PanelConfig{URL: "https://panel.test/tenant", NodeID: 1, Token: "fixture", NodeType: "anytls"}}
	c.Kernel.Type = "singbox"
	c.Kernel.ConfigDir = t.TempDir()
	return c
}

func TestOrdinaryDNSOnly(t *testing.T) {
	c := ordinaryConfig(t)
	before := OrdinaryFront(c)
	if before == nil {
		t.Fatal("control denied")
	}
	c.Kernel.CustomConfig = filepath.Join(c.Kernel.ConfigDir, "dns.json")
	if err := os.WriteFile(c.Kernel.CustomConfig, []byte(ordinaryDNSFixture), 0600); err != nil {
		t.Fatal(err)
	}
	if m := OrdinaryFront(c); m == nil || m.dir != before.dir {
		t.Fatal("DNS-only file suppressed ordinary consent or changed identity")
	}
}

func TestOrdinaryDNSRejectsNonSubset(t *testing.T) {
	c := ordinaryConfig(t)
	path := filepath.Join(c.Kernel.ConfigDir, "custom.json")
	c.Kernel.CustomConfig = path
	change := func(a, b string) string { return strings.Replace(ordinaryDNSFixture, a, b, 1) }
	cases := map[string]string{
		"empty":           "",
		"trailing":        ordinaryDNSFixture + ` {}`,
		"yaml":            "dns: {}",
		"truncated":       ordinaryDNSFixture[:50],
		"oversize":        ordinaryDNSFixture + strings.Repeat(" ", 65536),
		"badUTF8":         change("base", "\xff"),
		"case":            change("dns", "DNS"),
		"nonASCIIKey":     change("servers", `\u017fervers`),
		"duplicateRoot":   change(`"dns":`, `"dns":{},"dns":`),
		"duplicateDNS":    change(`"rules":`, `"rules":[],"rules":`),
		"duplicateServer": change(`"address":`, `"\u0061ddress":"local","address":`),
		"duplicateRule":   change(`"server":`, `"server":"base","server":`),
		"unknown":         change(`"dns":`, `"unknown":false,"dns":`),
		"detour":          change(`"tag":`, `"detour":"direct","tag":`),
		"unknownDNS":      change(`"strategy":`, `"fakeip":{},"strategy":`),
		"action":          change(`"server":`, `"action":"route","server":`),
		"numeric":         change(`"base"`, `1`),
		"null":            change(`"address_resolver":"base"`, `"address_resolver":null`),
		"badStrategy":     change("prefer_ipv4", "ipv4"),
		"emptySuffix":     change(`["demo.test"]`, `[]`),
		"badSuffix":       change("demo.test", "..test"),
		"emptyTag":        change(`"base"`, `""`),
		"duplicateTag":    change(`"split"`, `"base"`),
		"unknownTag":      change(`"server":"split"`, `"server":"x"`),
		"reservedTag":     change(`"split"`, `"xboard-dns-local"`),
		"cycle":           change(`"address_resolver":"base"`, `"address_resolver":"split"`),
		"unknownResolver": change(`"address_resolver":"base"`, `"address_resolver":"missing"`),
		"noResolver":      change(`,"address_resolver":"base"`, ``),
		"badAddress":      change("127.0.0.1", "fakeip"),
		"missingScheme":   change("https://resolver.test/dns-query", "//resolver.test"),
		"badPort":         change("resolver.test", "resolver.test:70000"),
		"userInfo":        change("resolver.test", "user@resolver.test"),
		"query":           change("dns-query", "dns-query?x"),
	}
	for _, key := range []string{"route", "experimental", "outbounds", "inbounds", "endpoints", "services"} {
		cases[key] = change(`"dns":`, `"`+key+`":{},"dns":`)
	}
	for name, data := range cases {
		t.Run(name, func(t *testing.T) {
			if err := os.WriteFile(path, []byte(data), 0600); err != nil {
				t.Fatal(err)
			}
			if OrdinaryFront(c) != nil {
				t.Fatal("accepted non-subset")
			}
		})
	}
}

func TestOrdinaryDNSFileAndScope(t *testing.T) {
	c := ordinaryConfig(t)
	dir := c.Kernel.ConfigDir
	path := filepath.Join(dir, "dns.json")
	c.Kernel.CustomConfig = path
	reject := func(name string) {
		t.Helper()
		if OrdinaryFront(c) != nil {
			t.Fatalf("accepted %s", name)
		}
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	reject("missing")
	must(os.WriteFile(path, []byte(ordinaryDNSFixture), 0644))
	for _, bad := range []string{dir, "relative.json", filepath.Join(dir, "symlink"), filepath.Join(dir, "pipe")} {
		switch filepath.Base(bad) {
		case "symlink":
			must(os.Symlink(path, bad))
		case "pipe":
			must(syscall.Mkfifo(bad, 0600))
		}
		c.Kernel.CustomConfig = bad
		reject("nonregular or relative path")
	}
	c.Kernel.CustomConfig = path
	must(os.Chmod(path, 0666))
	reject("writable by others")
	must(os.Chmod(path, 0644))
	if OrdinaryFront(c) == nil {
		t.Fatal("read-only for others should be allowed")
	}
	for name, modify := range map[string]func(*cfg.Config){
		"machine":     func(x *cfg.Config) { x.Panel.MachineID = 2 },
		"offline":     func(x *cfg.Config) { x.Offline = &cfg.OfflineConfig{} },
		"xray":        func(x *cfg.Config) { x.Kernel.Type = "xray" },
		"route":       func(x *cfg.Config) { x.Kernel.CustomRoute = []map[string]any{{}} },
		"outbound":    func(x *cfg.Config) { x.Kernel.CustomOutbound = []map[string]any{{}} },
		"unsupported": func(x *cfg.Config) { x.Panel.NodeType = "vmess" },
	} {
		x := *c
		modify(&x)
		if OrdinaryFront(&x) != nil {
			t.Errorf("accepted %s", name)
		}
	}
	for _, key := range []string{"XBOARD_SHARED_FRONT_FILE", "XBOARD_INDEPENDENT_FRONT_FILE", "XBOARD_DEDICATED_FILE", "XBOARD_DEDICATED_SS_FILE"} {
		t.Run(key, func(t *testing.T) {
			t.Setenv(key, "fixture")
			if OrdinaryFront(c) != nil {
				t.Fatal("accepted legacy mode")
			}
		})
	}
	must(os.Link(path, filepath.Join(dir, "another")))
	reject("hard link")
}

func TestOrdinaryDNSScopeIdentity(t *testing.T) {
	c := ordinaryConfig(t)
	c.Kernel.CustomConfig = filepath.Join(c.Kernel.ConfigDir, "dns.json")
	if err := os.WriteFile(c.Kernel.CustomConfig, []byte(ordinaryDNSFixture), 0600); err != nil {
		t.Fatal(err)
	}
	dirs := map[string]bool{}
	for _, v := range []struct {
		url  string
		code int
	}{{"https://panel.test:8443/nc", 1}, {"https://panel.test:8443/ack", 1}, {"https://panel.test:9443/nc", 1}, {"https://panel.test:8443/nc", 11}} {
		c.Panel.URL = v.url
		c.Panel.NodeID = v.code
		m := OrdinaryFront(c)
		if m == nil || dirs[m.dir] {
			t.Fatal("missing or shared directory")
		}
		dirs[m.dir] = true
		c.Panel.URL += "/"
		if next := OrdinaryFront(c); next == nil || m.dir != next.dir {
			t.Fatal("trailing slash changed scope")
		}
	}
}
