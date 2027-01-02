package dedicated

import (
	"bytes"
	"io"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"

	"github.com/cedar2025/xboard-node/internal/kernel/dedicated/syncapi"
)

// Only the legacy JSON DNS shape used by ordinary sing-box nodes. Never
// infer eligibility from the permissive YAML/JSON custom-config merger.
type ordinaryDNS struct {
	Servers []struct {
		Tag      string  `json:"tag"`
		Address  string  `json:"address"`
		Resolver *string `json:"address_resolver,omitempty"`
	} `json:"servers"`
	Rules []struct {
		Suffix []string `json:"domain_suffix"`
		Server string   `json:"server"`
	} `json:"rules"`
	Strategy string `json:"strategy"`
}

func readOrdinaryDNS(path string) *ordinaryDNS {
	const limit = 64 << 10
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return nil
	}
	if real, err := filepath.EvalSymlinks(path); err != nil || real != path {
		return nil
	}
	before, err := os.Lstat(path)
	if err != nil || !before.Mode().IsRegular() || !owned(before, 0022) || before.Size() <= 0 || before.Size() > limit {
		return nil
	}
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil || !os.SameFile(before, st) || !owned(st, 0022) {
		return nil
	}
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil || int64(len(data)) != before.Size() {
		return nil
	}
	// encoding/json also folds non-ASCII letters onto struct field names.
	// All tokens in this narrow schema are ASCII; allow escaped slashes in
	// DoH URLs, but not Unicode escapes or alternate spellings of keys.
	if bytes.Contains(data, []byte(`\u`)) || bytes.IndexFunc(data, func(r rune) bool { return r > 127 }) >= 0 {
		return nil
	}
	var file struct {
		DNS ordinaryDNS `json:"dns"`
	}
	if syncapi.StrictJSON(data, &file) != nil || !file.DNS.valid() {
		return nil
	}
	return &file.DNS
}

var dnsTag = regexp.MustCompile(`^[a-zA-Z0-9_-][a-zA-Z0-9_.-]{0,63}$`)

func dnsAddress(address string, resolved bool) bool {
	if address == "local" {
		return !resolved
	}
	if ip, err := netip.ParseAddr(address); err == nil {
		return !resolved && ip.Zone() == "" && validHost(address)
	}
	u, err := url.Parse(address)
	if err != nil || u.User != nil || u.Host == "" || strings.ContainsAny(address, "?#%") || strings.HasSuffix(u.Host, ":") {
		return false
	}
	switch u.Scheme {
	case "https":
		if u.Path != "" && u.Path != "/dns-query" {
			return false
		}
	case "udp", "tcp", "tls":
		if u.Path != "" {
			return false
		}
	default:
		return false
	}
	if p := u.Port(); p != "" {
		if v, err := strconv.ParseUint(p, 10, 16); err != nil || v == 0 {
			return false
		}
	}
	host := u.Hostname()
	if _, err := netip.ParseAddr(host); err == nil {
		return !resolved && validHost(host)
	}
	return resolved && strings.Contains(host, ".") && validHost(host)
}

func (d *ordinaryDNS) valid() bool {
	switch d.Strategy {
	case "ipv4_only", "ipv6_only", "prefer_ipv4", "prefer_ipv6":
	default:
		return false
	}
	if len(d.Servers) == 0 || len(d.Rules) == 0 {
		return false
	}
	bootstrap := make(map[string]bool)
	for _, s := range d.Servers {
		if _, dup := bootstrap[s.Tag]; dup || !dnsTag.MatchString(s.Tag) || strings.HasPrefix(s.Tag, "xboard-dns-") || !dnsAddress(s.Address, s.Resolver != nil) {
			return false
		}
		bootstrap[s.Tag] = s.Resolver == nil
	}
	for _, s := range d.Servers {
		if s.Resolver != nil && !bootstrap[*s.Resolver] {
			return false
		}
	}
	for _, r := range d.Rules {
		if _, ok := bootstrap[r.Server]; !ok || len(r.Suffix) == 0 {
			return false
		}
		for _, suffix := range r.Suffix {
			if !validHost(strings.TrimPrefix(suffix, ".")) {
				return false
			}
		}
	}
	return true
}

// OrdinaryDNS returns a fresh DNS object per build. Panel DNS merging appends
// servers; it must never modify the authorized snapshot or reopen its path.
func (m *Machine) OrdinaryDNS() map[string]any {
	if m == nil || m.dns == nil {
		return nil
	}
	servers := make([]map[string]any, 0, len(m.dns.Servers))
	for _, s := range m.dns.Servers {
		server := map[string]any{"tag": s.Tag, "address": s.Address}
		if s.Resolver != nil {
			server["address_resolver"] = *s.Resolver
		}
		servers = append(servers, server)
	}
	return map[string]any{"servers": servers, "rules": m.dns.Rules, "strategy": m.dns.Strategy}
}
