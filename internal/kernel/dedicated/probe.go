package dedicated

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"sync"
	"time"

	M "github.com/sagernet/sing/common/metadata"
)

const echoHost = "api.ipify.org"

var (
	probeSlots      = make(chan struct{}, 4)
	proxyAuthFailed = errors.New("proxy authentication refused")
	blockedAddress  = errors.New("blocked address")
)

// One worker per authenticated supervisor. Never stall a role refresh or use
// a cached business binding, an offline grant, or the machine's service token.
type healthWorker struct {
	running chan struct{}
	wg      sync.WaitGroup
}

func (w *healthWorker) offer(ctx context.Context, m *Machine, d decision, key string) {
	if !d.ProbePending || ctx.Err() != nil || !strings.HasPrefix(m.base, "https://") {
		return
	}
	select {
	case w.running <- struct{}{}:
	default:
		return
	}
	select {
	case probeSlots <- struct{}{}:
	default:
		<-w.running
		return
	}
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		defer func() { <-probeSlots; <-w.running }()
		m.checkInventory(ctx, d, key)
	}()
}

type healthLease struct {
	Version int    `json:"version"`
	Nonce   string `json:"nonce"`
	Lease   string `json:"lease"`
	Expires int64  `json:"expires"`
	Profile struct {
		Protocol string `json:"protocol"`
		Host     string `json:"host"`
		Port     int    `json:"port"`
		Username string `json:"username"`
		Password string `json:"password"`
	} `json:"profile"`
}

func (m *Machine) checkInventory(ctx context.Context, d decision, key string) {
	ctx, cancel := context.WithTimeout(ctx, 13*time.Second)
	defer cancel()
	id := m.node
	if m.ordinary {
		id = d.front
	}
	body := map[string]any{"version": 1, "node_id": id, "gateway_id": d.Gateway, "grant": d.Grant, "op": "pull", "nonce": d.Nonce}
	var job healthLease
	if m.post(ctx, "probe", key, body, &job) != nil || job.Version != 1 || job.Nonce != d.Nonce || !hexID(job.Lease, 32) {
		return
	}
	start := time.Now()
	limit := time.Unix(job.Expires, 0)
	if !limit.After(start) || limit.Sub(start) > 20*time.Second {
		return
	}
	p := job.Profile
	b := binding{Protocol: p.Protocol, Host: p.Host, Port: p.Port, Username: p.Username, Password: p.Password}
	deadline := start.Add(7 * time.Second)
	if last := limit.Add(-time.Second); last.Before(deadline) {
		deadline = last
	}
	if !deadline.After(start) {
		return
	}
	attempt, stop := context.WithDeadline(ctx, deadline)
	ip, err := checkExit(attempt, b)
	stop()
	if ctx.Err() != nil || !time.Now().Before(limit) {
		return
	}
	status := "failed"
	var observed *string
	var ne net.Error
	switch {
	case !time.Now().Before(deadline) || (errors.As(err, &ne) && ne.Timeout()):
		status = "timeout"
	case err == nil:
		status = "ok"
		observed = &ip
	case err == blockedAddress:
		status = "blocked"
	case err == proxyAuthFailed:
		status = "auth"
	}
	delete(body, "nonce")
	body["op"], body["lease"] = "finish", job.Lease
	body["status"], body["elapsed_ms"], body["observed_ip"] = status, time.Since(start).Milliseconds(), observed
	var ack struct {
		Version int `json:"version"`
	}
	_ = m.post(ctx, "probe", key, body, &ack) // best effort: never retry an uncertain receipt
}

// IsGlobalUnicast alone includes private, documentation, transition and shared
// networks. Reject special-use addresses and cloud platform endpoints as well.
var excludedRanges = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"), netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("168.63.129.16/32"), netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"), netip.MustParsePrefix("192.88.99.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"), netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"), netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("2001::/23"), netip.MustParsePrefix("2001:db8::/32"),
	netip.MustParsePrefix("2002::/16"), netip.MustParsePrefix("3fff::/20"),
}

func checkPublic(a netip.Addr) bool {
	if !a.IsGlobalUnicast() || a.IsPrivate() || a.Zone() != "" || a.Is4In6() || (a.Is6() && a.As16()[0]&0xe0 != 0x20) {
		return false
	}
	for _, p := range excludedRanges {
		if p.Contains(a) {
			return false
		}
	}
	return true
}

// Resolve once. Reject ALL answers if any one is unsafe. Neither the TCP dial
// nor the proxy handshake gets a hostname that it could resolve a second time.
func pinnedPublic(ctx context.Context, host string) (netip.Addr, error) {
	if ip, err := netip.ParseAddr(host); err == nil {
		if checkPublic(ip) {
			return ip, nil
		}
		return netip.Addr{}, blockedAddress
	}
	host = strings.TrimSuffix(host, ".")
	if !validHost(host) || !strings.Contains(host, ".") {
		return netip.Addr{}, blockedAddress
	}
	ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host+".")
	if err != nil {
		return netip.Addr{}, err
	}
	var selected netip.Addr
	for _, ip := range ips {
		ip = ip.Unmap()
		if !checkPublic(ip) {
			return netip.Addr{}, blockedAddress
		}
		if !selected.IsValid() || (!selected.Is4() && ip.Is4()) {
			selected = ip
		}
	}
	if !selected.IsValid() {
		return selected, blockedAddress
	}
	return selected, nil
}

type tunnelReader struct {
	net.Conn
	source io.Reader
}

func (r tunnelReader) Read(p []byte) (int, error) { return r.source.Read(p) }

// The only TCP dial is to the selected inventory proxy. The target is fixed;
// TLS and HTTP run on that very tunnel. There is no redirect handler, direct
// transport, environment proxy, connection pool, or user-supplied target.
func checkExit(ctx context.Context, b binding) (string, error) {
	deadline, ok := ctx.Deadline()
	if !ok || (b.Protocol != "http" && b.Protocol != "socks") || b.Port < 1 || b.Port > 65535 || (b.Username == "") != (b.Password == "") || len(b.Username) > 255 || len(b.Password) > 255 || strings.Contains(b.Username, ":") || strings.ContainsAny(b.Username+b.Password, "\r\n\x00") {
		return "", blockedAddress
	}
	proxy, err := pinnedPublic(ctx, b.Host)
	if err != nil {
		return "", err
	}
	dst, err := pinnedPublic(ctx, echoHost)
	if err != nil {
		return "", err
	}
	c, err := (&net.Dialer{}).DialContext(ctx, "tcp", netip.AddrPortFrom(proxy, uint16(b.Port)).String())
	if err != nil {
		return "", err
	}
	defer c.Close()
	stop := context.AfterFunc(ctx, func() { c.Close() })
	defer stop()
	if c.SetDeadline(deadline) != nil {
		return "", rejected
	}
	reader, err := handshake(c, b, M.Socksaddr{Addr: dst, Port: 443})
	if err != nil {
		return "", err
	}
	secure := tls.Client(tunnelReader{c, reader}, &tls.Config{ServerName: echoHost, MinVersion: tls.VersionTLS12})
	if err = secure.HandshakeContext(ctx); err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, "GET", "https://"+echoHost+"/", nil)
	if err != nil {
		return "", err
	}
	req.Close = true
	req.Header.Set("Accept", "text/plain")
	if err = req.Write(secure); err != nil {
		return "", err
	}
	limited := &io.LimitedReader{R: secure, N: 16384}
	resp, err := http.ReadResponse(bufio.NewReader(limited), req)
	if err != nil || resp.StatusCode != 200 || resp.ContentLength > 64 || resp.Header.Get("Content-Encoding") != "" {
		return "", rejected
	}
	payload, err := io.ReadAll(io.LimitReader(resp.Body, 65))
	if err != nil || limited.N == 0 || len(payload) > 64 {
		return "", rejected
	}
	ip, err := netip.ParseAddr(strings.TrimSpace(string(payload)))
	if err != nil || !checkPublic(ip) {
		return "", rejected
	}
	return ip.String(), nil
}
