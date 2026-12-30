package dedicated

import (
	"bufio"
	"context"
	"encoding/base64"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"

	"github.com/sagernet/sing-box/common/dialer"
	"github.com/sagernet/sing-box/option"
	M "github.com/sagernet/sing/common/metadata"
	"github.com/sagernet/sing/common/varbin"
	"github.com/sagernet/sing/protocol/socks/socks5"
	X "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/transport/internet"
)

// The only socket dial in the data path takes the fixed authority's proxy,
// never the client's destination. No global dialer, generic route or fallback.
func (r *Runtime) dialExit(ctx context.Context, b binding) (net.Conn, error) {
	ip, err := netip.ParseAddr(b.Host)
	if err != nil || ip.Zone() != "" || !ip.IsValid() || ip.IsUnspecified() || ip.IsMulticast() {
		return nil, rejected
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	switch r.core {
	case "singbox":
		d, e := dialer.NewDefault(ctx, option.DialerOptions{})
		if e != nil {
			return nil, rejected
		}
		return d.DialContext(ctx, "tcp", M.Socksaddr{Addr: ip, Port: uint16(b.Port)})
	case "xray":
		d := new(internet.DefaultSystemDialer)
		return d.Dial(ctx, nil, X.TCPDestination(X.IPAddress(ip.AsSlice()), X.Port(b.Port)), nil)
	}
	return nil, rejected
}
func targetAllowed(d M.Socksaddr) bool {
	if !d.IsValid() || d.Port == 0 || !validHost(d.AddrString()) {
		return false
	}
	switch strings.ToLower(strings.TrimSuffix(d.Fqdn, ".")) {
	case "v1.mux.cool", "v1.rvs.cool", "sp.mux.sing-box.arpa", "sp.packet-addr.v2fly.arpa", "sp.udp-over-tcp.arpa", "sp.v2.udp-over-tcp.arpa":
		return false
	}
	return true
}

// Never accept a SOCKS authentication method not offered by this account.
func handshake(c net.Conn, b binding, dst M.Socksaddr) (io.Reader, error) {
	switch b.Protocol {
	case "http":
		req := http.Request{Method: http.MethodConnect, Host: dst.String(), URL: &url.URL{Host: dst.String()}, Header: make(http.Header)}
		if b.Username != "" {
			req.Header.Set("Proxy-Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte(b.Username+":"+b.Password)))
		}
		if req.Write(c) != nil {
			return nil, rejected
		}
		limited := &io.LimitedReader{R: c, N: 32768}
		reader := bufio.NewReader(limited)
		resp, e := http.ReadResponse(reader, &req)
		if e == nil && resp.StatusCode == http.StatusProxyAuthRequired {
			return nil, proxyAuthFailed
		}
		if e != nil || resp.StatusCode != http.StatusOK || limited.N == 0 {
			return nil, rejected
		}
		return io.MultiReader(io.LimitReader(reader, int64(reader.Buffered())), c), nil
	case "socks":
		method := byte(socks5.AuthTypeNotRequired)
		if b.Username != "" {
			method = socks5.AuthTypeUsernamePassword
		}
		if socks5.WriteAuthRequest(c, socks5.AuthRequest{Methods: []byte{method}}) != nil {
			return nil, rejected
		}
		reader := varbin.StubReader(c)
		auth, e := socks5.ReadAuthResponse(reader)
		if e == nil && auth.Method == 0xff {
			return nil, proxyAuthFailed
		}
		if e != nil || auth.Method != method {
			return nil, rejected
		}
		if method == socks5.AuthTypeUsernamePassword {
			if socks5.WriteUsernamePasswordAuthRequest(c, socks5.UsernamePasswordAuthRequest{Username: b.Username, Password: b.Password}) != nil {
				return nil, rejected
			}
			a, e := socks5.ReadUsernamePasswordAuthResponse(reader)
			if e == nil && a.Status != socks5.UsernamePasswordStatusSuccess {
				return nil, proxyAuthFailed
			}
			if e != nil {
				return nil, rejected
			}
		}
		if socks5.WriteRequest(c, socks5.Request{Command: socks5.CommandConnect, Destination: dst}) != nil {
			return nil, rejected
		}
		reply, e := socks5.ReadResponse(reader)
		if e != nil || reply.ReplyCode != socks5.ReplyCodeSuccess {
			return nil, rejected
		}
		return c, nil
	}
	return nil, rejected
}

// The lease is tied to the exact authenticated slot, never a UID. A shared
// stream must also match its front's binding, owner and credential exactly.
func (r *Runtime) serve(parent context.Context, expected *slot, id string, bid, uid int, client net.Conn, dst M.Socksaddr, main MainMeter) error {
	if parent.Err() != nil || !targetAllowed(dst) {
		return rejected
	}
	r.mu.RLock()
	h := r.ids[id]
	if (r.c.frontID == 0 && r.active.Load() == nil) || (r.c.frontID != 0 && main == nil) || !h.live() || expected != nil && expected != h || h.b.BindingID != bid || h.b.UserID != uid {
		r.mu.RUnlock()
		return rejected
	}
	h.workers.Add(1)
	r.mu.RUnlock()
	defer h.workers.Done()
	ctx, cancel := context.WithCancel(h.ctx)
	defer cancel()
	stop := context.AfterFunc(parent, cancel)
	defer stop()
	client.SetReadDeadline(time.Time{})
	interrupt := context.AfterFunc(ctx, func() { client.SetDeadline(time.Now()) })
	defer interrupt()
	if !h.b.meter.available(ctx) || !h.live() || ctx.Err() != nil {
		return rejected
	}
	proxy, e := r.dialExit(ctx, h.b)
	if e != nil {
		return rejected
	}
	defer proxy.Close()
	closeExit := context.AfterFunc(ctx, func() { proxy.Close() })
	defer closeExit()
	if proxy.SetDeadline(time.Now().Add(4*time.Second)) != nil || !h.live() || ctx.Err() != nil {
		return rejected
	}
	reader, e := handshake(proxy, h.b, dst)
	if e != nil || proxy.SetDeadline(time.Time{}) != nil {
		return rejected
	}
	// Avoid io.Copy fast paths: every delivered block must pass durable charge.
	move := func(to io.Writer, from io.Reader, down bool) {
		defer cancel()
		var buf [8192]byte
		for ctx.Err() == nil && h.live() {
			n, err := from.Read(buf[:])
			if n > 0 {
				if !h.live() || parent.Err() != nil {
					return
				}
				if main != nil && main.Wait(ctx, int64(n)) != nil {
					return
				}
				allow := h.b.meter.charge(ctx, int64(n), down)
				if allow <= 0 {
					return
				}
				live := h.live() && parent.Err() == nil && ctx.Err() == nil
				var sent int
				var writeErr error
				if r.c.ordinary {
					if live {
						sent, writeErr = to.Write(buf[:allow])
					}
					if !h.b.meter.written(allow, int64(sent), down) || !live {
						return
					}
					if observer, ok := main.(interface{ ObserveDelivered(bool, int64) }); ok {
						observer.ObserveDelivered(down, int64(sent))
					}
				} else {
					if !live {
						return
					}
					if main != nil {
						main.Count(down, allow)
					}
					sent, writeErr = to.Write(buf[:allow])
				}
				if writeErr != nil || sent != n {
					return
				}
			}
			if err != nil {
				return
			}
		}
	}
	done := make(chan struct{})
	go func() { defer close(done); move(proxy, client, false) }()
	move(client, reader, true)
	<-done
	return nil
}
