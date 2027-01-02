package dedicated

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	cfg "github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/kernel/dedicated/syncapi"
)

// Machine supervises a native Machine or an ordinary listener.
// The ordinary control-plane token never travels on a plugin request.
type Machine struct {
	dns                           *ordinaryDNS
	ordinary                      bool
	base, token, proto, role, dir string
	mid, node                     int
}

func NativeMachine(c *cfg.Config, fixed bool) *Machine {
	if c == nil || !c.IsMachineMode() || c.Machine.MachineID != c.Panel.MachineID || c.Panel.NodeID <= 0 || c.Machine.Token != c.Panel.Token || len(c.Machine.Token) != 32 || c.IsStandalone() || c.Offline != nil || c.Kernel.Type != "singbox" || c.Kernel.CustomConfig != "" || len(c.Kernel.CustomRoute) != 0 || len(c.Kernel.CustomOutbound) != 0 || c.Kernel.ConfigDir == "" {
		return nil
	}
	for _, k := range []string{"XBOARD_SHARED_FRONT_FILE", "XBOARD_INDEPENDENT_FRONT_FILE", "XBOARD_DEDICATED_FILE", "XBOARD_DEDICATED_SS_FILE"} {
		if os.Getenv(k) != "" {
			return nil
		}
	}
	base := strings.TrimRight(c.Panel.URL, "/")
	dir, e := filepath.Abs(c.Kernel.ConfigDir)
	if e != nil || dir == "/" || !validBase(base) {
		return nil
	}
	p := c.Panel.NodeType
	role := "front"
	if fixed {
		if p != "shadowsocks" {
			return nil
		}
		role = "fixed"
	} else if p != "vless" && p != "anytls" && p != "shadowsocks" {
		return nil
	}
	scope := fmt.Sprintf("%s\n%d\n%d\n%s\n%s", base, c.Panel.MachineID, c.Panel.NodeID, role, p)
	return &Machine{base: base, token: c.Machine.Token, mid: c.Panel.MachineID, node: c.Panel.NodeID, proto: p, role: role, dir: filepath.Join(dir, "dx-"+credentialKey(scope))}
}

func owned(st os.FileInfo, mask os.FileMode) bool {
	s, ok := st.Sys().(*syscall.Stat_t)
	return ok && int(s.Uid) == os.Geteuid() && st.Mode().Perm()&mask == 0 && (st.IsDir() || st.Mode().IsRegular() && s.Nlink == 1)
}

// Fail closed on a moved or damaged device file. A new key must not inherit
// approval or a previous holder's accounting journal.
func (m *Machine) device() (string, error) {
	parent := filepath.Dir(m.dir)
	if os.MkdirAll(parent, 0700) != nil {
		return "", rejected
	}
	real, e := filepath.EvalSymlinks(parent)
	if e != nil || real != parent {
		return "", rejected
	}
	st, e := os.Stat(parent)
	if e != nil || !st.IsDir() || !owned(st, 0022) {
		return "", rejected
	}
	path := filepath.Join(m.dir, "device")
	if e = os.Mkdir(m.dir, 0700); e == nil {
		var raw [32]byte
		rand.Read(raw[:])
		key := hex.EncodeToString(raw[:])
		f, e := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if e != nil {
			return "", rejected
		}
		_, e = f.WriteString(key)
		syncErr := f.Sync()
		closeErr := f.Close()
		if e != nil || syncErr != nil || closeErr != nil {
			return "", rejected
		}
		for _, p := range []string{m.dir, parent} {
			d, e := os.Open(p)
			if e != nil {
				return "", rejected
			}
			e = d.Sync()
			if d.Close() != nil || e != nil {
				return "", rejected
			}
		}
		return key, nil
	} else if !os.IsExist(e) {
		return "", rejected
	}
	st, e = os.Lstat(m.dir)
	if e != nil || !st.IsDir() || !owned(st, 0077) {
		return "", rejected
	}
	f, e := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if e != nil {
		return "", rejected
	}
	defer f.Close()
	st, e = f.Stat()
	if e != nil || !st.Mode().IsRegular() || !owned(st, 0077) || st.Size() != 64 {
		return "", rejected
	}
	raw, e := io.ReadAll(io.LimitReader(f, 65))
	if e != nil || !hexID(string(raw), 64) {
		return "", rejected
	}
	return string(raw), nil
}

type decision struct {
	ProbePending bool   `json:"probe_pending,omitempty"`
	front        int    // authoritative primary key for a numeric ordinary selector
	Version      int    `json:"version"`
	State        string `json:"state"`
	Nonce        string `json:"nonce"`
	Mode         string `json:"mode"`
	Gateway      int    `json:"gateway_id"`
	Grant        string `json:"grant"`
}

func (m *Machine) post(ctx context.Context, path, key string, body any, dst any) error {
	return m.postWithPublic(ctx, path, key, body, dst, "")
}

func (m *Machine) postWithPublic(ctx context.Context, path, key string, body any, dst any, public string) error {
	data, e := json.Marshal(body)
	if e != nil {
		return rejected
	}
	channel := "machine"
	if m.ordinary {
		channel = "ordinary"
	}
	req, e := http.NewRequestWithContext(ctx, "POST", m.base+"/api/v1/dedicated-exit/"+channel+"/"+path, bytes.NewReader(data))
	if e != nil {
		return rejected
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if path == "report" {
		req.Header.Set("X-Dedicated-Probe", "v1")
		if m.ordinary && public != "" {
			// Bind the native server-token proof to this Ed25519 signature.
			// The v1 body stays compatible with panels that already pinned us.
			mac := hmac.New(sha256.New, []byte(m.token))
			fmt.Fprintf(mac, "dx-apply-v1\n%s\n%s", public, key)
			req.Header.Set("X-Dedicated-Public", public)
			req.Header.Set("X-Dedicated-Auth", hex.EncodeToString(mac.Sum(nil)))
		}
	}
	req.Header.Set("Authorization", "Bearer "+key)
	resp, e := usageClient.Do(req)
	if e != nil {
		var n net.Error
		var dns *net.DNSError
		if errors.Is(e, syscall.ECONNREFUSED) || errors.Is(e, syscall.ECONNRESET) || errors.Is(e, syscall.ENETUNREACH) || errors.Is(e, syscall.EHOSTUNREACH) || errors.Is(e, io.EOF) || errors.As(e, &dns) || (errors.As(e, &n) && n.Timeout()) {
			return disconnected
		}
		return rejected
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return rejected
	}
	raw, e := io.ReadAll(io.LimitReader(resp.Body, 4097))
	if e != nil || len(raw) > 4096 || syncapi.StrictJSON(raw, dst) != nil {
		return rejected
	}
	return nil
}
func (m *Machine) report(ctx context.Context, port int, key string) (decision, error) {
	if m.ordinary {
		return m.ordinaryReport(ctx, port, key)
	}
	var b [16]byte
	rand.Read(b[:])
	nonce := hex.EncodeToString(b[:])
	now := time.Now().Unix()
	digest := credentialKey(key)
	msg := fmt.Sprintf("dx-machine-v1\n%s\n%d\n%d\n%s\n%s\n%d\n%s\n%d\n%s", m.base, m.mid, m.node, m.role, m.proto, port, digest, now, nonce)
	mac := hmac.New(sha256.New, []byte(m.token))
	mac.Write([]byte(msg))
	body := map[string]any{"version": 1, "panel_url": m.base, "machine_id": m.mid, "node_id": m.node, "role": m.role, "protocol": m.proto, "listen_port": port, "device": digest, "issued_at": now, "nonce": nonce}
	var d decision
	if e := m.post(ctx, "report", hex.EncodeToString(mac.Sum(nil)), body, &d); e != nil {
		return decision{}, e
	}
	fixedLegacy := m.role == "fixed" && (d.Mode == "v2" || d.Mode == "v3")
	if d.Version != 1 || d.Nonce != nonce || d.State != "authorized" || (!fixedLegacy && d.Mode != "v4") || d.Gateway <= 0 || !hexID(d.Grant, 32) || (d.Gateway == m.node) != (m.role == "fixed") {
		return decision{}, rejected
	}
	return d, nil
}

func (m *Machine) supervise(ctx context.Context, port int, run func(context.Context, decision, string)) {
	key, err := m.device()
	if err != nil {
		return
	}
	retry := m.ordinary
	var active decision
	var roleCtx context.Context
	health := healthWorker{running: make(chan struct{}, 1)}
	var stop context.CancelFunc
	var done chan struct{}
	reset := func() {
		if stop != nil {
			stop()
			<-done
			stop = nil
			retry = m.ordinary
		}
	}
	defer health.wg.Wait()
	defer reset()
	// Missing/old plugin or transport failure: retry after 1, 2, 4 ... 32
	// ticks. An authenticated pending response resumes normal proof cadence,
	// but still stops any previous grant. Never slow down the fixed role.
	skip, backoff := 0, 1
	syncapi.Poll(ctx, 6*time.Second, func() error {
		if skip > 0 {
			skip--
			return rejected
		}
		d, e := m.report(ctx, port, key)
		if m.ordinary && e != nil && d.State != "pending" {
			skip, backoff = backoff-1, min(32, backoff*2)
		} else {
			backoff = 1
		}
		// Only the existing V3 lease engine decides what survives a transport
		// outage. A cold start, HTTP rejection, TLS error or bad proof never does.
		if e == disconnected && ctx.Err() == nil && stop != nil && active.Mode == "v3" {
			return e
		}
		if e != nil || ctx.Err() != nil {
			reset()
			if retry && ctx.Err() == nil {
				retry = m.settle(ctx, key)
			}
			return rejected
		}
		if stop != nil && active.Grant == d.Grant && active.front == d.front && active.Mode == d.Mode && active.Gateway == d.Gateway {
			select {
			case <-done:
			default:
				health.offer(roleCtx, m, d, key)
				return nil
			}
		}
		reset()
		child, cancel := context.WithCancel(ctx)
		stop = cancel
		active = d
		done = make(chan struct{})
		go func() { defer close(done); run(child, d, key) }()
		roleCtx = child
		health.offer(roleCtx, m, d, key)
		return nil
	})
}

// Use a per-listener copy. The device scope stays native; the signed report
// and every V4 poll must name exactly the profile that listener enforces.
func (m Machine) RunFront(ctx context.Context, port int, profile string, count func() int64, publish Publish, install func(*Runtime)) {
	if m.role != "front" || port < 1 || port > 65535 {
		return
	}
	if m.ordinary && m.proto == "" && (profile == "anytls" || profile == "anytls-ech" || profile == "vless" || profile == "vless-vision" || profile == "shadowsocks") {
		m.proto = profile
	}
	if profile != m.proto && !(m.proto == "anytls" && profile == "anytls-ech") && !(m.proto == "vless" && profile == "vless-vision") {
		return
	}
	m.proto = profile
	m.supervise(ctx, port, func(child context.Context, d decision, key string) {
		front := m.node
		if m.ordinary {
			front = d.front
		}
		rt := IndependentFront(m.base, d.Gateway, front, key, filepath.Join(m.dir, "v4"))
		if rt == nil {
			return
		}
		rt.c.ordinary = m.ordinary
		install(rt)
		defer install(nil)
		defer publish(0, nil)
		_ = rt.RunFront(child, m.proto, port, count, publish)
	})
}

// RunFixed is mutually exclusive with a running ordinary kernel. The only
// socket is the node's original SS address, and only with live bindings.
func (m *Machine) RunFixed(ctx context.Context, ip string, port int) {
	if m.role != "fixed" || port < 1 || port > 65535 {
		return
	}
	if ip == "" {
		ip = "::"
	}
	addr, e := netip.ParseAddr(ip)
	if e != nil || addr.Zone() != "" || (!addr.IsGlobalUnicast() && !addr.IsLoopback() && !addr.IsUnspecified()) {
		return
	}
	listen := netip.AddrPortFrom(addr, uint16(port)).String()
	m.supervise(ctx, port, func(child context.Context, d decision, key string) {
		var ss struct {
			Node    int    `json:"node_id"`
			Grant   string `json:"grant"`
			Key     string `json:"server_key"`
			Tenant  string `json:"tenant"`
			Seconds int64  `json:"seconds"`
		}
		if m.post(child, fmt.Sprintf("fixed/%d", m.node), key, struct{}{}, &ss) != nil || ss.Node != m.node || ss.Grant != d.Grant {
			return
		}
		base := m.base + "/api/v1/dedicated-exit/"
		c := config{Enabled: true, Independent: d.Mode == "v4", ListenPort: port, SnapshotKey: key, NodeID: m.node, StateDir: filepath.Join(m.dir, d.Mode), SnapshotURL: fmt.Sprintf("%ssnapshot/%d", base, m.node), UsageURL: fmt.Sprintf("%susage/%d", base, m.node)}
		if d.Mode == "v3" {
			if ss.Key != "" {
				return
			}
			c.OfflineSS2022 = true
			c.OfflineTenant = ss.Tenant
			c.OfflineSeconds = ss.Seconds
		} else if !validKey(ss.Key) || ss.Tenant != "" || ss.Seconds != 0 {
			return
		}
		if !c.valid() {
			return
		}
		rt := &Runtime{core: "singbox", panel: m.base, listen: listen, serverKey: ss.Key, c: c}
		_ = rt.Run(child)
	})
}
