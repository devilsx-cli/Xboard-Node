package dedicated

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"path/filepath"
	"strings"
	"time"

	"github.com/cedar2025/xboard-node/internal/kernel/dedicated/syncapi"
	"github.com/google/uuid"
)

// Only the existing frontend authenticates inbound streams. A frontend runtime
// owns its own slots, accounting and dialer, never a fixed server or a socket.
type Grant struct {
	BindingID, UserID int
	UUID, Epoch       string
	Expires           int64
}
type Publish func(int64, []Grant) bool

func IndependentFront(panel string, node, front int, key, state string) *Runtime {
	if !validBase(panel) || node <= 0 || front <= 0 || node == front || !hexID(key, 64) || !filepath.IsAbs(state) || filepath.Clean(state) != state || state == "/" {
		return nil
	}
	return &Runtime{core: "singbox", panel: panel, c: config{NodeID: node, Independent: true, frontID: front, SnapshotKey: key, StateDir: state}}
}

// FrontGateway returns only the immutable scope of the installed runtime.
// Ordinary Machine configuration identifies a listener, never its gateway.
func (r *Runtime) FrontGateway(front int) int {
	if r == nil || !r.c.Independent || front <= 0 || r.c.frontID != front || r.c.NodeID == front || r.c.NodeID <= 0 {
		return 0
	}
	return r.c.NodeID
}

func validBase(base string) bool {
	u, e := url.Parse(base)
	if e != nil || !syncapi.Endpoint(base) || strings.HasSuffix(base, "/") || u.RawPath != "" {
		return false
	}
	for _, part := range strings.Split(strings.TrimPrefix(u.Path, "/"), "/") {
		if part == "." || part == ".." || part == "" && u.Path != "" {
			return false
		}
	}
	return true
}

type onlineSnapshot struct {
	Delivery string    `json:"delivery,omitempty"`
	Version  int       `json:"version"`
	Node     int       `json:"node_id"`
	Front    int       `json:"front_id"`
	Nonce    string    `json:"nonce"`
	Issued   int64     `json:"issued_at"`
	Expires  int64     `json:"expires_at"`
	Bindings []binding `json:"bindings"`
	Retire   []string  `json:"retire"`
}

const onlineWindow = 8 << 20

func (c config) online(ctx context.Context, cap string, port int, count int64, closed []string) (snapshot, []string, error) {
	nonce := uuid.NewString()
	in := map[string]any{"version": 4, "holder": c.holder, "panel_url": c.base, "nonce": nonce, "capability": cap, "listen_port": port, "connections": count, "closed": closed}
	mode := ""
	if c.ordinary {
		mode = "postwrite-v1"
		in["delivery"] = mode
	}
	body, e := json.Marshal(in)
	if e != nil {
		return snapshot{}, nil, rejected
	}
	req, e := http.NewRequestWithContext(ctx, "POST", c.SnapshotURL, bytes.NewReader(body))
	if e != nil {
		return snapshot{}, nil, rejected
	}
	req.Header.Set("Authorization", "Bearer "+c.SnapshotKey)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	sent := time.Now()
	resp, e := usageClient.Do(req)
	if e != nil {
		return snapshot{}, nil, rejected
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return snapshot{}, nil, rejected
	}
	raw, e := io.ReadAll(io.LimitReader(resp.Body, 4<<20+1))
	var x onlineSnapshot
	now := time.Now().Unix()
	if e != nil || len(raw) > 4<<20 || syncapi.StrictJSON(raw, &x) != nil || x.Version != 4 || x.Delivery != mode || x.Nonce != nonce || x.Node != c.NodeID || x.Front != c.frontID || x.Retire == nil || x.Bindings == nil || x.Issued < sent.Unix()-2 || x.Issued > now+2 || x.Expires != x.Issued+12 || x.Expires <= now || !validBindings(x.Bindings, now) {
		return snapshot{}, nil, rejected
	}
	seen := make(map[string]bool)
	for _, b := range x.Bindings {
		p, id, ok := strings.Cut(b.Period, ":")
		if !ok || !hexID(p, 32) || !hexID(id, 32) || seen[id] || !b.limitsValid() || *b.Remaining <= 0 || *b.Remaining > onlineWindow {
			return snapshot{}, nil, rejected
		}
		seen[id] = true
	}
	for _, id := range x.Retire {
		if !hexID(id, 32) || seen[id] {
			return snapshot{}, nil, rejected
		}
		seen[id] = true
	}
	return snapshot{Version: 4, NodeID: c.NodeID, Expires: x.Expires, Bindings: x.Bindings}, x.Retire, nil
}

// Called only after the old roster has been fenced and its workers have exited.
// A lost roster response may have created a lease never recorded on this disk.
func (l *ledger) drained(ids []string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := []string{}
	if l.failed {
		return out
	}
	pending := map[string]bool{}
	for _, a := range l.state.Accounts {
		if a.dirty() || a.sending != nil || a.writing != 0 {
			_, id, _ := strings.Cut(a.Period, ":")
			pending[id] = true
		}
	}
	for _, id := range ids {
		if !pending[id] {
			out = append(out, id)
			if len(out) == 512 {
				break
			}
		}
	}
	return out
}

func (r *Runtime) RunFront(ctx context.Context, cap string, port int, connections func() int64, publish Publish) error {
	if r == nil || r.c.frontID <= 0 || publish == nil || connections == nil {
		return rejected
	}
	return r.onlineLoop(ctx, cap, port, connections, publish)
}
func (r *Runtime) runIndependent(ctx context.Context) error {
	a, e := netip.ParseAddrPort(r.listen)
	if e != nil {
		return rejected
	}
	return r.onlineLoop(ctx, "fixed-ss2022-128", int(a.Port()), func() int64 { return 0 }, nil)
}
func (r *Runtime) onlineLoop(ctx context.Context, cap string, port int, connections func() int64, publish Publish) error {
	c := r.c
	c.base = r.panel
	if !c.Independent || !validBase(c.base) || !hexID(c.SnapshotKey, 64) || port <= 0 || port > 65535 {
		return rejected
	}
	prefix := r.panel + "/api/v1/dedicated-exit/v4/"
	suffix := fmt.Sprintf("/%d/%d", c.NodeID, c.frontID)
	c.SnapshotURL = prefix + "sync" + suffix
	c.UsageURL = prefix + "usage" + suffix
	book, e := openLedger(c)
	if e != nil {
		return rejected
	}
	defer book.dir.Close()
	c.holder = book.state.Holder
	ctx, cancel := context.WithCancel(ctx)
	defer book.report(ctx, c)()
	defer func() { cancel(); r.withdraw(); r.sockets.Wait() }()
	closed := []string{}
	syncapi.Poll(ctx, 2*time.Second, func() error {
		failed := func() error {
			if publish != nil {
				publish(0, nil)
			}
			r.withdraw()
			return rejected
		}
		snap, retire, err := c.online(ctx, cap, port, connections(), closed)
		if err != nil || ctx.Err() != nil {
			return failed()
		}
		r.retire(snap.Bindings)
		if book.apply(&snap) != nil || r.publish(ctx, snap, r.serverKey) != nil {
			return failed()
		}
		if publish != nil {
			users := make([]Grant, 0, len(snap.Bindings))
			for _, b := range snap.Bindings {
				users = append(users, Grant{b.BindingID, b.UserID, b.UUID, b.Period, b.Expires})
			}
			if !publish(snap.Expires, users) {
				return failed()
			}
		}
		closed = book.drained(retire)
		return nil
	})
	return nil
}
