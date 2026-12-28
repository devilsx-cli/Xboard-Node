package dedicated

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"syscall"
	"time"

	"github.com/cedar2025/xboard-node/internal/kernel/dedicated/syncapi"
)

// A signed V3 full roster, not a new interpretation of snapshot v2.
type v3Hello struct {
	Version int    `json:"version"`
	Tenant  string `json:"tenant"`
	Holder  string `json:"holder"`
	Mode    string `json:"mode"`
	Nonce   string `json:"nonce"`
}
type v3Lease struct {
	ID        string `json:"lease_id"`
	Epoch     int64  `json:"epoch"`
	Inventory int64  `json:"inventory_id"`
	Term      string `json:"term"`
	Until     int64  `json:"until"`
	Budget    int64  `json:"budget"`
	Route     struct {
		Node int `json:"node_id"`
		binding
	} `json:"route"`
}
type v3Roster struct {
	Transport string `json:"transport"`
	ServerKey string `json:"server_key"`
	v3Hello
	Node     int       `json:"node_id"`
	Revision int64     `json:"revision"`
	Issued   int64     `json:"issued_at"`
	Leases   []v3Lease `json:"leases"`
}
type v3Checkpoint struct {
	v3Hello
	ID        string `json:"lease_id"`
	Epoch     int64  `json:"epoch"`
	Inventory int64  `json:"inventory_id"`
	Binding   int    `json:"binding_id"`
	User      int    `json:"user_id"`
	Period    string `json:"period_id"`
	Seq       int64  `json:"seq"`
	Up        int64  `json:"upload_bytes"`
	Down      int64  `json:"download_bytes"`
	Final     bool   `json:"final"`
}
type v3Receipt struct {
	v3Checkpoint
	Accepted bool `json:"accepted"`
	Node     int  `json:"node_id"`
}

func randomID() string { var b [16]byte; rand.Read(b[:]); return hex.EncodeToString(b[:]) }
func (c config) hello(holder string) v3Hello {
	return v3Hello{3, c.OfflineTenant, holder, "fixed", randomID()}
}

var disconnected = errors.New("dedicated control disconnected")

// Only a transport outage is evidence of disconnection. Redirects, HTTP
// errors, invalid certificates, unknown versions and malformed bodies deny.
func (c config) exchange(ctx context.Context, path string, body, out any) error {
	if !c.valid() || !c.validV3() {
		return rejected
	}
	u, _ := url.Parse(c.SnapshotURL)
	u.Path = "/api/v1/dedicated-exit/v3/" + path + "/" + strconv.Itoa(c.NodeID)
	raw, err := json.Marshal(body)
	if err != nil {
		return rejected
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), bytes.NewReader(raw))
	if err != nil {
		return rejected
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.SnapshotKey)
	resp, err := usageClient.Do(req)
	if err != nil {
		var netErr net.Error
		var dns *net.DNSError
		if errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.ENETUNREACH) || errors.Is(err, syscall.EHOSTUNREACH) || errors.Is(err, io.EOF) || errors.As(err, &dns) || (errors.As(err, &netErr) && netErr.Timeout()) {
			return disconnected
		}
		return rejected
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return rejected
	}
	var envelope struct {
		Payload string `json:"payload"`
		MAC     string `json:"mac"`
	}
	raw, err = io.ReadAll(io.LimitReader(resp.Body, (6<<20)+1))
	if err != nil || len(raw) > 6<<20 || syncapi.StrictJSON(raw, &envelope) != nil {
		return rejected
	}
	mac := hmac.New(sha256.New, []byte(c.SnapshotKey))
	mac.Write([]byte("dx-fixed-v3\x00" + envelope.Payload))
	if !hmac.Equal([]byte(hex.EncodeToString(mac.Sum(nil))), []byte(envelope.MAC)) {
		return rejected
	}
	raw, err = base64.StdEncoding.Strict().DecodeString(envelope.Payload)
	if err != nil || syncapi.StrictJSON(raw, out) != nil {
		return rejected
	}
	return nil
}

func (s v3Roster) valid(c config, h v3Hello, now time.Time) bool {
	if s.v3Hello != h || s.Node != c.NodeID || s.Revision <= 0 || s.Leases == nil || s.Issued > now.Unix()+1 || s.Issued < now.Unix()-5 {
		return false
	}
	if len(s.Leases) > 0 {
		if c.OfflineSS2022 {
			key, e := base64.StdEncoding.Strict().DecodeString(s.ServerKey)
			if s.Transport != "ss2022-128" || e != nil || len(key) != 16 || [16]byte(key) == [16]byte{} {
				return false
			}
		} else if s.Transport != "vless-loopback" || s.ServerKey != "" {
			return false
		}
	}
	seen := map[string]bool{}
	epochs := map[int64]bool{}
	stock := map[int64]bool{}
	routes := make([]binding, 0, len(s.Leases))
	for _, g := range s.Leases {
		b := g.Route.binding
		if !hexID(g.ID, 32) || seen[g.ID] || g.Epoch <= 0 || epochs[g.Epoch] || g.Inventory <= 0 || stock[g.Inventory] || g.Route.Node != c.NodeID ||
			(g.Term != "week" && g.Term != "month") || g.Until <= s.Issued || g.Until > s.Issued+86400 || g.Until > b.Expires || g.Until <= now.Unix() ||
			!b.limitsValid() || !hexID(b.Period, 32) || *b.Speed > 2147483647 || *b.Remaining <= 0 || *b.Remaining > g.Budget || g.Budget > 9007199254740991 {
			return false
		}
		seen[g.ID] = true
		epochs[g.Epoch] = true
		stock[g.Inventory] = true
		routes = append(routes, b)
	}
	return validBindings(routes, now.Unix())
}
