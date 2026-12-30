package dedicated

import (
	"cmp"
	"context"

	"errors"
	"net"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/cedar2025/xboard-node/internal/kernel/dedicated/syncapi"
	"github.com/google/uuid"
	"github.com/xtls/xray-core/proxy/vless"
)

type binding struct {
	meter     *meter
	BindingID int    `json:"binding_id"`
	UserID    int    `json:"user_id"`
	UUID      string `json:"uuid"`
	Expires   int64  `json:"expires_at"`
	Protocol  string `json:"protocol"`
	Host      string `json:"host"`
	Port      int    `json:"port"`
	Username  string `json:"username"`
	Password  string `json:"password"`
	Speed     *int64 `json:"speed_mbps,omitempty"`
	Remaining *int64 `json:"remaining_bytes,omitempty"`
	Period    string `json:"period_id,omitempty"`
}

type snapshot struct {
	ssKey    string
	Version  int       `json:"version"`
	NodeID   int       `json:"node_id"`
	Expires  int64     `json:"expires_at"`
	Bindings []binding `json:"bindings"`
	Port     int       `json:"-"`
}

var rejected = errors.New("dedicated request rejected")

func (c config) fetch(ctx context.Context) (snapshot, error) {
	var s snapshot
	if !c.valid() {
		return s, rejected
	}
	if err := syncapi.Get(ctx, c.SnapshotURL, c.SnapshotKey, &s); err != nil {
		return snapshot{}, err
	}
	if !s.valid(c.NodeID, time.Now().Unix()) {
		return snapshot{}, rejected
	}
	for _, b := range s.Bindings {
		if !b.limitsValid() {
			return snapshot{}, rejected
		}
	}
	slices.SortFunc(s.Bindings, func(a, b binding) int { return cmp.Compare(a.BindingID, b.BindingID) })
	s.Port = c.ListenPort
	return s, nil
}

func (c config) valid() bool {
	if c.v3() && (!c.validV3() || c.Independent) {
		return false
	}
	if !c.Enabled || c.NodeID <= 0 || !syncapi.Endpoint(c.SnapshotURL) || c.SnapshotKey == "" || strings.ContainsAny(c.PanelToken+c.SnapshotKey, " \t\r\n") {
		return false
	}
	if c.UsageURL != "" {
		if !syncapi.Endpoint(c.UsageURL) {
			return false
		}
		u, _ := url.Parse(c.UsageURL)
		fixed, _ := url.Parse(c.SnapshotURL)
		path := "/api/v1/dedicated-exit/usage/" + strconv.Itoa(c.NodeID)
		if c.Independent {
			base, ok := strings.CutSuffix(c.UsageURL, path)
			if !ok || !validBase(base) || !hexID(c.SnapshotKey, 64) {
				return false
			}
			path = u.EscapedPath()
		}
		if u.Scheme != fixed.Scheme || u.Host != fixed.Host || u.EscapedPath() != path {
			return false
		}
	}
	return c.ListenPort > 0 && c.ListenPort <= 65535 && c.PanelURL == "" && c.PanelToken == "" && c.UsageURL != "" && c.SnapshotURL == strings.TrimSuffix(c.UsageURL, "/usage/"+strconv.Itoa(c.NodeID))+"/snapshot/"+strconv.Itoa(c.NodeID)
}

var dnsLabel = regexp.MustCompile(`^[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?$`)

func validHost(host string) bool {
	if ip := net.ParseIP(host); ip != nil {
		return !ip.IsUnspecified() && !ip.IsMulticast()
	}
	if len(host) > 253 {
		return false
	}
	for _, part := range strings.Split(host, ".") {
		if !dnsLabel.MatchString(part) {
			return false
		}
	}
	return true
}

// Match ExitProfile::accountDigest without persisting the endpoint or
// credentials. This only detects duplicate accounts in one gateway's view;
// public-IP ownership across nodes stays with the inventory authority.
type proxyAccount struct {
	host     string
	port     int
	username string
}

func (b binding) account() proxyAccount {
	host := strings.ToLower(b.Host)
	if ip := net.ParseIP(host); ip != nil {
		host = ip.String()
	}
	return proxyAccount{host, b.Port, b.Username}
}

func (s snapshot) valid(node int, now int64) bool {
	if s.Version != 2 || s.NodeID != node || s.Expires <= now || s.Expires > now+60 || s.Bindings == nil {
		return false
	}
	return validBindings(s.Bindings, now)
}

func validBindings(bindings []binding, now int64) bool {
	slots := make(map[int]bool)
	exits := make(map[proxyAccount]bool, len(bindings))
	ids := make(map[[16]byte]bool)
	for _, b := range bindings {
		id, e := uuid.Parse(b.UUID)
		key := vless.ProcessUUID(id)
		if e != nil || id.String() != b.UUID || key == uuid.Nil || ids[key] || b.UserID <= 0 || b.BindingID <= 0 || slots[b.BindingID] || b.Expires <= now {
			return false
		}
		if (b.Protocol != "http" && b.Protocol != "socks") || !validHost(b.Host) || b.Port < 1 || b.Port > 65535 {
			return false
		}
		if (b.Username == "") != (b.Password == "") || len(b.Username) > 255 || len(b.Password) > 255 ||
			strings.ContainsAny(b.Username+b.Password, "\r\n\x00") || (b.Protocol == "http" && strings.Contains(b.Username, ":")) {
			return false
		}
		account := b.account()
		if exits[account] {
			return false
		}
		exits[account] = true
		slots[b.BindingID] = true
		ids[key] = true
	}
	return true
}

func validPeriod(p string) bool {
	if strings.TrimSpace(p) == "" || len(p) > 96 {
		return false
	}
	for _, r := range p {
		if r < ' ' || r > '~' {
			return false
		}
	}
	return true
}

func (b binding) limitsValid() bool {
	return b.Speed != nil && *b.Speed >= 0 && b.Remaining != nil && *b.Remaining >= -1 && validPeriod(b.Period)
}

type config struct {
	Independent    bool `json:"independent_v4,omitempty"`
	frontID        int
	ordinary       bool
	base, holder   string
	OfflineSS2022  bool   `json:"offline_ss2022,omitempty"`
	OfflineTenant  string `json:"offline_tenant,omitempty"`
	OfflineSeconds int64  `json:"offline_seconds,omitempty"`
	Enabled        bool   `json:"enabled"`
	NodeID         int    `json:"node_id"`
	PanelURL       string `json:"panel_url"`
	PanelToken     string `json:"panel_token"`
	SnapshotURL    string `json:"snapshot_url"`
	SnapshotKey    string `json:"snapshot_key"`
	ListenPort     int    `json:"listen_port"`
	UsageURL       string `json:"usage_url"`
	StateDir       string `json:"state_dir"`
}

func sameBinding(a, b binding) bool {
	a.Speed, b.Speed = nil, nil
	a.Remaining, b.Remaining = nil, nil
	a.Expires, b.Expires = 0, 0
	return a == b
}
