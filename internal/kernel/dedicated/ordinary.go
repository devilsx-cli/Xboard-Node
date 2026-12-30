package dedicated

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	cfg "github.com/cedar2025/xboard-node/internal/config"
)

// OrdinaryFront shares the V4 supervisor, not Machine authentication. Its
// selector can be a numeric code rather than the server primary key. It has
// no fixed role, native machine token, server token or offline fallback.
func OrdinaryFront(c *cfg.Config) *Machine { return ordinaryIdentity(c, false) }

func ordinaryIdentity(c *cfg.Config, export bool) *Machine {
	if c == nil || c.Machine != nil || c.Panel.MachineID != 0 || c.Panel.NodeID <= 0 || (c.Panel.Token == "" && !(export && c.Panel.TokenEnv != "")) || c.IsStandalone() || c.Offline != nil || c.Kernel.Type != "singbox" || c.Kernel.CustomConfig != "" || len(c.Kernel.CustomRoute) != 0 || len(c.Kernel.CustomOutbound) != 0 || c.Kernel.ConfigDir == "" {
		return nil
	}
	for _, k := range []string{"XBOARD_SHARED_FRONT_FILE", "XBOARD_INDEPENDENT_FRONT_FILE", "XBOARD_DEDICATED_FILE", "XBOARD_DEDICATED_SS_FILE"} {
		if os.Getenv(k) != "" {
			return nil
		}
	}
	base := strings.TrimRight(c.Panel.URL, "/")
	dir, e := filepath.Abs(c.Kernel.ConfigDir)
	if e != nil || dir == "/" || !validBase(base) || len(base) > 512 {
		return nil
	}
	p := c.Panel.NodeType
	if p != "" && p != "anytls" && p != "vless" && p != "shadowsocks" {
		return nil
	}
	scope := fmt.Sprintf("dx-ordinary-v1\n%s\n%d", base, c.Panel.NodeID)
	return &Machine{ordinary: true, base: base, node: c.Panel.NodeID, proto: p, role: "front", dir: filepath.Join(dir, "dx-ordinary-"+credentialKey(scope))}
}

// PublicEnrollment is for a trusted deployment controller only. It is not
// a registration request and is never posted by the running node.
type PublicEnrollment struct {
	Panel    string `json:"panel_url"`
	Selector int    `json:"selector"`
	Public   string `json:"public_key"`
}

func PublicEnrollments(instances []*cfg.Config) ([]PublicEnrollment, error) {
	if cfg.ValidateStartupLayout(instances) != nil {
		return nil, rejected
	}
	var entries []PublicEnrollment
	for _, i := range instances {
		if i.IsMachineMode() {
			continue
		}
		for _, c := range i.ExpandNodes() {
			m := ordinaryIdentity(c, true)
			if m == nil {
				continue
			}
			if _, e := m.device(); e != nil {
				return nil, e
			}
			priv, e := m.signingKey()
			if e != nil {
				return nil, e
			}
			entries = append(entries, PublicEnrollment{m.base, m.node, hex.EncodeToString(priv.Public().(ed25519.PublicKey))})
		}
	}
	if len(entries) == 0 {
		return nil, rejected
	}
	return entries, nil
}

// A second random seed lives under the same private directory. The existing
// V4 device is a different secret; the signing seed never goes on the wire.
func (m Machine) signingKey() (ed25519.PrivateKey, error) {
	if !m.ordinary || m.role != "front" {
		return nil, rejected
	}
	m.dir = filepath.Join(m.dir, "signing")
	key, e := m.device()
	if e != nil {
		return nil, e
	}
	raw, e := hex.DecodeString(key)
	if e != nil || len(raw) != ed25519.SeedSize {
		return nil, rejected
	}
	return ed25519.NewKeyFromSeed(raw), nil
}

func (m *Machine) ordinaryReport(ctx context.Context, port int, key string) (decision, error) {
	priv, e := m.signingKey()
	if e != nil {
		return decision{}, rejected
	}
	var raw [16]byte
	rand.Read(raw[:])
	nonce := hex.EncodeToString(raw[:])
	now := time.Now().Unix()
	digest := credentialKey(key)
	msg := fmt.Sprintf("dx-ordinary-v1\n%s\n%d\nfront\n%s\n%d\n%s\n%d\n%s", m.base, m.node, m.proto, port, digest, now, nonce)
	body := map[string]any{"version": 1, "panel_url": m.base, "selector": m.node, "role": "front", "protocol": m.proto, "listen_port": port, "device": digest, "issued_at": now, "nonce": nonce}
	var out struct {
		decision
		Front int `json:"front_id"`
	}
	sig := hex.EncodeToString(ed25519.Sign(priv, []byte(msg)))
	if m.post(ctx, "report", sig, body, &out) != nil || out.Version != 1 || out.Nonce != nonce || out.State != "authorized" || out.Mode != "v4" || out.Gateway <= 0 || out.Front <= 0 || out.Front == out.Gateway || !hexID(out.Grant, 32) {
		return decision{}, rejected
	}
	out.decision.front = out.Front
	return out.decision, nil
}

// The trusted panel resolved the selector. Only a live V4 runtime can
// supply the primary key used in the roster and SS2022 derivation.
func (m *Machine) ResolvedFront(rt *Runtime, configured int) int {
	if m == nil || !m.ordinary {
		return configured
	}
	if rt == nil || !rt.c.Independent || configured != m.node {
		return 0
	}
	return rt.c.frontID
}

// settle runs only after forwarding has stopped, including a cold start
// without consent. It cannot request a snapshot or install a listener.
// Return true to retry on the next proof poll while the outbox has debt.
func (m *Machine) settle(ctx context.Context, key string) bool {
	if !m.ordinary || m.role != "front" || !validBase(m.base) || !hexID(key, 64) {
		return false
	}
	dir := filepath.Join(m.dir, "v4")
	info, err := os.Lstat(dir)
	if err != nil {
		return !os.IsNotExist(err)
	}
	if !info.IsDir() || !owned(info, 0077) {
		return false
	}
	path := filepath.Join(dir, "ledger.json")
	info, err = os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || !owned(info, 0077) {
		return false
	}
	raw, err := os.ReadFile(path)
	var e envelope
	var hint struct{ Node, Front int }
	if err != nil || json.Unmarshal(raw, &e) != nil || json.Unmarshal(e.Payload, &hint) != nil || hint.Front <= 0 || hint.Node <= 0 || hint.Front == hint.Node {
		return false
	}
	// No addresses or authorization material are read from the journal.
	// openLedger reacquires the writer lock and rechecks the checksum,
	// origin (including both IDs), holder and every pending event.
	r := IndependentFront(m.base, hint.Node, hint.Front, key, dir)
	if r == nil {
		return false
	}
	c := r.c
	c.base = m.base
	c.ordinary = true
	prefix := m.base + "/api/v1/dedicated-exit/v4/"
	suffix := fmt.Sprintf("/%d/%d", hint.Node, hint.Front)
	c.SnapshotURL = prefix + "sync" + suffix
	c.UsageURL = prefix + "usage" + suffix
	l, err := openLedger(c)
	if err != nil {
		return true
	}
	defer l.dir.Close()
	c.holder = l.state.Holder
	post, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	l.flush(post, c)
	if l.failed {
		return true
	}
	for _, a := range l.state.Accounts {
		if a.dirty() && !a.Refused {
			return true
		}
	}
	return false
}
