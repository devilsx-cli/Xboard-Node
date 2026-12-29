package singbox

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/kernel/dedicated"
	"github.com/cedar2025/xboard-node/internal/model"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestNativeMachineConsent(t *testing.T) {
	b := make([]byte, 16)
	rand.Read(b)
	token := hex.EncodeToString(b)
	seen := make(chan string, 4)
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var a map[string]any
		dec := json.NewDecoder(r.Body)
		dec.UseNumber()
		if r.URL.Path != "/tenant/api/v1/dedicated-exit/machine/report" || r.Method != "POST" || dec.Decode(&a) != nil {
			t.Error("unapproved dedicated call")
			return
		}
		msg := "dx-machine-v1"
		for _, k := range strings.Fields("panel_url machine_id node_id role protocol listen_port device issued_at nonce") {
			msg += "\n" + fmt.Sprint(a[k])
		}
		mac := hmac.New(sha256.New, []byte(token))
		mac.Write([]byte(msg))
		if r.Header.Get("Authorization") != "Bearer "+hex.EncodeToString(mac.Sum(nil)) || strings.Contains(msg, token) || !strings.HasPrefix(msg, "dx-machine-v1\nhttp://"+r.Host+"/tenant\n108\n8\nfront\nanytls\n25876\n") || len(a) != 10 {
			t.Error("unsigned or wrong role")
		}
		if dev, ok := a["device"].(string); ok && len(dev) == 64 {
			seen <- dev
		}
		w.WriteHeader(404)
	}))
	defer h.Close()
	cfg := &config.Config{Machine: &config.MachineConfig{MachineID: 108, Token: token}}
	cfg.Panel.URL = h.URL + "/tenant/"
	cfg.Kernel.Type = "singbox"
	cfg.Kernel.ConfigDir = t.TempDir()
	c := cfg.ExpandMachineNode(8, "anytls")
	attempt := func() string {
		s := New(c.Kernel)
		s.AttachShared(c, nil)
		if !s.SharedFrontEnabled(&model.NodeSpec{Protocol: "anytls", ServerPort: 25876}) {
			t.Fatal("compatible expanded machine has no consent channel")
		}
		f := s.shared
		f.start(25876, nil, "")
		defer f.stop()
		select {
		case dig := <-seen:
			return dig
		case <-time.After(3 * time.Second):
			t.Fatal("no proof")
		}
		return ""
	}
	first := attempt()
	if attempt() != first {
		t.Fatal("device changed on restart")
	}
	count := 0
	filepath.WalkDir(c.Kernel.ConfigDir, func(p string, d os.DirEntry, e error) error {
		if e == nil && !d.IsDir() {
			raw, _ := os.ReadFile(p)
			info, _ := d.Info()
			if strings.Contains(string(raw), token) || info.Mode().Perm()&0077 != 0 {
				t.Error("unprotected device")
			}
			if fmt.Sprintf("%x", sha256.Sum256(raw)) == first {
				count++
			}
		}
		return nil
	})
	if count != 1 {
		t.Fatal("private state not isolated")
	}
	c.Panel.MachineID++
	s := New(c.Kernel)
	s.AttachShared(c, nil)
	if s.shared != nil {
		t.Fatal("scope mismatch")
	}
}

func TestMachineSSFrontUsesApprovedGateway(t *testing.T) {
	const front = 9
	f := &sharedFront{machine: &dedicated.Machine{}, sharedConfig: &sharedConfig{FrontID: front}, protocol: "shadowsocks"}
	now := time.Now().Unix()
	snap := &sharedSnapshot{Version: 2, FrontID: front, NodeID: 8, Expires: now + 12, Users: []sharedUser{}}
	if _, ok := f.validate(snap, now); ok {
		t.Fatal("snapshot admitted before an approved runtime")
	}
	activate := func(gateway, listener int) {
		b := make([]byte, 32)
		rand.Read(b)
		r := dedicated.IndependentFront("https://panel.invalid", gateway, listener, hex.EncodeToString(b), t.TempDir())
		if r == nil {
			t.Fatal("invalid test runtime")
		}
		f.auto.Store(r)
	}
	activate(8, front)
	if _, ok := f.validate(snap, now); !ok {
		t.Fatal("approved gateway lost: machine config has only the front ID")
	}
	for _, other := range []int{0, 7, 9} {
		snap.NodeID = other
		if _, ok := f.validate(snap, now); ok {
			t.Fatal("accepted unapproved gateway")
		}
	}
	snap.NodeID = 8
	activate(8, 10)
	if _, ok := f.validate(snap, now); ok {
		t.Fatal("wrong front")
	}
	f.auto.Store(nil)
	if _, ok := f.validate(snap, now); ok {
		t.Fatal("expired authority")
	}
}
