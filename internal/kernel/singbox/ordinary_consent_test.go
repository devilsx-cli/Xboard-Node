package singbox

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/kernel"
	"github.com/cedar2025/xboard-node/internal/model"
)

func TestOrdinaryConsentRetainsNativeBind(t *testing.T) {
	// The stock sing-box builder is the source of truth. A control-plane
	// address need not even be assigned to the local host.
	h := httptest.NewServer(http.NotFoundHandler())
	defer h.Close()
	cfg := &config.Config{Panel: config.PanelConfig{URL: h.URL, NodeID: 91, Token: "fixture-only"}}
	cfg.Kernel.Type = "singbox"
	cfg.Kernel.ConfigDir = t.TempDir()
	var key [16]byte
	rand.Read(key[:])
	for _, attach := range []bool{false, true} {
		l, e := net.Listen("tcp", "127.0.0.1:0")
		if e != nil {
			t.Fatal(e)
		}
		port := l.Addr().(*net.TCPAddr).Port
		l.Close()
		spec := &model.NodeSpec{Protocol: "shadowsocks", ServerPort: port, ListenIP: "192.0.2.7", Cipher: "2022-blake3-aes-128-gcm", ServerKey: base64.StdEncoding.EncodeToString(key[:])}
		s := New(cfg.Kernel)
		if attach {
			s.AttachShared(cfg, nil)
		}
		if err := s.Start(spec, []model.UserSpec{{UUID: "0fd8a415-c671-4d18-aed1-2ded86322d48"}}, kernel.TLSCert{}); err != nil {
			t.Fatalf("attached=%v: %v", attach, err)
		}
		c, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), time.Second)
		if err == nil {
			c.Close()
		}
		s.Stop()
		if err != nil {
			t.Fatalf("normal socket unreachable attached=%v", attach)
		}
	}
}

func TestOrdinaryConsent(t *testing.T) {
	var selector atomic.Int32
	selector.Store(915)
	seen := make(chan string, 3)
	dir := t.TempDir()
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer w.WriteHeader(404)
		var in map[string]any
		dec := json.NewDecoder(r.Body)
		dec.UseNumber()
		if r.Method != "POST" || r.URL.Path != "/tenant/api/v1/dedicated-exit/ordinary/report" || r.URL.RawQuery != "" || dec.Decode(&in) != nil || len(in) != 9 {
			t.Error("unexpected wire")
			return
		}
		msg := "dx-ordinary-v1"
		for _, k := range strings.Fields("panel_url selector role protocol listen_port device issued_at nonce") {
			msg += "\n" + fmt.Sprint(in[k])
		}
		sig, e := hex.DecodeString(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
		if e != nil || !strings.HasPrefix(msg, "dx-ordinary-v1\nhttp://"+r.Host+fmt.Sprintf("/tenant\n%d\nfront\nanytls\n25876\n", selector.Load())) || strings.Contains(msg, "shared-token") {
			t.Error("incorrect scope")
			return
		}
		var verified, bearer bool
		filepath.WalkDir(dir, func(p string, d os.DirEntry, e error) error {
			if e != nil || d.IsDir() {
				return e
			}
			si, _ := d.Info()
			raw, _ := os.ReadFile(p)
			if si.Mode().Perm()&0077 != 0 || strings.Contains(msg, string(raw)) {
				t.Error("unprotected state")
			}
			if fmt.Sprintf("%x", sha256.Sum256(raw)) == in["device"] {
				bearer = true
				return nil
			}
			seed, _ := hex.DecodeString(string(raw))
			if len(seed) == 32 {
				pub := ed25519.NewKeyFromSeed(seed).Public().(ed25519.PublicKey)
				verified = verified || ed25519.Verify(pub, []byte(msg), sig)
			}
			return nil
		})
		if !verified || !bearer {
			t.Error("need separate signing and V4 identities")
		}
		seen <- fmt.Sprint(in["device"])
	}))
	defer h.Close()
	c := &config.Config{Panel: config.PanelConfig{URL: h.URL + "/tenant/", NodeID: 915, Token: "shared-token", NodeType: "anytls"}}
	c.Kernel.Type = "singbox"
	c.Kernel.ConfigDir = dir
	attempt := func() string {
		s := New(c.Kernel)
		s.AttachShared(c, nil)
		if !s.SharedFrontEnabled(&model.NodeSpec{Protocol: "anytls", ServerPort: 25876}) {
			t.Fatal("ordinary node has no signed consent channel")
		}
		f := s.shared
		f.start(25876, nil, "")
		defer f.stop()
		select {
		case digest := <-seen:
			return digest
		case <-time.After(3 * time.Second):
			t.Fatal("no report")
		}
		return ""
	}
	first := attempt()
	if attempt() != first {
		t.Fatal("restart changed identity")
	}
	c.Panel.NodeID++
	selector.Add(1)
	if attempt() == first {
		t.Fatal("identity reused across nodes")
	}
}
