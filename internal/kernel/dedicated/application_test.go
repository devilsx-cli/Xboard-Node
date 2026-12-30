package dedicated

import (
	"context"
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	cfg "github.com/cedar2025/xboard-node/internal/config"
)

func TestOrdinaryApplication(t *testing.T) {
	const credential = "only-in-local-test-config"
	var base string
	var pubs = make(chan string, 2)
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		if r.Method != "POST" || r.URL.RequestURI() != "/tenant/api/v1/dedicated-exit/ordinary/report" || strings.Contains(string(raw)+fmt.Sprint(r.Header), credential) {
			t.Error("wrong scope or credential disclosed")
		}
		var in map[string]any
		if json.Unmarshal(raw, &in) != nil || len(in) != 9 {
			t.Error("legacy signed body changed")
		}
		pub := r.Header.Get("X-Dedicated-Public")
		key, _ := hex.DecodeString(pub)
		sig := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		signature, _ := hex.DecodeString(sig)
		mac := hmac.New(sha256.New, []byte(credential))
		fmt.Fprintf(mac, "dx-apply-v1\n%s\n%s", pub, sig)
		msg := fmt.Sprintf("dx-ordinary-v1\n%s\n915\nfront\nanytls-ech\n24009\n%s\n%.0f\n%s", base, in["device"], in["issued_at"], in["nonce"])
		if len(key) != ed25519.PublicKeySize || !ed25519.Verify(key, []byte(msg), signature) || r.Header.Get("X-Dedicated-Auth") != hex.EncodeToString(mac.Sum(nil)) {
			t.Error("missing authenticated, signed application")
		}
		pubs <- pub
		json.NewEncoder(w).Encode(map[string]any{"version": 1, "nonce": in["nonce"], "state": "pending"})
	}))
	defer srv.Close()
	old := usageClient
	usageClient = srv.Client()
	defer func() { usageClient = old }()
	base = srv.URL + "/tenant"
	c := &cfg.Config{}
	c.Panel.URL = base + "/"
	c.Panel.NodeID = 915
	c.Panel.Token = credential
	c.Kernel.Type = "singbox"
	c.Kernel.ConfigDir = t.TempDir()
	for range 2 {
		m := OrdinaryFront(c)
		if m == nil {
			t.Fatal("eligible ordinary node missing")
		}
		m.proto = "anytls-ech"
		device, err := m.device()
		if err != nil {
			t.Fatal(err)
		}
		if d, e := m.report(context.Background(), 24009, device); e == nil || d.Grant != "" || d.Gateway != 0 {
			t.Fatal("application must never install a role")
		}
	}
	if len(pubs) != 2 || <-pubs != <-pubs {
		t.Error("identity not reused")
	}
}

// No real network or wall-clock sleeps: exercise the actual supervisor ticker.
type ordinaryTransport func(*http.Request) (*http.Response, error)

func (fn ordinaryTransport) RoundTrip(r *http.Request) (*http.Response, error) { return fn(r) }

func TestOrdinaryApplicationBackoff(t *testing.T) {
	m := &Machine{ordinary: true, base: "https://panel.test", node: 915, role: "front", token: "test", dir: t.TempDir() + "/identity", proto: "vless"}
	synctest.Test(t, func(t *testing.T) {
		old := usageClient
		defer func() { usageClient = old }()
		var calls []int
		start := time.Now()
		usageClient = &http.Client{Transport: ordinaryTransport(func(r *http.Request) (*http.Response, error) {
			sec := int(time.Since(start) / time.Second)
			calls = append(calls, sec)
			if sec < 6 {
				return nil, io.EOF
			}
			if sec < 18 {
				return &http.Response{StatusCode: 404, Body: http.NoBody}, nil
			}
			if sec < 42 {
				return &http.Response{StatusCode: 401, Body: http.NoBody}, nil
			}
			var in map[string]any
			if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
				t.Error(err)
			}
			raw, _ := json.Marshal(map[string]any{"version": 1, "nonce": in["nonce"], "state": "pending"})
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(string(raw)))}, nil
		})}
		ctx, cancel := context.WithTimeout(context.Background(), 49*time.Second)
		defer cancel()
		m.supervise(ctx, 24009, func(context.Context, decision, string) { t.Error("unapproved runtime") })
		if fmt.Sprint(calls) != "[0 6 18 42 48]" {
			t.Fatalf("missing backoff/reset: %v", calls)
		}
	})
}
