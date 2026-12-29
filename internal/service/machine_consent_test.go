package service

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/model"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestNativeMachineEmptySS(t *testing.T) {
	raw := make([]byte, 16)
	rand.Read(raw)
	seen := make(chan bool, 2)
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var a map[string]any
		if r.URL.Path != "/api/v1/dedicated-exit/machine/report" || json.NewDecoder(r.Body).Decode(&a) != nil {
			t.Error("fixed ran without approval")
			return
		}
		seen <- a["role"] == "fixed" && a["protocol"] == "shadowsocks"
		w.WriteHeader(404)
	}))
	defer h.Close()
	cfg := &config.Config{Machine: &config.MachineConfig{MachineID: 108, Token: hex.EncodeToString(raw)}}
	cfg.Panel.URL = h.URL
	cfg.Kernel.Type = "singbox"
	cfg.Kernel.ConfigDir = t.TempDir()
	c := cfg.ExpandMachineNode(8, "shadowsocks")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := New(c)
	s.lastConfig = &model.NodeSpec{Protocol: "shadowsocks", Cipher: "2022-blake3-aes-128-gcm", ListenIP: "127.0.0.1", ServerPort: 25878}
	s.applyUserUpdate(ctx, nil, "")
	select {
	case ok := <-seen:
		if !ok {
			t.Fatal("wrong role")
		}
	case <-time.After(time.Second):
		t.Fatal("no fixed capability for ordinary machine with zero users")
	}
	if s.kernel.IsRunning() {
		t.Fatal("empty ordinary kernel must stay stopped")
	}
}
