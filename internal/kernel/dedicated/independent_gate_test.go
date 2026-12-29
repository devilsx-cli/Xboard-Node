package dedicated

import (
	"encoding/base64"
	"encoding/json"
	cfg "github.com/cedar2025/xboard-node/internal/config"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestIndependentOnlySupportedFixed(t *testing.T) {
	d := t.TempDir()
	c := fixture(filepath.Join(d, "journal"))
	c.Independent = true
	c.SnapshotKey = strings.Repeat("a", 64)
	ss := ssConfig{Listen: "127.0.0.1:8444", Target: "127.0.0.1:8443", SnapshotURL: c.SnapshotURL, SnapshotKey: c.SnapshotKey, ServerKey: base64.StdEncoding.EncodeToString([]byte("test-only-16byte"))}
	for flag, input := range map[string]any{"XBOARD_DEDICATED_FILE": c, "XBOARD_DEDICATED_SS_FILE": ss} {
		p := filepath.Join(d, flag)
		b, _ := json.Marshal(input)
		if err := os.WriteFile(p, b, 0600); err != nil {
			t.Fatal(err)
		}
		t.Setenv(flag, p)
	}
	panel := cfg.PanelConfig{URL: "https://tenant.test/", NodeID: 7, NodeType: "shadowsocks", Token: "ordinary"}
	for _, name := range []string{"singbox", "xray"} {
		_, err := Bind(t.Context(), []*cfg.Config{{Panel: panel, Kernel: cfg.KernelConfig{Type: name}}})
		if (err == nil) != (name == "singbox") {
			t.Error("unexpected V4 standby capability", name)
		}
	}
}
