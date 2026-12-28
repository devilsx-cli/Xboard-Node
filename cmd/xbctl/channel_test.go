package main

import (
	"os"
	"os/exec"
	"strings"
	"testing"
)

func TestUpgradeHelp(t *testing.T) {
	if os.Getenv("XB_HELP_TEST") == "yes" {
		printUsage()
		return
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestUpgradeHelp$")
	cmd.Env = append(os.Environ(), "XB_HELP_TEST=yes")
	out, err := cmd.CombinedOutput()
	if err != nil || !strings.Contains(string(out), "upgrade [stable|dev]") || !strings.Contains(string(out), "dx-1.15.0-dev") {
		t.Fatal("missing upgrade channels")
	}
}

func TestReleaseDefaults(t *testing.T) {
	if defaultReleaseVersion != "dev" {
		t.Fatalf("default release must stay on the original dev tag, got %s", defaultReleaseVersion)
	}
}

func TestUpgradeTag(t *testing.T) {
	for _, tc := range []struct {
		args []string
		want string
	}{
		{nil, "dev"}, {[]string{"stable"}, "dev"}, {[]string{"dev"}, "dx-1.15.0-dev"},
		{[]string{"--version", "dev"}, "dev"}, {[]string{"--version", "stable"}, "dev"},
		{[]string{"--version", "dx-1.15.0-dev"}, "dx-1.15.0-dev"},
		{[]string{"stable", "dev"}, ""}, {[]string{"deev"}, ""}, {[]string{"--version"}, ""},
	} {
		got, err := upgradeTag(tc.args)
		if got != tc.want || (err != nil) != (tc.want == "") {
			t.Errorf("%q: tag %q err %v", tc.args, got, err)
		}
	}
}

func TestLegacyAssetRejected(t *testing.T) {
	path := t.TempDir() + "/untrusted"
	if err := os.WriteFile(path, []byte("wrong"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"xboard-node-linux-amd64", "xbctl-linux-arm64", "unknown"} {
		if verifyLegacyAsset(path, name) == nil {
			t.Fatal("accepted wrong legacy digest")
		}
	}
}
