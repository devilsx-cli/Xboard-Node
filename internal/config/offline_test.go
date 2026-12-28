package config

import (
	"testing"

	"gopkg.in/yaml.v3"
)

func TestOfflineConfig(t *testing.T) {
	const panel = "kernel: {type: singbox}\npanel: {url: 'https://example.invalid/tenant', token: fixture, node_id: 7}\n"
	for _, tc := range []struct {
		body string
		ok   bool
	}{
		{"", true},
		{"offline: {max_age: 24h, state_dir: /private/state, key_file: /private/key}", true},
		{"offline: {max_age: 24h1s, state_dir: /private/state, key_file: /private/key}", false},
		{"offline: {max_age: -1s, state_dir: /private/state, key_file: /private/key}", false},
		{"offline: {max_age: 0s, state_dir: /private/state, key_file: /private/key}", false},
		{"offline: {max_age: 1h, state_dir: state, key_file: /private/key}", false},
		{"offline: {max_age: 1h, state_dir: /private/state}", false},
		{"offline: {max_age: 1h, state_dir: /private/state, key_file: /private/key}\nmachine: {machine_id: 9, token: fixture}", false},
	} {
		var c Config
		err := yaml.Unmarshal([]byte(panel+tc.body), &c)
		if err == nil {
			err = c.validate()
		}
		if (err == nil) != tc.ok {
			t.Errorf("configuration %q: error %v; want valid=%v", tc.body, err, tc.ok)
		}
	}
}
