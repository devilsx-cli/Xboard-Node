// Package syncapi implements the dedicated commands' private snapshot transport.
package syncapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

var rejected = errors.New("dedicated request rejected")
var temporary = errors.New("dedicated control temporarily unavailable")
var client = &http.Client{
	Timeout:       4 * time.Second,
	Transport:     &http.Transport{IdleConnTimeout: time.Minute},
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

func Get(ctx context.Context, endpoint, key string, out any) error {
	return get(ctx, endpoint, key, out, -1, "")
}

func GetSharedFront(ctx context.Context, endpoint, key string, out any, connections int64) error {
	if connections < 0 || key == "" {
		return rejected
	}
	return get(ctx, endpoint, key, out, connections, "shared-reality-dual-v2")
}

func get(ctx context.Context, endpoint, key string, out any, connections int64, capability string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return rejected
	}
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	if connections >= 0 {
		req.Header.Set("X-Dedicated-Capability", capability)
		req.Header.Set("X-Dedicated-Connections", strconv.FormatInt(connections, 10))
	}
	req.Header.Set("Accept", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		var network *net.OpError
		if ctx.Err() == nil && (errors.As(err, &network) || errors.Is(err, io.EOF) || errors.Is(err, context.DeadlineExceeded)) {
			return temporary
		}
		return rejected
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		if resp.Header.Get("Retry-After") == "" {
			switch resp.StatusCode {
			case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
				return temporary
			}
		}
		return rejected
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20+1))
	if err != nil || len(body) > 4<<20 {
		return rejected
	}
	if key != "" {
		return StrictJSON(body, out)
	}
	return json.Unmarshal(body, out)
}

func Endpoint(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.User != nil || u.Hostname() == "" || u.Fragment != "" || u.RawQuery != "" || u.ForceQuery {
		return false
	}
	return u.Scheme == "https" || (u.Scheme == "http" && net.ParseIP(u.Hostname()).IsLoopback())
}

// encoding/json otherwise merges duplicate fields, even across objects.
// Both the local configuration and v1 snapshot are closed schemas.
func StrictJSON(data []byte, out any) error {
	if !utf8.Valid(data) {
		return rejected
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if d.Decode(out) != nil || d.Decode(new(any)) != io.EOF {
		return rejected
	}
	d = json.NewDecoder(bytes.NewReader(data))
	return checkKeys(d)
}

func checkKeys(d *json.Decoder) error {
	v, e := d.Token()
	if e != nil || v == nil {
		return rejected
	}
	if v != json.Delim('{') && v != json.Delim('[') {
		return nil
	}
	seen := make(map[string]bool)
	for d.More() {
		if v == json.Delim('{') {
			k, e := d.Token()
			key, ok := k.(string)
			if e != nil || !ok || key != strings.ToLower(key) || seen[key] {
				return rejected
			}
			seen[key] = true
		}
		if checkKeys(d) != nil {
			return rejected
		}
	}
	_, e = d.Token()
	return e
}

// SnapshotMark is a denial-only watermark, never a source of authority.
// Access::snapshot and Front::heartbeat set the top-level expiry to
// server time + 60s. V2 cannot order arbitrary changes within one second;
// for a tie an explicit empty roster wins. Compare only validated snapshots.
type SnapshotMark struct {
	Expires int64
	Empty   bool
}

func (last SnapshotMark) Allows(next SnapshotMark) bool {
	return next.Expires > last.Expires || next.Expires == last.Expires && (!last.Empty || next.Empty)
}

// Poll handles timing only. pull must publish the withdrawal on failure
// before returning. One jittered probe per transient failure streak, never
// overlapping calls, never issuing a lease or changing the normal ticker.
func Poll(ctx context.Context, interval time.Duration, pull func() error) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	failed := false
	for ctx.Err() == nil {
		err := pull()
		var probe <-chan time.Time
		if err == temporary && !failed && interval >= 2*time.Second {
			probe = time.After(500*time.Millisecond + rand.N(250*time.Millisecond))
		}
		failed = err != nil
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-probe:
		}
	}
}
