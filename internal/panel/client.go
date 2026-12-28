package panel

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/nlog"
	"github.com/go-viper/mapstructure/v2"
)

const legacyAPI = "/api/v1/server/UniProxy/"

var (
	trafficMapPool = sync.Pool{New: func() interface{} { return make(map[string][2]int64) }}
	aliveMapPool   = sync.Pool{New: func() interface{} { return make(map[string][]string) }}
	onlineMapPool  = sync.Pool{New: func() interface{} { return make(map[string]int) }}
)

// Client communicates with the Xboard panel API.
// When machineID > 0 the client uses machine-level authentication
// (machine_id + token) instead of the legacy (token + node_type) scheme.
type Client struct {
	onDenied   func()
	claim      func(bool) error
	baseURL    string
	token      string
	nodeID     int
	nodeType   string
	machineID  int
	httpClient *http.Client

	configETag string
	userETagMu sync.Mutex
	userETag   string
	legacyREST atomic.Bool

	apiSuccess atomic.Uint64
	apiFailure atomic.Uint64
}

// NewClient creates a new panel API client.
func NewClient(cfg config.PanelConfig) *Client {
	return &Client{
		baseURL:   strings.TrimRight(cfg.URL, "/"),
		token:     cfg.Token,
		nodeID:    cfg.NodeID,
		nodeType:  cfg.NodeType,
		machineID: cfg.MachineID,
		httpClient: &http.Client{
			Timeout: 30 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:        10,
				MaxIdleConnsPerHost: 10,
				IdleConnTimeout:     90 * time.Second,
			},
		},
	}
}

// ForNode returns a new client bound to a specific node_id, sharing the
// same base URL, auth and HTTP transport. ETags and metric counters start fresh.
func (c *Client) ForNode(nodeID int) *Client {
	return &Client{
		baseURL:    c.baseURL,
		token:      c.token,
		nodeID:     nodeID,
		nodeType:   c.nodeType,
		machineID:  c.machineID,
		httpClient: c.httpClient,
	}
}

// ResetConfigETag clears the cached config ETag so the next GetConfig call
// returns a full response instead of 304. Used by machine mode after a
// pre-fetch to probe the transport type.
func (c *Client) ResetConfigETag() {
	c.configETag = ""
}

// Handshake calls the new v2 API to get WS config + initial data in one shot.
func (c *Client) Handshake() (*HandshakeResponse, error) {
	resp, err := c.doRequest("POST", "/api/v2/server/handshake", nil, "")
	if err != nil {
		return nil, fmt.Errorf("handshake: %w", err)
	}
	defer drainAndClose(resp.Body)

	if resp.StatusCode != http.StatusOK {
		if c.machineID == 0 && missingEndpoint(resp.StatusCode) {
			c.legacyREST.Store(true)
			return &HandshakeResponse{}, nil
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, &apiStatusError{code: resp.StatusCode, body: string(body)}
	}

	var hs HandshakeResponse
	var raw json.RawMessage
	if err := decodeOne(resp.Body, &raw); err != nil {
		return nil, fmt.Errorf("decode handshake: %w", err)
	}
	if c.onDenied != nil {
		if err := c.checkResult(raw, ""); err != nil {
			return nil, err
		}
	}
	if err := json.Unmarshal(raw, &hs); err != nil {
		return nil, fmt.Errorf("decode handshake: %w", err)
	}
	c.legacyREST.Store(false)
	return &hs, nil
}

// Report sends consolidated traffic + alive + status data to the panel.
// The optional metrics map allows the node to submit richer telemetry
// (active connections, per-core CPU, GC stats, limiter hits, etc.)
// without changing the core schema of status.
func (c *Client) Report(reportID, confirmedReportID string, traffic map[int][2]int64, alive map[int][]string, online map[int]int,
	cpu float64, mem, swap, disk [2]uint64,
	metrics map[string]interface{},
) error {
	legacy := c.machineID == 0 && c.legacyREST.Load()
	if c.claim != nil && len(traffic) > 0 {
		if err := c.claim(legacy); err != nil {
			return err
		}
	}
	if legacy {
		return c.reportLegacy(traffic, alive, cpu, mem, swap, disk)
	}
	payload := make(map[string]interface{})
	if confirmedReportID != "" {
		payload["confirmed_report_id"] = confirmedReportID
	}

	if len(traffic) > 0 {
		if reportID != "" {
			payload["report_id"] = reportID
		}
		t := trafficMapPool.Get().(map[string][2]int64)
		for uid, d := range traffic {
			t[strconv.Itoa(uid)] = d
		}
		payload["traffic"] = t
		defer func() {
			for k := range t {
				delete(t, k)
			}
			trafficMapPool.Put(t)
		}()
	}

	if len(alive) > 0 {
		a := aliveMapPool.Get().(map[string][]string)
		for uid, ips := range alive {
			a[strconv.Itoa(uid)] = ips
		}
		payload["alive"] = a
		defer func() {
			for k := range a {
				delete(a, k)
			}
			aliveMapPool.Put(a)
		}()
	}

	if len(online) > 0 {
		o := onlineMapPool.Get().(map[string]int)
		for uid, count := range online {
			o[strconv.Itoa(uid)] = count
		}
		payload["online"] = o
		defer func() {
			for k := range o {
				delete(o, k)
			}
			onlineMapPool.Put(o)
		}()
	}

	status := map[string]interface{}{
		"cpu":  cpu,
		"mem":  map[string]interface{}{"total": mem[0], "used": mem[1]},
		"swap": map[string]interface{}{"total": swap[0], "used": swap[1]},
		"disk": map[string]interface{}{"total": disk[0], "used": disk[1]},
	}
	payload["status"] = status

	if len(metrics) > 0 {
		payload["metrics"] = metrics
	}

	err := c.postJSON("/api/v2/server/report", payload)
	var responseError *apiStatusError
	// Optional monitoring must not strand a traffic batch at a proxy body limit.
	// Preserve both report IDs and all billing data on the single smaller retry.
	if _, ok := metrics["dynamic_limits"]; ok && errors.As(err, &responseError) && responseError.code == http.StatusRequestEntityTooLarge {
		smaller := maps.Clone(metrics)
		delete(smaller, "dynamic_limits")
		smaller["dynamic_limits_omitted"] = true
		payload["metrics"] = smaller
		err = c.postJSON("/api/v2/server/report", payload)
	}
	if c.machineID == 0 && c.claim == nil && errors.As(err, &responseError) && missingEndpoint(responseError.code) {
		c.legacyREST.Store(true)
		return c.reportLegacy(traffic, alive, cpu, mem, swap, disk)
	}
	return err
}

func missingEndpoint(status int) bool {
	return status == http.StatusNotFound || status == http.StatusMethodNotAllowed
}

func (c *Client) reportLegacy(traffic map[int][2]int64, alive map[int][]string,
	cpu float64, mem, swap, disk [2]uint64,
) error {
	if err := c.PushTraffic(traffic); err != nil {
		return err
	}
	// The traffic request has already committed. Auxiliary failures must not
	// trigger a replay because the v1 endpoint has no batch deduplication.
	for _, err := range []error{c.PushAlive(alive), c.PushStatus(cpu, mem, swap, disk)} {
		if err != nil {
			var status *apiStatusError
			if !errors.As(err, &status) || !missingEndpoint(status.code) {
				nlog.Core().Debug("optional legacy panel report failed", "error", err)
			}
		}
	}
	return nil
}

// decodeWeakRaw decodes an interface (from JSON map) into a struct using weak type conversion.
func decodeWeakRaw(input map[string]interface{}, output interface{}) error {
	config := &mapstructure.DecoderConfig{
		Metadata:         nil,
		Result:           output,
		WeaklyTypedInput: true,
		TagName:          "json",
		DecodeHook: mapstructure.ComposeDecodeHookFunc(
			func(f, t reflect.Type, v interface{}) (interface{}, error) {
				// Handle []interface{} -> StringOrArray
				if t == reflect.TypeOf(StringOrArray("")) && f.Kind() == reflect.Slice {
					arr, _ := v.([]interface{})
					var strs []string
					for _, x := range arr {
						if s, ok := x.(string); ok {
							strs = append(strs, s)
						}
					}
					return StringOrArray(strings.Join(strs, "\n")), nil
				}
				return v, nil
			},
			mapstructure.StringToSliceHookFunc(","),
		),
	}
	decoder, _ := mapstructure.NewDecoder(config)
	return decoder.Decode(input)
}

// configPath returns the API path for config fetching.
// Machine mode uses the v2 endpoint; legacy mode uses the v1 UniProxy endpoint.
func (c *Client) configPath() string {
	if c.machineID > 0 {
		return "/api/v2/server/config"
	}
	return legacyAPI + "config"
}

// userPath returns the API path for user fetching.
func (c *Client) userPath() string {
	if c.machineID > 0 {
		return "/api/v2/server/user"
	}
	return legacyAPI + "user"
}

// GetConfig fetches node configuration. Returns nil if not modified (304).
func (c *Client) GetConfig() (*NodeConfig, error) {
	resp, err := c.doRequest("GET", c.configPath(), nil, c.configETag)
	if err != nil {
		return nil, fmt.Errorf("get config: %w", err)
	}
	defer drainAndClose(resp.Body)

	if resp.StatusCode == http.StatusNotModified {
		return nil, nil
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, &apiStatusError{code: resp.StatusCode, body: string(body)}
	}

	var raw map[string]interface{}
	if err := decodeOne(resp.Body, &raw); err != nil {
		return nil, fmt.Errorf("decode raw config: %w", err)
	}

	if c.onDenied != nil {
		if err := c.checkEnvelope(raw["code"], raw["status"], raw["error"], raw["success"], raw["message"]); err != nil {
			return nil, err
		}
	}
	var cfg NodeConfig
	// Use mapstructure for weak type conversion (string -> int, bool -> string, etc.)
	if err := decodeWeakRaw(raw, &cfg); err != nil {
		return nil, fmt.Errorf("weak decode config: %w", err)
	}

	// Basic validation
	if c.onDenied != nil {
		if cfg.NodeID != 0 && cfg.NodeID != c.nodeID {
			c.onDenied()
			return nil, errors.New("config: node identity mismatch")
		}
		if cfg.ServerPort < 1 || cfg.ServerPort > 65535 {
			return nil, errors.New("config: invalid port")
		}
	}
	if cfg.Protocol == "" && c.machineID == 0 && c.legacyREST.Load() {
		cfg.Protocol = c.nodeType
	}
	if cfg.Protocol == "" {
		return nil, fmt.Errorf("invalid config: missing protocol")
	}

	if etag := resp.Header.Get("ETag"); etag != "" {
		c.configETag = etag
	}
	return &cfg, nil
}

// GetUsers fetches available users. Returns nil if not modified (304).
func (c *Client) GetUsers() ([]User, error) {
	c.userETagMu.Lock()
	etag := c.userETag
	c.userETagMu.Unlock()
	resp, err := c.doRequest("GET", c.userPath(), nil, etag)
	if err != nil {
		return nil, fmt.Errorf("get users: %w", err)
	}
	defer drainAndClose(resp.Body)

	if resp.StatusCode == http.StatusNotModified {
		return nil, nil
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, &apiStatusError{code: resp.StatusCode, body: string(body)}
	}

	var usersResp struct {
		UsersResponse
		NodeID  int   `json:"node_id"`
		Code    any   `json:"code"`
		Status  any   `json:"status"`
		Error   any   `json:"error"`
		Message any   `json:"message"`
		Success *bool `json:"success"`
	}
	if err := decodeOne(resp.Body, &usersResp); err != nil {
		return nil, fmt.Errorf("decode users: %w", err)
	}
	if c.onDenied != nil && usersResp.NodeID != 0 && usersResp.NodeID != c.nodeID {
		c.onDenied()
		return nil, errors.New("users: node identity mismatch")
	}
	if c.onDenied != nil {
		var success any
		if usersResp.Success != nil {
			success = *usersResp.Success
		}
		if err := c.checkEnvelope(usersResp.Code, usersResp.Status, usersResp.Error, success, usersResp.Message); err != nil {
			return nil, err
		}
	}
	if usersResp.Users == nil || failedEnvelope(usersResp.Error, usersResp.Success) {
		return nil, errors.New("invalid user response")
	}

	if etag := resp.Header.Get("ETag"); etag != "" {
		c.userETagMu.Lock()
		c.userETag = etag
		c.userETagMu.Unlock()
	}
	return usersResp.Users, nil
}

// PushTraffic submits per-user traffic data
func (c *Client) PushTraffic(data map[int][2]int64) error {
	if len(data) == 0 {
		return nil
	}
	payload := make(map[string]interface{}, len(data))
	for uid, traffic := range data {
		payload[strconv.Itoa(uid)] = traffic
	}
	return c.postJSON(legacyAPI+"push", payload)
}

// PushAlive submits online user IPs
func (c *Client) PushAlive(data map[int][]string) error {
	if len(data) == 0 {
		return nil
	}
	payload := make(map[string]interface{}, len(data))
	for uid, ips := range data {
		payload[strconv.Itoa(uid)] = ips
	}
	return c.postJSON(legacyAPI+"alive", payload)
}

// PushStatus submits system status to the panel
func (c *Client) PushStatus(cpu float64, mem, swap, disk [2]uint64) error {
	payload := map[string]interface{}{
		"cpu":  cpu,
		"mem":  map[string]interface{}{"total": mem[0], "used": mem[1]},
		"swap": map[string]interface{}{"total": swap[0], "used": swap[1]},
		"disk": map[string]interface{}{"total": disk[0], "used": disk[1]},
	}
	return c.postJSON(legacyAPI+"status", payload)
}

// ResetETags clears cached ETags, forcing full responses
func (c *Client) ResetETags() {
	c.configETag = ""
	c.ResetUserETag()
}

func (c *Client) ResetUserETag() {
	c.userETagMu.Lock()
	c.userETag = ""
	c.userETagMu.Unlock()
}

// GetMachineNodes fetches the list of active nodes bound to this machine.
func (c *Client) GetMachineNodes() (*MachineNodesResponse, error) {
	resp, err := c.doRequest("POST", "/api/v2/server/machine/nodes", nil, "")
	if err != nil {
		return nil, fmt.Errorf("get machine nodes: %w", err)
	}
	defer drainAndClose(resp.Body)

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("machine nodes status %d: %s", resp.StatusCode, body)
	}

	var out MachineNodesResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("decode machine nodes: %w", err)
	}
	return &out, nil
}

// ReportMachineStatus sends machine-level load metrics to the panel.
// netIn/netOut are bytes/sec; negative values mean "unavailable" (first sample).
func (c *Client) ReportMachineStatus(cpu float64, mem, swap, disk [2]uint64, netIn, netOut float64) error {
	payload := map[string]interface{}{
		"cpu":  cpu,
		"mem":  map[string]interface{}{"total": mem[0], "used": mem[1]},
		"swap": map[string]interface{}{"total": swap[0], "used": swap[1]},
		"disk": map[string]interface{}{"total": disk[0], "used": disk[1]},
	}
	if netIn >= 0 && netOut >= 0 {
		payload["net"] = map[string]interface{}{"in_speed": netIn, "out_speed": netOut}
	}
	return c.postJSON("/api/v2/server/machine/status", payload)
}

// injectAuth writes authentication fields into a payload map.
func (c *Client) injectAuth(m map[string]interface{}) {
	m["token"] = c.token
	if c.machineID > 0 {
		m["machine_id"] = c.machineID
		if c.nodeID > 0 {
			m["node_id"] = c.nodeID
		}
	} else {
		m["node_id"] = c.nodeID
		if c.nodeType != "" {
			m["node_type"] = c.nodeType
		}
	}
}

// authQuery builds URL query parameters for GET requests.
func (c *Client) authQuery() url.Values {
	q := url.Values{}
	q.Set("token", c.token)
	if c.machineID > 0 {
		q.Set("machine_id", strconv.Itoa(c.machineID))
		if c.nodeID > 0 {
			q.Set("node_id", strconv.Itoa(c.nodeID))
		}
	} else {
		q.Set("node_id", strconv.Itoa(c.nodeID))
		if c.nodeType != "" {
			q.Set("node_type", c.nodeType)
		}
	}
	return q
}

type apiStatusError struct {
	code int
	body string
}

func (e *apiStatusError) Error() string {
	return fmt.Sprintf("status %d", e.code)
}

// postJSON authenticates v2 requests in the body and v1 requests in the URL.
func (c *Client) postJSON(path string, payload map[string]interface{}) error {
	if !strings.HasPrefix(path, legacyAPI) {
		c.injectAuth(payload)
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal: %w", err)
	}

	resp, err := c.doRequest("POST", path, body, "")
	if err != nil {
		return fmt.Errorf("post %s: %w", path, err)
	}
	defer drainAndClose(resp.Body)

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return &apiStatusError{code: resp.StatusCode, body: string(respBody)}
	}
	if c.onDenied != nil && resp.StatusCode != http.StatusNoContent {
		data, err := io.ReadAll(io.LimitReader(resp.Body, (1<<20)+1))
		if err != nil {
			return err
		}
		if len(data) > 1<<20 {
			return errors.New("oversized report acknowledgement")
		}
		if len(data) > 0 {
			id, _ := payload["report_id"].(string)
			if err := c.checkResult(data, id); err != nil {
				return err
			}
		}
	}
	c.apiSuccess.Add(1)
	return nil
}

func (c *Client) doRequest(method, path string, body []byte, ifNoneMatch string) (*http.Response, error) {
	fullURL := c.baseURL + path
	if method == "GET" || strings.HasPrefix(path, legacyAPI) {
		fullURL += "?" + c.authQuery().Encode()
	}

	var bodyReader io.Reader
	if body != nil {
		bodyReader = bytes.NewReader(body)
	} else if method != "GET" {
		authOnly := make(map[string]interface{})
		c.injectAuth(authOnly)
		merged, _ := json.Marshal(authOnly)
		bodyReader = bytes.NewReader(merged)
	}

	req, err := http.NewRequest(method, fullURL, bodyReader)
	if err != nil {
		return nil, err
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if ifNoneMatch != "" {
		req.Header.Set("If-None-Match", ifNoneMatch)
	}

	nlog.Core().Debug("panel request", "method", method, "path", path)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		c.apiFailure.Add(1)
		var requestErr *url.Error
		if errors.As(err, &requestErr) {
			// In v1 the query includes credentials. Callers already identify the
			// endpoint, so only return the transport failure.
			return nil, requestErr.Err
		}
		return nil, err
	}

	if c.onDenied != nil && (deniedStatus(resp.StatusCode) || (resp.StatusCode == 404 && (path == c.userPath() || path == c.configPath()))) {
		c.onDenied()
	}
	if resp.StatusCode >= 200 && resp.StatusCode < 400 {
		c.apiSuccess.Add(1)
	} else {
		c.apiFailure.Add(1)
	}

	nlog.Core().Debug("panel response", "method", method, "path", path, "status", resp.StatusCode)
	return resp, nil
}

// drainAndClose reads any remaining bytes (up to 512B) and closes the body.
// This allows the HTTP transport to reuse the underlying TCP connection.
func drainAndClose(body io.ReadCloser) {
	io.CopyN(io.Discard, body, 512)
	body.Close()
}

// APIMetrics holds aggregated API call statistics.
type APIMetrics struct {
	Success uint64
	Failure uint64
}

// SnapshotMetrics returns a snapshot of API metrics.
func (c *Client) SnapshotMetrics() APIMetrics {
	return APIMetrics{
		Success: c.apiSuccess.Load(),
		Failure: c.apiFailure.Load(),
	}
}

func failedEnvelope(problem any, success *bool) bool {
	return (success != nil && !*success) || (problem != nil && problem != false && problem != "")
}

func decodeOne(r io.Reader, value any) error {
	d := json.NewDecoder(r)
	if err := d.Decode(value); err != nil {
		return err
	}
	if d.Decode(new(json.RawMessage)) != io.EOF {
		return errors.New("trailing JSON")
	}
	return nil
}

// Unavailable deliberately excludes TLS verification, client errors, malformed
// responses and configuration validation failures. None proves an outage.
func Unavailable(err error) bool {
	var status *apiStatusError
	if errors.As(err, &status) {
		return status.code == 408 || status.code == 429 || status.code >= 500
	}
	var op *net.OpError
	var timeout net.Error
	return errors.As(err, &op) || (errors.As(err, &timeout) && timeout.Timeout()) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

func deniedStatus(code int) bool {
	switch code {
	case 400, 401, 403, 410, 419, 422:
		return true
	}
	return false
}

// Guard is installed once before starting an opt-in ordinary node. Never
// redirect credential-bearing requests or treat gateway HTML as authority.
func (c *Client) Guard(denied func(), claim func(bool) error) {
	c.claim = claim
	c.onDenied = denied
	c.httpClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
}

func (c *Client) checkResult(data []byte, reportID string) error {
	var raw map[string]any
	if err := json.Unmarshal(data, &raw); err != nil || raw == nil {
		return errors.New("invalid panel acknowledgement")
	}
	if err := c.checkEnvelope(raw["code"], raw["status"], raw["error"], raw["success"], raw["message"]); err != nil {
		return err
	}
	if id := raw["node_id"]; id != nil && fmt.Sprint(id) != "0" && fmt.Sprint(id) != strconv.Itoa(c.nodeID) {
		c.onDenied()
		return errors.New("panel acknowledgement: node identity mismatch")
	}
	// Old servers acknowledge by HTTP status alone. An explicit report
	// receipt, when present, must belong to the frozen batch being sent.
	if receipt, ok := raw["report_id"]; ok && reportID != "" && receipt != reportID {
		return errors.New("panel acknowledgement: unrelated report")
	}
	if raw["data"] == false || raw["ok"] == false {
		return errors.New("negative panel acknowledgement")
	}
	return nil
}

// Some panels encode an authentication failure in an HTTP 200 error
// object rather than the status. Match explicit signals, not substrings
// of arbitrary gateway errors or free-form messages.
func (c *Client) checkEnvelope(code, status, problem, success, message any) error {
	nested, _ := problem.(map[string]any)
	for _, v := range []any{code, status, problem, message, nested["code"], nested["status"], nested["message"]} {
		switch v.(type) {
		case string, float64, int:
		default:
			continue
		}
		switch strings.ToLower(strings.TrimSpace(fmt.Sprint(v))) {
		case "401", "403", "410", "419", "unauthorized", "unauthenticated", "forbidden", "auth.failed", "auth.failure", "auth.error", "auth.denied", "auth.revoked", "invalid token", "invalid node token":
			c.onDenied()
			return errors.New("panel authorization denied")
		}
	}
	for _, value := range []any{code, status} {
		switch strings.ToLower(fmt.Sprint(value)) {
		case "error", "failed", "fail", "false":
			return errors.New("negative panel response")
		}
		if n, err := strconv.Atoi(fmt.Sprint(value)); err == nil && n >= 400 {
			return errors.New("panel error response")
		}
	}
	if success == false || failedEnvelope(problem, nil) {
		return errors.New("negative panel response")
	}
	return nil
}
