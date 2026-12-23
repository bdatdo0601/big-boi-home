package ha

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// ErrTokenMissing is returned when an authenticated HA API call is attempted without HA_TOKEN.
var ErrTokenMissing = errors.New("Home Assistant token is not configured; complete onboarding and run `fleet plugin setup big-boi-home`")

const maxHARespBytes = 8 << 20

// State represents a Home Assistant entity state object from /api/states.
type State struct {
	EntityID    string         `json:"entity_id"`
	State       string         `json:"state"`
	Attributes  map[string]any `json:"attributes,omitempty"`
	LastChanged string         `json:"last_changed,omitempty"`
	LastUpdated string         `json:"last_updated,omitempty"`
}

// ServiceDomain describes a domain and its available services from /api/services.
type ServiceDomain struct {
	Domain   string                    `json:"domain"`
	Services map[string]map[string]any `json:"services"`
}

// ConfigSummary describes basic Home Assistant metadata from /api/config.
type ConfigSummary struct {
	LocationName string   `json:"location_name"`
	Version      string   `json:"version"`
	TimeZone     string   `json:"time_zone"`
	UnitSystem   any      `json:"unit_system,omitempty"`
	Components   []string `json:"components,omitempty"`
}

// ProbeResult captures unauthenticated HTTP reachability of Home Assistant.
type ProbeResult struct {
	Reachable     bool   `json:"reachable"`
	RootStatus    int    `json:"root_status,omitempty"`
	APIStatus     int    `json:"api_status,omitempty"`
	Authenticated bool   `json:"authenticated"`
	Error         string `json:"error,omitempty"`
}

// Client is a thin, vendor-agnostic Home Assistant REST client.
type Client struct {
	baseURL    string
	httpClient *http.Client

	mu    sync.RWMutex
	token string
}

// NewClient creates a Home Assistant REST client targeting baseURL.
func NewClient(baseURL, token string) *Client {
	clean := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if clean == "" {
		clean = "http://127.0.0.1:8123"
	}
	return &Client{
		baseURL: clean,
		httpClient: &http.Client{
			Timeout: 15 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		token: strings.TrimSpace(token),
	}
}

// BaseURL returns the normalized HA HTTP base URL.
func (c *Client) BaseURL() string {
	return c.baseURL
}

// HasToken reports whether a bearer token is configured.
func (c *Client) HasToken() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.token != ""
}

// SetToken updates the bearer token used for authenticated HA calls.
func (c *Client) SetToken(token string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.token = strings.TrimSpace(token)
}

func (c *Client) currentToken() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.token
}

// Scrub removes the configured bearer token from any string before logging or returning errors.
func (c *Client) Scrub(msg string) string {
	tok := c.currentToken()
	if tok == "" || msg == "" {
		return msg
	}
	return strings.ReplaceAll(msg, tok, "[REDACTED]")
}

// ProbeUnauthenticated checks whether Home Assistant is listening on / and /api/ without requiring a token.
func (c *Client) ProbeUnauthenticated(ctx context.Context) ProbeResult {
	var res ProbeResult
	rootCode, err := c.headOrGetStatus(ctx, "/", false)
	if err != nil {
		res.Error = c.Scrub(err.Error())
		return res
	}
	res.Reachable = true
	res.RootStatus = rootCode

	apiCode, err := c.headOrGetStatus(ctx, "/api/", c.HasToken())
	if err != nil {
		res.Error = c.Scrub(err.Error())
		return res
	}
	res.APIStatus = apiCode
	res.Authenticated = apiCode == http.StatusOK
	return res
}

func (c *Client) headOrGetStatus(ctx context.Context, reqPath string, withAuth bool) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+reqPath, nil)
	if err != nil {
		return 0, err
	}
	if withAuth {
		if tok := c.currentToken(); tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()
	return resp.StatusCode, nil
}

// CheckAPI verifies bearer authentication against GET /api/.
func (c *Client) CheckAPI(ctx context.Context) (string, error) {
	var out struct {
		Message string `json:"message"`
	}
	if err := c.doJSON(ctx, http.MethodGet, "/api/", nil, &out); err != nil {
		return "", err
	}
	return cmp.Or(out.Message, "API running."), nil
}

// GetConfig fetches Home Assistant instance metadata from GET /api/config.
func (c *Client) GetConfig(ctx context.Context) (ConfigSummary, error) {
	var out ConfigSummary
	err := c.doJSON(ctx, http.MethodGet, "/api/config", nil, &out)
	return out, err
}

// ListStates fetches all entity states from GET /api/states.
func (c *Client) ListStates(ctx context.Context) ([]State, error) {
	var out []State
	err := c.doJSON(ctx, http.MethodGet, "/api/states", nil, &out)
	return out, err
}

// GetState fetches a single entity state from GET /api/states/<entity_id>.
func (c *Client) GetState(ctx context.Context, entityID string) (State, error) {
	cleanID := strings.TrimSpace(entityID)
	if cleanID == "" || strings.Contains(cleanID, "/") {
		return State{}, fmt.Errorf("invalid entity_id %q", entityID)
	}
	var out State
	err := c.doJSON(ctx, http.MethodGet, "/api/states/"+url.PathEscape(cleanID), nil, &out)
	return out, err
}

// ListServices fetches available domains and services from GET /api/services.
func (c *Client) ListServices(ctx context.Context) ([]ServiceDomain, error) {
	var out []ServiceDomain
	err := c.doJSON(ctx, http.MethodGet, "/api/services", nil, &out)
	return out, err
}

// GetHistory fetches entity state history for the past `hours` hours from /api/history/period.
func (c *Client) GetHistory(ctx context.Context, entityID string, hours int) ([][]State, error) {
	cleanID := strings.TrimSpace(entityID)
	if cleanID == "" {
		return nil, errors.New("entity_id is required")
	}
	if hours <= 0 {
		hours = 24
	}
	if hours > 168 {
		hours = 168
	}
	start := time.Now().UTC().Add(-time.Duration(hours) * time.Hour).Format(time.RFC3339)
	endpoint := fmt.Sprintf("/api/history/period/%s?filter_entity_id=%s&minimal_response", url.PathEscape(start), url.QueryEscape(cleanID))
	var out [][]State
	err := c.doJSON(ctx, http.MethodGet, endpoint, nil, &out)
	return out, err
}

// CallService invokes POST /api/services/<domain>/<service> and returns modified states.
func (c *Client) CallService(ctx context.Context, domain, service string, payload map[string]any) ([]State, error) {
	cleanDomain := strings.ToLower(strings.TrimSpace(domain))
	cleanService := strings.ToLower(strings.TrimSpace(service))
	if cleanDomain == "" || cleanService == "" || strings.ContainsAny(cleanDomain+cleanService, "/\\ ") {
		return nil, fmt.Errorf("invalid domain/service %q.%q", domain, service)
	}
	if payload == nil {
		payload = map[string]any{}
	}
	var out []State
	endpoint := fmt.Sprintf("/api/services/%s/%s", url.PathEscape(cleanDomain), url.PathEscape(cleanService))
	err := c.doJSON(ctx, http.MethodPost, endpoint, payload, &out)
	return out, err
}

// GetBinary performs an authenticated GET request against Home Assistant and returns raw bytes + Content-Type.
func (c *Client) GetBinary(ctx context.Context, pathWithQuery string, maxBytes int64) ([]byte, string, error) {
	tok := c.currentToken()
	if tok == "" {
		return nil, "", ErrTokenMissing
	}
	cleanPath := strings.TrimSpace(pathWithQuery)
	if cleanPath == "" || !strings.HasPrefix(cleanPath, "/") || strings.HasPrefix(cleanPath, "//") {
		return nil, "", fmt.Errorf("invalid Home Assistant path %q", pathWithQuery)
	}
	if maxBytes <= 0 || maxBytes > maxHARespBytes {
		maxBytes = maxHARespBytes
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+cleanPath, nil)
	if err != nil {
		return nil, "", errors.New(c.Scrub(err.Error()))
	}
	req.Header.Set("Authorization", "Bearer "+tok)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, "", errors.New(c.Scrub(err.Error()))
	}
	defer func() { _ = resp.Body.Close() }()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	if err != nil {
		return nil, "", errors.New(c.Scrub(err.Error()))
	}
	if int64(len(raw)) > maxBytes {
		return nil, "", fmt.Errorf("HA GET %s exceeded %d-byte limit", cleanPath, maxBytes)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg := strings.TrimSpace(string(raw))
		if len(msg) > 256 {
			msg = msg[:256]
		}
		return nil, "", fmt.Errorf("HA GET %s: HTTP %d: %s", cleanPath, resp.StatusCode, c.Scrub(msg))
	}
	return raw, resp.Header.Get("Content-Type"), nil
}

// GetCameraProxy fetches a camera snapshot image from GET /api/camera_proxy/<entity_id>.
func (c *Client) GetCameraProxy(ctx context.Context, entityID string) ([]byte, string, error) {
	cleanID := strings.TrimSpace(entityID)
	if cleanID == "" || strings.ContainsAny(cleanID, "/\\ ") {
		return nil, "", fmt.Errorf("invalid camera entity_id %q", entityID)
	}
	return c.GetBinary(ctx, "/api/camera_proxy/"+url.PathEscape(cleanID), maxHARespBytes)
}

func (c *Client) doJSON(ctx context.Context, method, pathWithQuery string, reqBody any, out any) error {
	tok := c.currentToken()
	if tok == "" {
		return ErrTokenMissing
	}

	var bodyReader io.Reader
	if reqBody != nil {
		encoded, err := json.Marshal(reqBody)
		if err != nil {
			return fmt.Errorf("encode HA request: %w", err)
		}
		bodyReader = bytes.NewReader(encoded)
	}

	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+pathWithQuery, bodyReader)
	if err != nil {
		return errors.New(c.Scrub(err.Error()))
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Accept", "application/json")
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return errors.New(c.Scrub(err.Error()))
	}
	defer func() { _ = resp.Body.Close() }()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxHARespBytes))
	if err != nil {
		return errors.New(c.Scrub(err.Error()))
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg := strings.TrimSpace(string(raw))
		if len(msg) > 256 {
			msg = msg[:256]
		}
		return fmt.Errorf("HA %s %s: HTTP %d: %s", method, pathWithQuery, resp.StatusCode, c.Scrub(msg))
	}
	if out == nil || len(bytes.TrimSpace(raw)) == 0 {
		return nil
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("decode HA response for %s: %w", pathWithQuery, err)
	}
	return nil
}
