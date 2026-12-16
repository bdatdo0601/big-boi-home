package ha

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

// Area represents an entry from Home Assistant's config/area_registry/list.
type Area struct {
	AreaID string `json:"area_id"`
	Name   string `json:"name"`
}

// EntityRegistryEntry maps an entity_id to an area_id and device_id.
type EntityRegistryEntry struct {
	EntityID string `json:"entity_id"`
	AreaID   string `json:"area_id,omitempty"`
	DeviceID string `json:"device_id,omitempty"`
	Platform string `json:"platform,omitempty"`
	Disabled any    `json:"disabled_by,omitempty"`
}

// WSEvent represents a Home Assistant WebSocket event payload.
type WSEvent struct {
	EventType string          `json:"event_type"`
	TimeFired string          `json:"time_fired,omitempty"`
	Data      json.RawMessage `json:"data"`
}

// StateChangedData holds old_state and new_state from an HA state_changed event.
type StateChangedData struct {
	EntityID string `json:"entity_id"`
	OldState *State `json:"old_state"`
	NewState *State `json:"new_state"`
}

// WSStatus summarizes live WebSocket subscription state.
type WSStatus struct {
	Connected       bool   `json:"connected"`
	LastConnectedAt string `json:"last_connected_at,omitempty"`
	LastError       string `json:"last_error,omitempty"`
}

type wsEnvelope struct {
	ID      int64           `json:"id,omitempty"`
	Type    string          `json:"type"`
	Success *bool           `json:"success,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Event   *WSEvent        `json:"event,omitempty"`
	Error   *struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error,omitempty"`
	Message string `json:"message,omitempty"`
}

// WSClient maintains an authenticated Home Assistant WebSocket session for events and registry RPCs.
type WSClient struct {
	client   *Client
	onEvent  func(WSEvent)
	onHealth func(connected bool, reason string)

	mu              sync.RWMutex
	connected       bool
	lastConnectedAt time.Time
	lastError       string
	activeConn      *websocket.Conn
	writeMu         sync.Mutex
	pendingMu       sync.Mutex
	pending         map[int64]chan wsEnvelope
	nextID          atomic.Int64
}

// NewWSClient creates a WebSocket client sharing baseURL and token state with client.
func NewWSClient(client *Client, onEvent func(WSEvent), onHealth func(connected bool, reason string)) *WSClient {
	return &WSClient{
		client:   client,
		onEvent:  onEvent,
		onHealth: onHealth,
		pending:  make(map[int64]chan wsEnvelope),
	}
}

// Status returns the current WebSocket connection status.
func (w *WSClient) Status() WSStatus {
	w.mu.RLock()
	defer w.mu.RUnlock()
	st := WSStatus{
		Connected: w.connected,
		LastError: w.lastError,
	}
	if !w.lastConnectedAt.IsZero() {
		st.LastConnectedAt = w.lastConnectedAt.UTC().Format(time.RFC3339)
	}
	return st
}

func (w *WSClient) wsURL() (string, error) {
	u, err := url.Parse(w.client.BaseURL())
	if err != nil {
		return "", err
	}
	switch strings.ToLower(u.Scheme) {
	case "https", "wss":
		u.Scheme = "wss"
	default:
		u.Scheme = "ws"
	}
	u.Path = strings.TrimRight(u.Path, "/") + "/api/websocket"
	u.RawQuery = ""
	return u.String(), nil
}

// Run maintains the WebSocket event subscription loop until ctx is canceled.
func (w *WSClient) Run(ctx context.Context) {
	backoff := 2 * time.Second
	var disconnectedSince time.Time
	emittedDisconnect := false

	for {
		if ctx.Err() != nil {
			return
		}
		if !w.client.HasToken() {
			w.setStatus(false, nil, "HA_TOKEN not configured")
			select {
			case <-ctx.Done():
				return
			case <-time.After(5 * time.Second):
			}
			continue
		}

		sessionStart := time.Now()
		err := w.runSession(ctx, func() {
			backoff = 2 * time.Second
			disconnectedSince = time.Time{}
			if emittedDisconnect && w.onHealth != nil {
				emittedDisconnect = false
				w.onHealth(true, "WebSocket reconnected")
			}
		})
		if ctx.Err() != nil {
			return
		}

		if time.Since(sessionStart) > 2*time.Minute {
			backoff = 2 * time.Second
		}
		if disconnectedSince.IsZero() {
			disconnectedSince = time.Now()
		}
		errMsg := "disconnected"
		if err != nil {
			errMsg = w.client.Scrub(err.Error())
		}
		w.setStatus(false, nil, errMsg)
		if !emittedDisconnect && time.Since(disconnectedSince) >= 60*time.Second && w.onHealth != nil {
			emittedDisconnect = true
			w.onHealth(false, errMsg)
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		if backoff < 30*time.Second {
			backoff *= 2
			if backoff > 30*time.Second {
				backoff = 30 * time.Second
			}
		}
	}
}

func (w *WSClient) setStatus(connected bool, conn *websocket.Conn, errMsg string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.connected = connected
	w.activeConn = conn
	if connected {
		w.lastConnectedAt = time.Now()
		w.lastError = ""
	} else {
		w.lastError = errMsg
	}
}

func (w *WSClient) clearPending(errMsg string) {
	w.pendingMu.Lock()
	defer w.pendingMu.Unlock()
	for id, ch := range w.pending {
		close(ch)
		delete(w.pending, id)
	}
	_ = errMsg
}

func (w *WSClient) dialAndAuth(ctx context.Context) (*websocket.Conn, error) {
	tok := w.client.currentToken()
	if tok == "" {
		return nil, ErrTokenMissing
	}
	wsEndpoint, err := w.wsURL()
	if err != nil {
		return nil, err
	}
	dialCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	conn, _, err := websocket.Dial(dialCtx, wsEndpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("dial HA websocket: %w", err)
	}
	conn.SetReadLimit(16 << 20)

	var hello wsEnvelope
	if err := wsjson.Read(dialCtx, conn, &hello); err != nil {
		_ = conn.Close(websocket.StatusNormalClosure, "")
		return nil, fmt.Errorf("read auth_required: %w", err)
	}
	if hello.Type != "auth_required" {
		_ = conn.Close(websocket.StatusNormalClosure, "")
		return nil, fmt.Errorf("expected auth_required, got %q", hello.Type)
	}

	if err := wsjson.Write(dialCtx, conn, map[string]string{
		"type":         "auth",
		"access_token": tok,
	}); err != nil {
		_ = conn.Close(websocket.StatusNormalClosure, "")
		return nil, fmt.Errorf("send auth: %w", err)
	}

	var authRes wsEnvelope
	if err := wsjson.Read(dialCtx, conn, &authRes); err != nil {
		_ = conn.Close(websocket.StatusNormalClosure, "")
		return nil, fmt.Errorf("read auth response: %w", err)
	}
	if authRes.Type != "auth_ok" {
		_ = conn.Close(websocket.StatusNormalClosure, "")
		return nil, fmt.Errorf("HA websocket auth failed (%s): %s", authRes.Type, w.client.Scrub(authRes.Message))
	}
	return conn, nil
}

func (w *WSClient) runSession(ctx context.Context, onReady func()) error {
	conn, err := w.dialAndAuth(ctx)
	if err != nil {
		return err
	}
	defer func() {
		w.setStatus(false, nil, "")
		w.clearPending("session closed")
		_ = conn.Close(websocket.StatusNormalClosure, "")
	}()

	w.setStatus(true, conn, "")
	w.nextID.Store(1)

	// Start reader loop before sending subscriptions so responses arrive via pending map.
	readErrCh := make(chan error, 1)
	go func() {
		for {
			var msg wsEnvelope
			if err := wsjson.Read(ctx, conn, &msg); err != nil {
				readErrCh <- err
				return
			}
			if msg.Type == "event" && msg.Event != nil {
				if w.onEvent != nil {
					w.onEvent(*msg.Event)
				}
				continue
			}
			if msg.ID > 0 {
				w.pendingMu.Lock()
				ch, ok := w.pending[msg.ID]
				if ok {
					delete(w.pending, msg.ID)
				}
				w.pendingMu.Unlock()
				if ok {
					ch <- msg
					close(ch)
				}
			}
		}
	}()

	for _, evType := range []string{"state_changed", "ring_event"} {
		if _, err := w.callOnConn(ctx, conn, map[string]any{
			"type":       "subscribe_events",
			"event_type": evType,
		}); err != nil {
			return fmt.Errorf("subscribe %s: %w", evType, err)
		}
	}

	if onReady != nil {
		onReady()
	}

	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case err := <-readErrCh:
			return err
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			pingCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			_, pingErr := w.callOnConn(pingCtx, conn, map[string]any{"type": "ping"})
			cancel()
			if pingErr != nil {
				return fmt.Errorf("websocket ping: %w", pingErr)
			}
		}
	}
}

func (w *WSClient) callOnConn(ctx context.Context, conn *websocket.Conn, payload map[string]any) (json.RawMessage, error) {
	id := w.nextID.Add(1)
	payload["id"] = id

	ch := make(chan wsEnvelope, 1)
	w.pendingMu.Lock()
	w.pending[id] = ch
	w.pendingMu.Unlock()

	w.writeMu.Lock()
	writeErr := wsjson.Write(ctx, conn, payload)
	w.writeMu.Unlock()
	if writeErr != nil {
		w.pendingMu.Lock()
		delete(w.pending, id)
		w.pendingMu.Unlock()
		return nil, writeErr
	}

	select {
	case resp, ok := <-ch:
		if !ok {
			return nil, errors.New("websocket closed before response")
		}
		if resp.Success != nil && !*resp.Success {
			if resp.Error != nil {
				return nil, fmt.Errorf("%s: %s", resp.Error.Code, resp.Error.Message)
			}
			return nil, errors.New("websocket command failed")
		}
		return resp.Result, nil
	case <-ctx.Done():
		w.pendingMu.Lock()
		delete(w.pending, id)
		w.pendingMu.Unlock()
		return nil, ctx.Err()
	}
}

func (w *WSClient) callRPC(ctx context.Context, msgType string) (json.RawMessage, error) {
	w.mu.RLock()
	conn := w.activeConn
	connected := w.connected
	w.mu.RUnlock()

	if connected && conn != nil {
		return w.callOnConn(ctx, conn, map[string]any{"type": msgType})
	}

	// Fallback one-shot connection if WS event loop has not connected yet.
	oneShot, err := w.dialAndAuth(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = oneShot.Close(websocket.StatusNormalClosure, "") }()

	if err := wsjson.Write(ctx, oneShot, map[string]any{
		"id":   1,
		"type": msgType,
	}); err != nil {
		return nil, err
	}
	var resp wsEnvelope
	if err := wsjson.Read(ctx, oneShot, &resp); err != nil {
		return nil, err
	}
	if resp.Success != nil && !*resp.Success {
		if resp.Error != nil {
			return nil, fmt.Errorf("%s: %s", resp.Error.Code, resp.Error.Message)
		}
		return nil, errors.New("websocket command failed")
	}
	return resp.Result, nil
}

// ListAreas fetches Home Assistant areas via config/area_registry/list.
func (w *WSClient) ListAreas(ctx context.Context) ([]Area, error) {
	raw, err := w.callRPC(ctx, "config/area_registry/list")
	if err != nil {
		return nil, err
	}
	var out []Area
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	return out, nil
}

// ListEntityRegistry fetches entity->area mappings via config/entity_registry/list.
func (w *WSClient) ListEntityRegistry(ctx context.Context) ([]EntityRegistryEntry, error) {
	raw, err := w.callRPC(ctx, "config/entity_registry/list")
	if err != nil {
		return nil, err
	}
	var out []EntityRegistryEntry
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	return out, nil
}
