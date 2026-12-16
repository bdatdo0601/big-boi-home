package ha

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

func TestEnsureConfigIdempotent(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ha-config")
	if err := EnsureConfig(dir); err != nil {
		t.Fatalf("first EnsureConfig failed: %v", err)
	}
	cfgPath := filepath.Join(dir, "configuration.yaml")
	raw, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatalf("read configuration.yaml: %v", err)
	}
	if !strings.Contains(string(raw), "use_x_forwarded_for: true") || !strings.Contains(string(raw), "127.0.0.1") {
		t.Fatalf("missing proxy block in configuration.yaml:\n%s", string(raw))
	}

	// Second call must not duplicate the http block.
	if err := EnsureConfig(dir); err != nil {
		t.Fatalf("second EnsureConfig failed: %v", err)
	}
	raw2, _ := os.ReadFile(cfgPath)
	if strings.Count(string(raw2), "use_x_forwarded_for") != 1 {
		t.Fatalf("expected exactly 1 proxy block, got:\n%s", string(raw2))
	}

	// Existing configuration.yaml without http: gets proxy block appended cleanly.
	customDir := filepath.Join(t.TempDir(), "custom")
	_ = os.MkdirAll(customDir, 0o700)
	_ = os.WriteFile(filepath.Join(customDir, "configuration.yaml"), []byte("default_config:\n"), 0o600)
	if err := EnsureConfig(customDir); err != nil {
		t.Fatalf("EnsureConfig on existing file failed: %v", err)
	}
	rawCustom, _ := os.ReadFile(filepath.Join(customDir, "configuration.yaml"))
	if !strings.Contains(string(rawCustom), "default_config:") || !strings.Contains(string(rawCustom), "use_x_forwarded_for: true") {
		t.Fatalf("expected preserved default_config + appended proxy block, got:\n%s", string(rawCustom))
	}
}

func TestClientRESTAndScrubbing(t *testing.T) {
	const secretTok = "super-secret-ha-token-123"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" {
			w.WriteHeader(http.StatusFound)
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+secretTok {
			http.Error(w, "401: Unauthorized", http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/api/":
			_, _ = w.Write([]byte(`{"message":"API running."}`))
		case "/api/states":
			_, _ = w.Write([]byte(`[{"entity_id":"light.office","state":"on","attributes":{"friendly_name":"Office"}}]`))
		case "/api/services/light/turn_off":
			_, _ = w.Write([]byte(`[{"entity_id":"light.office","state":"off"}]`))
		default:
			http.Error(w, "bad token echo "+secretTok, http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	noTok := NewClient(srv.URL, "")
	if _, err := noTok.ListStates(context.Background()); !errors.Is(err, ErrTokenMissing) {
		t.Fatalf("expected ErrTokenMissing, got %v", err)
	}
	probe := noTok.ProbeUnauthenticated(context.Background())
	if !probe.Reachable || probe.RootStatus != http.StatusFound || probe.APIStatus != http.StatusUnauthorized {
		t.Fatalf("unexpected probe: %+v", probe)
	}

	c := NewClient(srv.URL, secretTok)
	msg, err := c.CheckAPI(context.Background())
	if err != nil || msg != "API running." {
		t.Fatalf("CheckAPI = %q, err=%v", msg, err)
	}
	states, err := c.ListStates(context.Background())
	if err != nil || len(states) != 1 || states[0].EntityID != "light.office" {
		t.Fatalf("ListStates = %+v, err=%v", states, err)
	}
	changed, err := c.CallService(context.Background(), "light", "turn_off", map[string]any{"entity_id": "light.office"})
	if err != nil || len(changed) != 1 || changed[0].State != "off" {
		t.Fatalf("CallService = %+v, err=%v", changed, err)
	}

	// Ensure errors scrub token values.
	_, err = c.GetState(context.Background(), "unknown.entity")
	if err == nil || strings.Contains(err.Error(), secretTok) {
		t.Fatalf("expected scrubbed error, got %v", err)
	}
}

func TestWSClientEventsAndAreaRPC(t *testing.T) {
	const tok = "ws-test-token"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/websocket" {
			http.NotFound(w, r)
			return
		}
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = conn.Close(websocket.StatusNormalClosure, "") }()

		ctx := r.Context()
		_ = wsjson.Write(ctx, conn, map[string]any{"type": "auth_required"})
		var auth map[string]any
		if err := wsjson.Read(ctx, conn, &auth); err != nil {
			return
		}
		if auth["access_token"] != tok {
			_ = wsjson.Write(ctx, conn, map[string]any{"type": "auth_invalid", "message": "bad"})
			return
		}
		_ = wsjson.Write(ctx, conn, map[string]any{"type": "auth_ok"})

		for {
			var req struct {
				ID   int64  `json:"id"`
				Type string `json:"type"`
			}
			if err := wsjson.Read(ctx, conn, &req); err != nil {
				return
			}
			switch req.Type {
			case "subscribe_events":
				_ = wsjson.Write(ctx, conn, map[string]any{"id": req.ID, "type": "result", "success": true, "result": nil})
				_ = wsjson.Write(ctx, conn, map[string]any{
					"type": "event",
					"event": map[string]any{
						"event_type": "state_changed",
						"data": map[string]any{
							"entity_id": "lock.front_door",
							"old_state": map[string]any{"entity_id": "lock.front_door", "state": "locked"},
							"new_state": map[string]any{"entity_id": "lock.front_door", "state": "unlocked"},
						},
					},
				})
			case "config/area_registry/list":
				_ = wsjson.Write(ctx, conn, map[string]any{
					"id":      req.ID,
					"type":    "result",
					"success": true,
					"result":  []Area{{AreaID: "living_room", Name: "Living Room"}},
				})
			case "config/entity_registry/list":
				_ = wsjson.Write(ctx, conn, map[string]any{
					"id":      req.ID,
					"type":    "result",
					"success": true,
					"result":  []EntityRegistryEntry{{EntityID: "lock.front_door", AreaID: "living_room"}},
				})
			}
		}
	}))
	defer srv.Close()

	var mu sync.Mutex
	var got []WSEvent
	client := NewClient(srv.URL, tok)
	ws := NewWSClient(client, func(ev WSEvent) {
		mu.Lock()
		got = append(got, ev)
		mu.Unlock()
	}, nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go ws.Run(ctx)

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(got)
		mu.Unlock()
		if n > 0 && ws.Status().Connected {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	mu.Lock()
	if len(got) == 0 || got[0].EventType != "state_changed" {
		mu.Unlock()
		t.Fatalf("expected state_changed event, got %+v", got)
	}
	mu.Unlock()

	areas, err := ws.ListAreas(ctx)
	if err != nil || len(areas) != 1 || areas[0].AreaID != "living_room" {
		t.Fatalf("ListAreas = %+v, err=%v", areas, err)
	}
	ents, err := ws.ListEntityRegistry(ctx)
	if err != nil || len(ents) != 1 || ents[0].AreaID != "living_room" {
		t.Fatalf("ListEntityRegistry = %+v, err=%v", ents, err)
	}
	// Keep json import validated cleanly.
	_ = json.Valid
}
