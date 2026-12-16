package ha

import (
	"context"
	"encoding/base64"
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

	"github.com/bdatdo0601/big-boi-home/internal/config"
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
	if strings.Contains(string(raw), "http:") || !strings.Contains(string(raw), "default_config:") {
		t.Fatalf("expected clean configuration.yaml without deprecated http block:\n%s", string(raw))
	}

	httpPath := filepath.Join(dir, ".storage", "http")
	httpRaw, err := os.ReadFile(httpPath)
	if err != nil {
		t.Fatalf("read .storage/http: %v", err)
	}
	var parsed struct {
		Version int `json:"version"`
		Data    struct {
			Stable struct {
				UseXForwardedFor bool     `json:"use_x_forwarded_for"`
				TrustedProxies   []string `json:"trusted_proxies"`
			} `json:"stable"`
			Pending           any  `json:"pending"`
			YAMLMigrationDone bool `json:"yaml_migration_done"`
		} `json:"data"`
	}
	if err := json.Unmarshal(httpRaw, &parsed); err != nil {
		t.Fatalf("parse .storage/http: %v", err)
	}
	if parsed.Version != 3 || !parsed.Data.Stable.UseXForwardedFor || parsed.Data.Pending != nil || !parsed.Data.YAMLMigrationDone {
		t.Fatalf("unexpected .storage/http state: %+v", parsed)
	}
	if len(parsed.Data.Stable.TrustedProxies) != 2 || parsed.Data.Stable.TrustedProxies[0] != "127.0.0.1/32" || parsed.Data.Stable.TrustedProxies[1] != "::1/128" {
		t.Fatalf("unexpected trusted_proxies: %+v", parsed.Data.Stable.TrustedProxies)
	}

	// Second call is idempotent.
	if err := EnsureConfig(dir); err != nil {
		t.Fatalf("second EnsureConfig failed: %v", err)
	}

	// Existing reverted .storage/http + legacy configuration.yaml block are repaired while preserving custom settings.
	legacyDir := filepath.Join(t.TempDir(), "legacy")
	_ = os.MkdirAll(filepath.Join(legacyDir, ".storage"), 0o700)
	_ = os.WriteFile(filepath.Join(legacyDir, "configuration.yaml"), []byte("default_config:\n"+legacyDefaultHTTPBlock+"\nautomation: !include automations.yaml\n"), 0o600)
	revertedJSON := `{
		"version": 3,
		"minor_version": 2,
		"key": "http",
		"data": {
			"stable": {
				"server_port": 8123,
				"ip_ban_enabled": false,
				"trusted_proxies": ["10.0.0.0/8"]
			},
			"pending": {
				"use_x_forwarded_for": true,
				"error": "not_promoted"
			},
			"yaml_migration_done": true
		}
	}`
	_ = os.WriteFile(filepath.Join(legacyDir, ".storage", "http"), []byte(revertedJSON), 0o600)
	if err := EnsureConfig(legacyDir); err != nil {
		t.Fatalf("EnsureConfig repair failed: %v", err)
	}

	cleanedYAML, _ := os.ReadFile(filepath.Join(legacyDir, "configuration.yaml"))
	if strings.Contains(string(cleanedYAML), "use_x_forwarded_for") || !strings.Contains(string(cleanedYAML), "automation: !include automations.yaml") {
		t.Fatalf("expected legacy http block stripped and automation preserved:\n%s", string(cleanedYAML))
	}

	repairedRaw, _ := os.ReadFile(filepath.Join(legacyDir, ".storage", "http"))
	var repaired struct {
		Data struct {
			Stable struct {
				IPBanEnabled     bool     `json:"ip_ban_enabled"`
				UseXForwardedFor bool     `json:"use_x_forwarded_for"`
				TrustedProxies   []string `json:"trusted_proxies"`
			} `json:"stable"`
			Pending any `json:"pending"`
		} `json:"data"`
	}
	if err := json.Unmarshal(repairedRaw, &repaired); err != nil {
		t.Fatalf("parse repaired .storage/http: %v", err)
	}
	if repaired.Data.Pending != nil || repaired.Data.Stable.IPBanEnabled || !repaired.Data.Stable.UseXForwardedFor {
		t.Fatalf("expected repaired stable config preserving ip_ban_enabled=false and clearing pending: %+v", repaired)
	}
	if len(repaired.Data.Stable.TrustedProxies) != 3 {
		t.Fatalf("expected custom proxy preserved + loopback proxies added, got %+v", repaired.Data.Stable.TrustedProxies)
	}
}

func TestEnsureDarwinBluetoothDisabled(t *testing.T) {
	// 1. Fresh config_entries creates disabled bluetooth entry.
	freshDir := filepath.Join(t.TempDir(), "fresh")
	if err := ensureDarwinBluetoothDisabled(freshDir); err != nil {
		t.Fatalf("ensureDarwinBluetoothDisabled fresh failed: %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(freshDir, ".storage", "core.config_entries"))
	if err != nil {
		t.Fatalf("read core.config_entries: %v", err)
	}
	var parsed struct {
		Data struct {
			Entries []map[string]any `json:"entries"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		t.Fatalf("unmarshal core.config_entries: %v", err)
	}
	if len(parsed.Data.Entries) != 1 || parsed.Data.Entries[0]["domain"] != "bluetooth" || parsed.Data.Entries[0]["disabled_by"] != "user" {
		t.Fatalf("unexpected fresh bluetooth entry: %+v", parsed.Data.Entries)
	}

	// 2. Existing enabled bluetooth entry gets disabled while preserving other entries.
	existDir := filepath.Join(t.TempDir(), "existing")
	_ = os.MkdirAll(filepath.Join(existDir, ".storage"), 0o700)
	existingJSON := `{
		"version": 1,
		"minor_version": 5,
		"key": "core.config_entries",
		"data": {
			"entries": [
				{"domain": "sun", "entry_id": "sun1", "unique_id": null, "disabled_by": null},
				{"domain": "bluetooth", "entry_id": "bt1", "unique_id": "00:00:00:00:00:00", "disabled_by": null}
			]
		}
	}`
	_ = os.WriteFile(filepath.Join(existDir, ".storage", "core.config_entries"), []byte(existingJSON), 0o600)
	if err := ensureDarwinBluetoothDisabled(existDir); err != nil {
		t.Fatalf("ensureDarwinBluetoothDisabled existing failed: %v", err)
	}
	raw2, _ := os.ReadFile(filepath.Join(existDir, ".storage", "core.config_entries"))
	var parsed2 struct {
		Data struct {
			Entries []map[string]any `json:"entries"`
		} `json:"data"`
	}
	_ = json.Unmarshal(raw2, &parsed2)
	if len(parsed2.Data.Entries) != 2 || parsed2.Data.Entries[0]["disabled_by"] != nil || parsed2.Data.Entries[1]["disabled_by"] != "user" {
		t.Fatalf("unexpected repaired entries: %+v", parsed2.Data.Entries)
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

func TestEnsureMosquittoAndRingMQTTConfigs(t *testing.T) {
	dir := t.TempDir()
	confPath, err := EnsureMosquittoConfig(dir)
	if err != nil {
		t.Fatalf("EnsureMosquittoConfig failed: %v", err)
	}
	rawConf, err := os.ReadFile(confPath)
	if err != nil {
		t.Fatalf("read mosquitto.conf: %v", err)
	}
	if !strings.Contains(string(rawConf), "listener 1883 127.0.0.1") {
		t.Fatalf("expected loopback-only mosquitto listener, got:\n%s", string(rawConf))
	}

	ringConfPath, err := EnsureRingMQTTConfig(dir, config.RingMQTTConfig{
		Enabled:       true,
		MQTTURL:       "mqtt://127.0.0.1:1883",
		EnableCameras: false,
		DisarmCode:    "4321",
	})
	if err != nil {
		t.Fatalf("EnsureRingMQTTConfig failed: %v", err)
	}
	rawRing, _ := os.ReadFile(ringConfPath)
	var parsed map[string]any
	if err := json.Unmarshal(rawRing, &parsed); err != nil {
		t.Fatalf("parse ring config.json: %v", err)
	}
	if parsed["mqtt_url"] != "mqtt://127.0.0.1:1883" || parsed["enable_cameras"] != false || parsed["disarm_code"] != "4321" {
		t.Fatalf("unexpected ring-mqtt config.json: %+v", parsed)
	}
}

func TestParseNodeMajorVersionAndRingTokenValidation(t *testing.T) {
	if maj, ok := parseNodeMajorVersion("v22.13.1\n"); !ok || maj != 22 {
		t.Fatalf("expected major 22, got %d ok=%v", maj, ok)
	}
	if maj, ok := parseNodeMajorVersion("v26.13.1"); !ok || maj != 26 {
		t.Fatalf("expected major 26, got %d ok=%v", maj, ok)
	}
	if _, ok := parseNodeMajorVersion("not-a-version"); ok {
		t.Fatalf("expected invalid version to fail")
	}

	dir := t.TempDir()
	ringDir := RingMQTTDir(dir)
	_ = os.MkdirAll(ringDir, 0o700)
	statePath := filepath.Join(ringDir, "ring-state.json")

	// Broken token containing only hid without rt must return false.
	brokenTok := base64.StdEncoding.EncodeToString([]byte(`{"hid":"abc-123"}`))
	_ = os.WriteFile(statePath, []byte(`{"ring_token":"`+brokenTok+`"}`), 0o600)
	if hasRingRefreshToken(dir) {
		t.Fatalf("expected token missing rt field to return false")
	}

	// Valid token containing non-empty rt must return true.
	validTok := base64.StdEncoding.EncodeToString([]byte(`{"rt":"real-refresh-token","hid":"abc-123"}`))
	_ = os.WriteFile(statePath, []byte(`{"ring_token":"`+validTok+`"}`), 0o600)
	if !hasRingRefreshToken(dir) {
		t.Fatalf("expected valid token with rt field to return true")
	}
}
