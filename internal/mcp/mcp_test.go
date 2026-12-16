package mcp

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bdatdo0601/big-boi-home/internal/config"
	"github.com/bdatdo0601/big-boi-home/internal/ha"
)

func callMCP(t *testing.T, h http.Handler, body string) (int, map[string]any) {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var parsed map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &parsed)
	return rec.Code, parsed
}

func TestMCPToolsAndDomainGuardrails(t *testing.T) {
	haSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/":
			w.WriteHeader(http.StatusFound)
		case "/api/":
			_, _ = w.Write([]byte(`{"message":"API running."}`))
		case "/api/config":
			_, _ = w.Write([]byte(`{"version":"2026.12.2","location_name":"Home","time_zone":"America/New_York"}`))
		case "/api/states":
			_, _ = w.Write([]byte(`[
				{"entity_id":"light.kitchen","state":"off","attributes":{"friendly_name":"Kitchen","brightness":128}},
				{"entity_id":"lock.front_door","state":"locked","attributes":{"friendly_name":"Front Door"}}
			]`))
		case "/api/services":
			_, _ = w.Write([]byte(`[{"domain":"light","services":{"turn_on":{}}}]`))
		case "/api/services/light/turn_on":
			_, _ = w.Write([]byte(`[{"entity_id":"light.kitchen","state":"on"}]`))
		case "/api/services/lock/unlock":
			_, _ = w.Write([]byte(`[{"entity_id":"lock.front_door","state":"unlocked"}]`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer haSrv.Close()

	tmp := t.TempDir()
	cfgPath := filepath.Join(tmp, "cfg.json")
	st := config.NewStore(tmp, "", cfgPath)
	haClient := ha.NewClient(haSrv.URL, "test-token")
	srv := NewServer(haClient, nil, nil, st)
	h := srv.HTTPHandler()

	// 1. tools/list returns all 8 tools.
	code, res := callMCP(t, h, `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)
	if code != http.StatusOK {
		t.Fatalf("tools/list code = %d", code)
	}
	tools := res["result"].(map[string]any)["tools"].([]any)
	if len(tools) != 8 {
		t.Fatalf("expected 8 MCP tools, got %d", len(tools))
	}

	// 2. ha_list_states filters by domain.
	_, listRes := callMCP(t, h, `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"ha_list_states","arguments":{"domain":"light"}}}`)
	listText := listRes["result"].(map[string]any)["content"].([]any)[0].(map[string]any)["text"].(string)
	if !strings.Contains(listText, "light.kitchen") || strings.Contains(listText, "lock.front_door") {
		t.Fatalf("unexpected ha_list_states output: %s", listText)
	}

	// 3. Routine light call succeeds.
	_, callRes := callMCP(t, h, `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"ha_call_service","arguments":{"domain":"light","service":"turn_on","entity_id":"light.kitchen"}}}`)
	if callRes["result"].(map[string]any)["isError"].(bool) {
		t.Fatalf("expected light.turn_on to succeed, got %+v", callRes)
	}

	// 4. Calling lock via routine ha_call_service is rejected.
	_, denyRes := callMCP(t, h, `{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"ha_call_service","arguments":{"domain":"lock","service":"unlock","entity_id":"lock.front_door"}}}`)
	if !denyRes["result"].(map[string]any)["isError"].(bool) {
		t.Fatalf("expected lock.unlock via ha_call_service to be rejected")
	}

	// 5. Privileged tool allows lock.unlock.
	_, privRes := callMCP(t, h, `{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"ha_call_privileged_service","arguments":{"domain":"lock","service":"unlock","entity_id":"lock.front_door"}}}`)
	if privRes["result"].(map[string]any)["isError"].(bool) {
		t.Fatalf("expected lock.unlock via ha_call_privileged_service to succeed, got %+v", privRes)
	}

	// 6. readOnly kill switch blocks all writes.
	_ = os.WriteFile(cfgPath, []byte(`{"guardrails":{"readOnly":true}}`), 0o600)
	_, _ = st.Reload(t.Context())
	_, roRes := callMCP(t, h, `{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"ha_call_service","arguments":{"domain":"light","service":"turn_on","entity_id":"light.kitchen"}}}`)
	if !roRes["result"].(map[string]any)["isError"].(bool) {
		t.Fatalf("expected readOnly=true to block light.turn_on")
	}

	// 7. Missing token returns clear health + error on reads.
	haClient.SetToken("")
	_, hRes := callMCP(t, h, `{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"ha_health","arguments":{}}}`)
	hText := hRes["result"].(map[string]any)["content"].([]any)[0].(map[string]any)["text"].(string)
	if !strings.Contains(hText, `"ha_token_configured":false`) {
		t.Fatalf("expected ha_token_configured:false in ha_health, got %s", hText)
	}

	// 8. Reject non-JSON Content-Type.
	reqBad := httptest.NewRequest(http.MethodPost, "/mcp", bytes.NewBufferString(`{}`))
	reqBad.Header.Set("Content-Type", "text/plain")
	recBad := httptest.NewRecorder()
	h.ServeHTTP(recBad, reqBad)
	if recBad.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("expected 415, got %d", recBad.Code)
	}
}
