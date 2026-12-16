package web

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/bdatdo0601/big-boi-home/internal/config"
	"github.com/bdatdo0601/big-boi-home/internal/ha"
	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

func TestHAProxyHTTPWebSocketAndFrameStripping(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/websocket" {
			conn, err := websocket.Accept(w, r, nil)
			if err != nil {
				return
			}
			defer func() { _ = conn.Close(websocket.StatusNormalClosure, "") }()
			_ = wsjson.Write(r.Context(), conn, map[string]string{"type": "auth_required"})
			return
		}
		w.Header().Set("X-Frame-Options", "SAMEORIGIN")
		_, _ = w.Write([]byte("xf=" + r.Header.Get("X-Forwarded-For") + ";host=" + r.Host))
	}))
	defer backend.Close()

	proxy, err := NewHAProxy(backend.URL, nil)
	if err != nil {
		t.Fatalf("NewHAProxy failed: %v", err)
	}
	front := httptest.NewServer(proxy)
	defer front.Close()

	req, _ := http.NewRequest(http.MethodGet, front.URL+"/lovelace", nil)
	req.Host = "home.mesh.example"
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("proxied GET failed: %v", err)
	}
	_ = resp.Body.Close()

	if resp.Header.Get("X-Frame-Options") != "" {
		t.Fatalf("expected X-Frame-Options stripped, got %q", resp.Header.Get("X-Frame-Options"))
	}

	wsURL := "ws" + strings.TrimPrefix(front.URL, "http") + "/api/websocket"
	conn, _, err := websocket.Dial(context.Background(), wsURL, nil)
	if err != nil {
		t.Fatalf("proxied WebSocket dial failed: %v", err)
	}
	var hello map[string]string
	if err := wsjson.Read(context.Background(), conn, &hello); err != nil || hello["type"] != "auth_required" {
		t.Fatalf("expected proxied auth_required, got %+v err=%v", hello, err)
	}
	_ = conn.Close(websocket.StatusNormalClosure, "")
}

func TestHAProxyFallbackAndStatusPage(t *testing.T) {
	snap := func(context.Context) StatusSnapshot {
		return StatusSnapshot{
			Plugin:     "big-boi-home",
			Version:    "0.1.0",
			Supervisor: ha.SupervisorStatus{Managed: true, State: "bootstrapping"},
			Config:     config.Default(),
		}
	}

	proxy, err := NewHAProxy("http://127.0.0.1:1", snap)
	if err != nil {
		t.Fatalf("NewHAProxy failed: %v", err)
	}
	rec := httptest.NewRecorder()
	proxy.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "bootstrapping") {
		t.Fatalf("expected 503 starting page, got %d %s", rec.Code, rec.Body.String())
	}

	stRec := httptest.NewRecorder()
	ServeStatusPage(snap)(stRec, httptest.NewRequest(http.MethodGet, "/_fleet", nil))
	if stRec.Code != http.StatusOK || !strings.Contains(stRec.Body.String(), "fleet-ha-plugin") {
		t.Fatalf("expected 200 status page, got %d", stRec.Code)
	}
}
