package web

import (
	"context"
	"io"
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
	req.Header.Set("X-Fleet-Client-IP", "10.213.0.42")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("proxied GET failed: %v", err)
	}
	bodyBytes, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()

	if resp.Header.Get("X-Frame-Options") != "" {
		t.Fatalf("expected X-Frame-Options stripped, got %q", resp.Header.Get("X-Frame-Options"))
	}
	if !strings.Contains(string(bodyBytes), "xf=10.213.0.42;host=home.mesh.example") {
		t.Fatalf("expected X-Fleet-Client-IP forwarded as X-Forwarded-For, got %q", string(bodyBytes))
	}

	// Falls back to pr.SetXForwarded() when X-Fleet-Client-IP is absent or invalid.
	fbReq, _ := http.NewRequest(http.MethodGet, front.URL+"/lovelace", nil)
	fbReq.Host = "home.mesh.example"
	fbResp, err := http.DefaultClient.Do(fbReq)
	if err != nil {
		t.Fatalf("proxied fallback GET failed: %v", err)
	}
	fbBody, _ := io.ReadAll(fbResp.Body)
	_ = fbResp.Body.Close()
	if !strings.Contains(string(fbBody), "xf=127.0.0.1;host=home.mesh.example") {
		t.Fatalf("expected loopback fallback X-Forwarded-For, got %q", string(fbBody))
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

func TestRingAuthProxyAndConnectedFallback(t *testing.T) {
	ringSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/get-state":
			_, _ = w.Write([]byte(`{"connected":false,"displayName":"ring-mqtt-test"}`))
		case r.Method == http.MethodPost && r.URL.Path == "/submit-account":
			_, _ = w.Write([]byte(`{"requires2fa":true}`))
		default:
			_, _ = w.Write([]byte(`<html>Ring Authenticator</html>`))
		}
	}))
	defer ringSrv.Close()

	ringProxy, err := NewRingAuthProxy(ringSrv.URL, nil)
	if err != nil {
		t.Fatalf("NewRingAuthProxy failed: %v", err)
	}
	stripped := http.StripPrefix("/_fleet/ring-auth", ringProxy)

	recGet := httptest.NewRecorder()
	stripped.ServeHTTP(recGet, httptest.NewRequest(http.MethodGet, "/_fleet/ring-auth/get-state", nil))
	if recGet.Code != http.StatusOK || !strings.Contains(recGet.Body.String(), `"ring-mqtt-test"`) {
		t.Fatalf("unexpected proxied /get-state: %d %s", recGet.Code, recGet.Body.String())
	}

	recPost := httptest.NewRecorder()
	stripped.ServeHTTP(recPost, httptest.NewRequest(http.MethodPost, "/_fleet/ring-auth/submit-account", strings.NewReader("email=a&password=b")))
	if recPost.Code != http.StatusOK || !strings.Contains(recPost.Body.String(), `"requires2fa":true`) {
		t.Fatalf("unexpected proxied /submit-account: %d %s", recPost.Code, recPost.Body.String())
	}

	// Connected fallback when port 55123 is closed.
	closedProxy, err := NewRingAuthProxy("http://127.0.0.1:1", func(context.Context) StatusSnapshot {
		return StatusSnapshot{
			RingMQTT: &ha.RingMQTTStatus{Enabled: true, State: "connected"},
		}
	})
	if err != nil {
		t.Fatalf("NewRingAuthProxy closed failed: %v", err)
	}
	recClosed := httptest.NewRecorder()
	closedProxy.ServeHTTP(recClosed, httptest.NewRequest(http.MethodGet, "/", nil))
	if recClosed.Code != http.StatusOK || !strings.Contains(recClosed.Body.String(), "Already Connected") {
		t.Fatalf("expected 200 connected fallback, got %d %s", recClosed.Code, recClosed.Body.String())
	}

	// Status page renders 2FA button when auth_ui_reachable is true.
	stRec := httptest.NewRecorder()
	ServeStatusPage(func(context.Context) StatusSnapshot {
		return StatusSnapshot{
			Version:  "0.2.0",
			RingMQTT: &ha.RingMQTTStatus{Enabled: true, State: "needs_2fa", AuthUIReachable: true},
		}
	})(stRec, httptest.NewRequest(http.MethodGet, "/_fleet", nil))
	if !strings.Contains(stRec.Body.String(), "/_fleet/ring-auth/") {
		t.Fatalf("expected /_fleet/ring-auth/ link on status page")
	}
}
