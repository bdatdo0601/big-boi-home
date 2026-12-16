package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/bdatdo0601/big-boi-home/internal/config"
	"github.com/bdatdo0601/big-boi-home/internal/ha"
	"github.com/bdatdo0601/big-boi-home/internal/mcp"
	"github.com/bdatdo0601/big-boi-home/internal/stream"
	"github.com/bdatdo0601/big-boi-home/internal/web"
)

func TestMuxHealthzAndLoopbackConfigReload(t *testing.T) {
	tmp := t.TempDir()
	cfgStore := config.NewStore(tmp, "", "")
	haClient := ha.NewClient("http://127.0.0.1:1", "")
	broker := stream.NewBroker(cfgStore)
	mcpSrv := mcp.NewServer(haClient, nil, nil, cfgStore)

	ringSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"connected":false,"displayName":"ring-test"}`))
	}))
	defer ringSrv.Close()

	reloaded := false
	mux, err := buildMux("http://127.0.0.1:1", ringSrv.URL, cfgStore, mcpSrv, broker, func(context.Context) web.StatusSnapshot {
		return web.StatusSnapshot{Plugin: "big-boi-home", Version: "test", Config: cfgStore.Current()}
	}, func() { reloaded = true })
	if err != nil {
		t.Fatalf("buildMux failed: %v", err)
	}

	// 1. /healthz returns 200 JSON.
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"plugin":"big-boi-home"`) {
		t.Fatalf("unexpected /healthz response: %d %s", rec.Code, rec.Body.String())
	}

	// 2. Non-loopback or forwarded /internal/config-reload is forbidden.
	fwdReq := httptest.NewRequest(http.MethodPost, "/internal/config-reload", nil)
	fwdReq.RemoteAddr = "127.0.0.1:12345"
	fwdReq.Header.Set("X-Forwarded-For", "10.0.0.2")
	fwdRec := httptest.NewRecorder()
	mux.ServeHTTP(fwdRec, fwdReq)
	if fwdRec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for forwarded reload, got %d", fwdRec.Code)
	}

	// 3. Loopback reload succeeds and notifies callback.
	okReq := httptest.NewRequest(http.MethodPost, "/internal/config-reload", nil)
	okReq.RemoteAddr = "127.0.0.1:12345"
	okRec := httptest.NewRecorder()
	mux.ServeHTTP(okRec, okReq)
	if okRec.Code != http.StatusOK || !strings.Contains(okRec.Body.String(), `"ok":true`) || !reloaded {
		t.Fatalf("expected 200 + callback for loopback reload, got %d %s reloaded=%v", okRec.Code, okRec.Body.String(), reloaded)
	}

	// 4. /_fleet/ring-auth redirects cleanly and /_fleet/ring-auth/get-state proxies.
	redirRec := httptest.NewRecorder()
	mux.ServeHTTP(redirRec, httptest.NewRequest(http.MethodGet, "/_fleet/ring-auth", nil))
	if redirRec.Code != http.StatusFound || redirRec.Header().Get("Location") != "/_fleet/ring-auth/" {
		t.Fatalf("expected 302 to /_fleet/ring-auth/, got %d loc=%q", redirRec.Code, redirRec.Header().Get("Location"))
	}
	ringRec := httptest.NewRecorder()
	mux.ServeHTTP(ringRec, httptest.NewRequest(http.MethodGet, "/_fleet/ring-auth/get-state", nil))
	if ringRec.Code != http.StatusOK || !strings.Contains(ringRec.Body.String(), `"ring-test"`) {
		t.Fatalf("expected 200 proxied ring-auth, got %d %s", ringRec.Code, ringRec.Body.String())
	}
}
