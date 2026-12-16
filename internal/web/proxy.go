// Package web provides the Home Assistant HTTP/WebSocket reverse proxy and the /_fleet status UI.
package web

import (
	"context"
	"fmt"
	"html"
	"net/http"
	"net/http/httputil"
	"net/netip"
	"net/url"
	"strings"
)

// NewHAProxy creates a reverse proxy forwarding HTTP and WebSocket traffic to Home Assistant.
func NewHAProxy(targetURL string, statusFn func(context.Context) StatusSnapshot) (http.Handler, error) {
	parsed, err := url.Parse(strings.TrimRight(strings.TrimSpace(targetURL), "/"))
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return nil, fmt.Errorf("invalid HA target URL %q", targetURL)
	}

	proxy := &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(parsed)
			// Preserve the incoming Host header so HA links and WebSocket Origin checks work on the mesh domain.
			pr.Out.Host = pr.In.Host
			pr.SetXForwarded()
			if clientIP := strings.TrimSpace(pr.In.Header.Get("X-Fleet-Client-IP")); clientIP != "" {
				if addr, parseErr := netip.ParseAddr(clientIP); parseErr == nil {
					pr.Out.Header.Set("X-Forwarded-For", addr.String())
				}
			}
			if proto := strings.TrimSpace(pr.In.Header.Get("X-Forwarded-Proto")); proto != "" {
				pr.Out.Header.Set("X-Forwarded-Proto", proto)
			}
		},
		ModifyResponse: func(resp *http.Response) error {
			// Fleet embeds mesh plugin UIs via allow_parent_domain_framing.
			resp.Header.Del("X-Frame-Options")
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, _ error) {
			snap := StatusSnapshot{}
			if statusFn != nil {
				snap = statusFn(r.Context())
			}
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.WriteHeader(http.StatusServiceUnavailable)
			state := html.EscapeString(snap.Supervisor.State)
			if state == "" {
				state = "starting"
			}
			errMsg := html.EscapeString(snap.Supervisor.LastError)
			errBlock := ""
			if errMsg != "" {
				errBlock = `<p class="err">Last error: ` + errMsg + `</p>`
			}
			_, _ = fmt.Fprintf(w, `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta http-equiv="refresh" content="3">
  <title>Home Assistant Starting — big-boi-home</title>
  <style>
    body { font-family: system-ui, -apple-system, sans-serif; max-width: 640px; margin: 4rem auto; padding: 0 1.25rem; color: #1f2937; }
    .card { border: 1px solid #e5e7eb; border-radius: 12px; padding: 1.5rem; background: #f9fafb; }
    code { background: #e5e7eb; padding: 0.15rem 0.35rem; border-radius: 4px; }
    .err { color: #b91c1c; font-size: 0.9rem; }
  </style>
</head>
<body>
  <div class="card">
    <h2>Home Assistant Core is %s</h2>
    <p>First-time <code>uv</code> installation and startup can take a few minutes. This page refreshes automatically.</p>
    %s
    <p><a href="/_fleet">Open big-boi-home onboarding &amp; status</a></p>
  </div>
</body>
</html>`, state, errBlock)
		},
	}

	return proxy, nil
}

// NewRingAuthProxy creates a reverse proxy forwarding /_fleet/ring-auth/* to ring-mqtt's local 2FA web UI.
func NewRingAuthProxy(targetURL string, statusFn func(context.Context) StatusSnapshot) (http.Handler, error) {
	parsed, err := url.Parse(strings.TrimRight(strings.TrimSpace(targetURL), "/"))
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return nil, fmt.Errorf("invalid ring-mqtt auth target URL %q", targetURL)
	}

	proxy := &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(parsed)
		},
		ModifyResponse: func(resp *http.Response) error {
			resp.Header.Del("X-Frame-Options")
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, _ error) {
			snap := StatusSnapshot{}
			if statusFn != nil {
				snap = statusFn(r.Context())
			}
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			statusCode := http.StatusServiceUnavailable
			heading := "Ring-MQTT Authenticator Unavailable"
			detail := "Enable <code>runtime.ringMqtt.enabled</code> in plugin config to start Ring-MQTT."
			if snap.RingMQTT != nil && snap.RingMQTT.Enabled {
				switch snap.RingMQTT.State {
				case "connected":
					statusCode = http.StatusOK
					heading = "Ring-MQTT Is Already Connected"
					detail = "ring-mqtt shuts down its temporary sign-in UI automatically once authenticated. If you need to re-authenticate, delete <code>ring-state.json</code> or restart after clearing the token."
				case "bootstrapping", "starting", "restarting":
					heading = "Ring-MQTT Is " + html.EscapeString(snap.RingMQTT.State)
					detail = "Waiting for the local 2FA sign-in UI on port 55123. Refresh in a few seconds."
				case "error":
					heading = "Ring-MQTT Error"
					detail = html.EscapeString(snap.RingMQTT.LastError)
				}
			}
			w.WriteHeader(statusCode)
			_, _ = fmt.Fprintf(w, `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <title>%s — big-boi-home</title>
  <style>
    body { font-family: system-ui, -apple-system, sans-serif; max-width: 640px; margin: 4rem auto; padding: 0 1.25rem; color: #1f2937; }
    .card { border: 1px solid #e5e7eb; border-radius: 12px; padding: 1.5rem; background: #f9fafb; }
    code { background: #e5e7eb; padding: 0.15rem 0.35rem; border-radius: 4px; }
  </style>
</head>
<body>
  <div class="card">
    <h2>%s</h2>
    <p>%s</p>
    <p><a href="/_fleet">Back to big-boi-home status</a> &middot; <a href="/">Open Home Assistant UI</a></p>
  </div>
</body>
</html>`, heading, heading, detail)
		},
	}

	return proxy, nil
}
