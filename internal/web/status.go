package web

import (
	"context"
	"encoding/json"
	"fmt"
	"html"
	"net/http"

	"github.com/bdatdo0601/big-boi-home/internal/config"
	"github.com/bdatdo0601/big-boi-home/internal/ha"
)

// StatusSnapshot summarizes plugin, runtime, and Home Assistant health without exposing secrets.
type StatusSnapshot struct {
	Plugin          string              `json:"plugin"`
	Version         string              `json:"version"`
	HAURL           string              `json:"ha_url"`
	TokenConfigured bool                `json:"ha_token_configured"`
	ConfigSource    string              `json:"config_source"`
	Probe           ha.ProbeResult      `json:"probe"`
	Supervisor      ha.SupervisorStatus `json:"supervisor"`
	RingMQTT        *ha.RingMQTTStatus  `json:"ring_mqtt,omitempty"`
	WebSocket       ha.WSStatus         `json:"websocket"`
	Config          config.PluginConfig `json:"config"`
}

// ServeStatusJSON writes StatusSnapshot as JSON for /_fleet/api/status.
func ServeStatusJSON(statusFn func(context.Context) StatusSnapshot) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(statusFn(r.Context()))
	}
}

// ServeStatusPage renders /_fleet with onboarding steps and live health checks.
func ServeStatusPage(statusFn func(context.Context) StatusSnapshot) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		snap := statusFn(r.Context())
		w.Header().Set("Content-Type", "text/html; charset=utf-8")

		runtimeReady := !snap.Supervisor.Managed || snap.Supervisor.State == "running"
		haOnline := snap.Probe.Reachable
		tokenLinked := snap.TokenConfigured
		wsConnected := snap.WebSocket.Connected

		badge := func(ok bool, yes, no string) string {
			if ok {
				return `<span class="ok">` + yes + `</span>`
			}
			return `<span class="warn">` + no + `</span>`
		}

		ringButton := ""
		ringLine := `<li><strong>Ring Alarm Bridge:</strong> <span class="warn">Disabled</span> (set <code>runtime.ringMqtt.enabled=true</code> to enable)</li>`
		if snap.RingMQTT != nil && snap.RingMQTT.Enabled {
			ringOK := snap.RingMQTT.State == "connected"
			ringLabel := snap.RingMQTT.State
			if snap.RingMQTT.AuthUIReachable && !ringOK {
				ringButton = ` <a class="btn" href="/_fleet/ring-auth/">Sign in to Ring (2FA)</a>`
			}
			ringLine = fmt.Sprintf(
				`<li><strong>Ring Alarm Bridge:</strong> %s (state: <code>%s</code>, mosquitto: <code>%s</code>, mqtt=%v)</li>`,
				badge(ringOK, "Connected", "Action needed / "+html.EscapeString(ringLabel)),
				html.EscapeString(ringLabel),
				html.EscapeString(snap.RingMQTT.MosquittoState),
				snap.RingMQTT.MQTTReachable,
			)
		}

		_, _ = fmt.Fprintf(w, `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <title>big-boi-home Status</title>
  <style>
    body { font-family: system-ui, -apple-system, sans-serif; max-width: 760px; margin: 2.5rem auto; padding: 0 1.25rem; color: #111827; line-height: 1.5; }
    .card { border: 1px solid #e5e7eb; border-radius: 12px; padding: 1.25rem 1.5rem; margin-bottom: 1rem; background: #fff; }
    .ok { color: #047857; font-weight: 600; }
    .warn { color: #b45309; font-weight: 600; }
    code, pre { background: #f3f4f6; border-radius: 6px; padding: 0.15rem 0.35rem; font-size: 0.9rem; }
    pre { padding: 0.75rem 1rem; overflow-x: auto; }
    ul { padding-left: 1.25rem; }
    a.btn { display: inline-block; margin-right: 0.5rem; padding: 0.5rem 0.9rem; background: #111827; color: #fff; text-decoration: none; border-radius: 8px; font-weight: 500; }
  </style>
</head>
<body>
  <h1>big-boi-home <small>(%s)</small></h1>
  <p><a class="btn" href="/">Open Home Assistant UI</a>%s</p>

  <div class="card">
    <h2>Checklist</h2>
    <ul>
      <li><strong>Runtime:</strong> %s (state: <code>%s</code>)</li>
      <li><strong>Home Assistant HTTP:</strong> %s (root=%d, api=%d)</li>
      <li><strong>1Password Token:</strong> %s</li>
      <li><strong>WebSocket Events:</strong> %s</li>
      %s
      <li><strong>Write Guardrail:</strong> <code>readOnly=%v</code> (source: <code>%s</code>)</li>
    </ul>
  </div>

  <div class="card">
    <h2>Onboarding Steps</h2>
    <ol>
      <li>Open the <a href="/">Home Assistant UI</a> and create your owner account.</li>
      <li>Go to <strong>Profile -&gt; Security -&gt; Long-lived access tokens</strong> and create <code>fleet-ha-plugin</code>.</li>
      <li>Link the token in 1Password (never stored in config) and restart the plugin:
        <pre>fleet plugin setup big-boi-home
fleet plugin restart big-boi-home</pre>
      </li>
      <li>Add Nest, Ring, and smart lights under <strong>Settings -&gt; Devices &amp; services</strong> in Home Assistant.</li>
      <li>Optional Ring Alarm Base Station: enable <code>runtime.ringMqtt.enabled</code>, sign in at <a href="/_fleet/ring-auth/">/_fleet/ring-auth/</a>, and add the <strong>MQTT</strong> integration in Home Assistant targeting <code>127.0.0.1:1883</code>.</li>
    </ol>
  </div>
</body>
</html>`,
			html.EscapeString(snap.Version),
			ringButton,
			badge(runtimeReady, "Ready", "Pending"),
			html.EscapeString(snap.Supervisor.State),
			badge(haOnline, "Online", "Starting"),
			snap.Probe.RootStatus,
			snap.Probe.APIStatus,
			badge(tokenLinked, "Configured", "Not linked yet"),
			badge(wsConnected, "Connected", "Disconnected"),
			ringLine,
			snap.Config.Guardrails.ReadOnly,
			html.EscapeString(snap.ConfigSource),
		)
	}
}
