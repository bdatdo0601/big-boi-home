# big-boi-home

Host-agnostic Fleet plugin that bundles **Home Assistant Core** inside a plugin-managed `uv` virtualenv (`~/.local/share/big-boi-home`), reverse-proxies the full Home Assistant UI onto `https://home.<your-mesh-domain>` (mesh-only with Home Assistant native login for browsers and mobile Companion Apps), exposes a loopback-only generic MCP server (`POST /mcp`), and streams filtered `home.*` events (`GET /events/stream`).

Fleet stays completely free of vendor-specific device logic; Nest, Ring, Philips Hue, Matter, and Zigbee integrations live inside Home Assistant.

## Quickstart

### Prerequisites

- `uv` (`brew install uv` on macOS, or `https://docs.astral.sh/uv/`) — `homeassistant` requires Python `>=3.14.2` (auto-managed by `uv`)
- `fleet` CLI configured on your host
- `op` (1Password CLI) for storing the Home Assistant long-lived token (`FleetAgent/plugin-big-boi-home`)
- `go` (`>=1.24`, only required if building locally instead of `--from-release`)

### 1. Bootstrap HA Core and Install the Plugin

```bash
./scripts/setup.sh --skip-token
```

To also bundle the Ring Alarm bridge (`mosquitto` + `ring-mqtt`), pass `--with-ring-alarm`:

```bash
./scripts/setup.sh --with-ring-alarm --skip-token
```

Or install from the published GitHub Release:

```bash
./scripts/setup.sh --from-release --skip-token
```

### 2. Complete Browser Onboarding & Add Integrations

1. Open `https://home.<your-mesh-domain>` (mesh-only, works in web browsers and the Home Assistant Android/iOS Companion App) or `http://<host-lan-ip>:8123` on your LAN.
2. Create your owner admin account and enable MFA.
3. Add integrations under **Settings -> Devices & services**:
   - **Google Nest:** Register in the Google Device Access Console (US$5 fee), enable Smart Device Management API, publish OAuth consent screen to **Production**, and add **Google Nest**.
   - **Ring Cameras / Doorbells:** Add the built-in **Ring** integration and complete 2FA.
   - **Ring Alarm Base Station & Sensors (optional):** Enable `runtime.ringMqtt.enabled`, open `https://home.<your-mesh-domain>/_fleet/ring-auth/` to sign into Ring with 2FA, then add the **MQTT** integration (`127.0.0.1:1883`) in Home Assistant.
   - **Smart Lights:** Add **Philips Hue** (local bridge), **Matter**, or vendor integrations.
4. Create a Long-Lived Access Token named `fleet-ha-plugin` under **Profile -> Security -> Long-lived access tokens**.

### 3. Link Token in 1Password and Verify

```bash
./scripts/setup.sh --token-only
```

`fleet plugin run` resolves `op://FleetAgent/plugin-big-boi-home/ha_token` in memory and injects `HA_TOKEN` into the plugin process—never written to config files or git.

## Endpoints (Loopback `127.0.0.1:18435` / Mesh `https://home.<your-mesh-domain>`)

- `/` — Reverse proxy (HTTP + WebSocket) to the full Home Assistant UI
- `/_fleet` — Onboarding checklist and live runtime/token/WebSocket status
- `/_fleet/ring-auth/` — Mesh-proxied Ring 2FA authenticator UI (when `runtime.ringMqtt.enabled` is true)
- `/healthz` — JSON health check
- `/mcp` — Loopback-only Streamable HTTP MCP server (`ha_health`, `ha_list_states`, `ha_get_state`, `ha_list_areas`, `ha_list_services`, `ha_get_history`, `ha_call_service`, `ha_call_privileged_service`)
- `/events/stream` — Loopback-only SSE stream (`fleet.event.v1`) emitting `home.*` events
- `/internal/config-reload` — Loopback-only hot-reload trigger for Fleet plugin config

## Controlling Events & Guardrails

Configure via Fleet Settings UI or `fleet plugin config set big-boi-home ...`:

- `events.doorbellDing` (`true`), `events.doorbellMotion` (`false`), `events.securityState` (`true`), `events.climateAlerts` (`true`), `events.batteryLow` (`true`), `events.integrationHealth` (`true`)
- `events.allowEntities` / `events.ignoreEntities` entity glob filters
- `events.quietHours` (suppresses `info`-level events during configured hours)
- `guardrails.readOnly` (global write kill switch)
- **Narrow approval:** `ha_call_service` runs routine controls (`light`, `switch`, `climate`, `fan`, `media_player`, `scene`, `script`, `input_*`); `ha_call_privileged_service` (`lock`, `alarm_control_panel`, `cover`, `siren`, `homeassistant`, `camera`, `automation`) requires explicit approval.
