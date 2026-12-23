---
name: big-boi-home
description: Inspect and control Home Assistant entities (lights, Nest thermostats, Ring doorbells/locks, areas, history) via `mcp__big-boi-home__*` tools.
mcp_servers: [big-boi-home]
exposure: personal_devices
fleet_tags: [personal]
---

# Big Boi Home Assistant Skill

Use `mcp__big-boi-home__ha_*` tools to read home state and control devices provisioned in Home Assistant (Nest, Ring, smart lights, switches, scenes).

## Safety & Approval Rules

1. **Discover before acting:** Always call `mcp__big-boi-home__ha_list_states` or `mcp__big-boi-home__ha_list_areas` to verify exact `entity_id`s before calling a service. Never guess entity IDs.
2. **Discover schemas dynamically:** Call `mcp__big-boi-home__ha_list_services({ domain })` when unsure which service name or `data` parameters a domain expects.
3. **Narrow approval boundary:**
   - Routine controls (`light`, `switch`, `climate`, `fan`, `media_player`, `scene`, `script`, `input_*`) use `mcp__big-boi-home__ha_call_service`.
   - Security-sensitive or disruptive actions (`lock`, `alarm_control_panel`, `cover`, `siren`, `homeassistant`, `camera`, `automation`) MUST use `mcp__big-boi-home__ha_call_privileged_service`, which triggers interactive owner approval.
4. **Onboarding incomplete:** If `ha_health` reports `ha_token_configured: false`, instruct the owner to open the Home Assistant UI (`https://home.<your-mesh-domain>` or `/_fleet`), create the `fleet-ha-plugin` long-lived token, and run `./scripts/setup.sh --token-only` (or `fleet plugin setup big-boi-home`).

## Common Workflows

- **"Check camera / is someone or a car at the front door?"**:
  1. Call `mcp__big-boi-home__ha_list_states({ domain: "camera" })` to find the camera `entity_id` (e.g. `camera.front_door_front_door`).
  2. Call `mcp__big-boi-home__ha_camera_snapshot({ entity_id })` (read-only). It returns the image directly into your vision context plus metadata (`source`, `stats`, `likely_placeholder`, `warning`), and automatically upgrades dark WebRTC placeholders (e.g. Google Nest Doorbell) via live WebRTC capture or latest Nest event media.
  3. Never use `camera.snapshot` via `ha_call_privileged_service`, loopback `curl`, or spawned agents to copy snapshot files — use `ha_camera_snapshot` directly.
- **"Show me home status" / status overview:**
  1. Call `mcp__big-boi-home__ha_list_states` across relevant domains (`climate`, `lock`, `light`, `binary_sensor`) or call `ha_list_areas`.
  2. When rendering a rich status summary in Fleet Assistant chat, call `render_a2ui` with grouped status cards (Climate, Security/Doorbell, Lights) and action buttons for quick toggles.
- **"Turn on/dim lights in <room>"**:
  1. Call `ha_list_states({ domain: "light", area: "<room>" })`.
  2. Call `ha_call_service({ domain: "light", service: "turn_on", entity_id, data: { brightness_pct } })`.
- **"Set thermostat to X degrees"**:
  1. Call `ha_list_states({ domain: "climate" })` to inspect `hvac_mode` and unit system.
  2. Call `ha_call_service({ domain: "climate", service: "set_temperature", entity_id, data: { temperature } })`.
- **"Lock/unlock front door" or "Open/close garage"**:
  1. Call `ha_list_states({ domain: "lock" })` (or `"cover"`).
  2. Call `ha_call_privileged_service({ domain: "lock", service: "lock", entity_id })` and wait for explicit approval.
- **"Adjust event notifications"**:
  Direct the owner to `fleet plugin config set big-boi-home ...` (or Fleet Settings UI -> `big-boi-home`), e.g. `events.doorbellMotion`, `events.quietHours`, or `events.ignoreEntities`.
