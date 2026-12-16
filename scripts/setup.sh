#!/usr/bin/env bash
set -euo pipefail

# Host-agnostic onboarding script for big-boi-home.
# Bootstraps the uv Home Assistant Core runtime, installs the Fleet plugin,
# waits for Home Assistant HTTP readiness, and links the HA long-lived token in 1Password.

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PLUGIN_NAME="big-boi-home"
STATE_DIR="${FLEET_STATE_DIR:-$HOME/.fleet}"
DATA_DIR="${DATA_DIR:-$HOME/.local/share/$PLUGIN_NAME}"
VAULT="FleetAgent"
ITEM="plugin-$PLUGIN_NAME"
SKIP_TOKEN=false
TOKEN_ONLY=false
FROM_RELEASE=false
WITH_RING_ALARM=false
HA_URL="${HA_URL:-http://127.0.0.1:8123}"
PLUGIN_URL="http://127.0.0.1:18435"

usage() {
  cat <<'EOF'
usage: scripts/setup.sh [options]

Options:
  --skip-token         Bootstrap HA Core and install/start the Fleet plugin without prompting for HA_TOKEN
  --token-only         Only prompt for the HA long-lived token, save to 1Password, restart plugin, and verify
  --from-release       Install from GitHub release (github:bdatdo0601/big-boi-home) instead of building locally
  --with-ring-alarm    Also bootstrap mosquitto + ring-mqtt and enable runtime.ringMqtt.enabled
  --vault <name>       1Password vault name (default: FleetAgent)
  --item <name>        1Password item name (default: plugin-big-boi-home)
  --state-dir <dir>    Fleet state directory (default: ~/.fleet)
  -h, --help           Show this help
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --skip-token) SKIP_TOKEN=true; shift ;;
    --token-only) TOKEN_ONLY=true; shift ;;
    --from-release) FROM_RELEASE=true; shift ;;
    --with-ring-alarm) WITH_RING_ALARM=true; shift ;;
    --vault) VAULT="$2"; shift 2 ;;
    --item) ITEM="$2"; shift 2 ;;
    --state-dir) STATE_DIR="$2"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "unknown option: $1" >&2; usage >&2; exit 2 ;;
  esac
done

resolve_fleet_bin() {
  if command -v fleet >/dev/null 2>&1; then
    command -v fleet
    return 0
  fi
  for p in /usr/local/libexec/fleet/fleet /opt/homebrew/bin/fleet /usr/local/bin/fleet; do
    if [[ -x "$p" ]]; then
      echo "$p"
      return 0
    fi
  done
  return 1
}

detect_lan_ip() {
  if [[ "$(uname -s)" == "Darwin" ]]; then
    local iface=""
    iface="$(route -n get default 2>/dev/null | awk '/interface:/{print $2; exit}' || true)"
    if [[ -n "$iface" ]]; then
      local ip=""
      ip="$(ipconfig getifaddr "$iface" 2>/dev/null || true)"
      if [[ -n "$ip" ]]; then
        echo "$ip"
        return 0
      fi
    fi
  elif command -v ip >/dev/null 2>&1; then
    local ip=""
    ip="$(ip route get 1.1.1.1 2>/dev/null | awk '{for(i=1;i<=NF;i++) if($i=="src"){print $(i+1); exit}}' || true)"
    if [[ -n "$ip" ]]; then
      echo "$ip"
      return 0
    fi
  fi
  echo "<host-lan-ip>"
}

detect_mesh_url() {
  local fleet_bin="$1"
  local dom=""
  dom="$("$fleet_bin" status --state-dir "$STATE_DIR" --json 2>/dev/null | sed -n 's/.*"tls_domain"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' | head -n 1 || true)"
  if [[ -n "$dom" ]]; then
    echo "https://home.$dom"
  else
    echo "https://home.<your-mesh-domain>"
  fi
}

require_cmd() {
  local cmd="$1"
  local hint="$2"
  if ! command -v "$cmd" >/dev/null 2>&1; then
    echo "error: missing required command '$cmd' ($hint)" >&2
    exit 1
  fi
}

FLEET_BIN="$(resolve_fleet_bin)" || {
  echo "error: 'fleet' CLI not found in PATH or /usr/local/libexec/fleet/fleet" >&2
  exit 1
}
require_cmd uv "install via 'brew install uv' or https://docs.astral.sh/uv/"
require_cmd curl "curl is required for health probes"

if [[ "$TOKEN_ONLY" == false ]]; then
  BOOTSTRAP_FLAGS=(--data-dir "$DATA_DIR")
  if [[ "$WITH_RING_ALARM" == true ]]; then
    require_cmd mosquitto "install via 'brew install mosquitto'"
    require_cmd node "install via 'brew install node'"
    require_cmd npm "install via 'brew install node'"
    BOOTSTRAP_FLAGS+=(--ring-mqtt)
  fi

  STAGE_DIR="$REPO_ROOT/dist-stage"
  if [[ "$FROM_RELEASE" == true ]]; then
    echo "==> Installing big-boi-home from GitHub release..."
    "$FLEET_BIN" plugin install --state-dir "$STATE_DIR" "github:bdatdo0601/$PLUGIN_NAME"
    BIN_PATH="$STATE_DIR/plugins/$PLUGIN_NAME/runtime/$PLUGIN_NAME"
    echo "==> Bootstrapping Home Assistant Core uv venv at $DATA_DIR..."
    DATA_DIR="$DATA_DIR" "$BIN_PATH" bootstrap "${BOOTSTRAP_FLAGS[@]}"
  else
    require_cmd go "Go toolchain is required for local builds (or pass --from-release)"
    echo "==> Building big-boi-home binary..."
    rm -rf "$STAGE_DIR"
    mkdir -p "$STAGE_DIR/runtime"
    (cd "$REPO_ROOT" && CGO_ENABLED=0 go build -trimpath -o "$STAGE_DIR/runtime/$PLUGIN_NAME" ./cmd/big-boi-home)
    cp "$REPO_ROOT/fleet-plugin/manifest.json" "$STAGE_DIR/manifest.json"
    cp -R "$REPO_ROOT/fleet-plugin/schemas" "$STAGE_DIR/schemas"
    cp -R "$REPO_ROOT/fleet-plugin/skills" "$STAGE_DIR/skills"

    echo "==> Bootstrapping Home Assistant Core uv venv at $DATA_DIR..."
    "$STAGE_DIR/runtime/$PLUGIN_NAME" bootstrap "${BOOTSTRAP_FLAGS[@]}"

    echo "==> Installing Fleet plugin from $STAGE_DIR..."
    "$FLEET_BIN" plugin install --state-dir "$STATE_DIR" "$STAGE_DIR"
    rm -rf "$STAGE_DIR"
  fi

  if [[ "$WITH_RING_ALARM" == true ]]; then
    echo "==> Enabling managed Ring Alarm bridge (runtime.ringMqtt.enabled=true)..."
    "$FLEET_BIN" plugin config set --state-dir "$STATE_DIR" --json-data '{"runtime":{"ringMqtt":{"enabled":true}}}' "$PLUGIN_NAME"
  fi

  echo "==> Waiting for plugin healthz ($PLUGIN_URL/healthz)..."
  for _ in $(seq 1 30); do
    if curl -fsS "$PLUGIN_URL/healthz" >/dev/null 2>&1; then
      break
    fi
    sleep 1
  done

  echo "==> Waiting for Home Assistant Core ($HA_URL/)..."
  ha_ready=false
  for _ in $(seq 1 120); do
    code="$(curl -s -o /dev/null -w '%{http_code}' "$HA_URL/" || true)"
    if [[ "$code" == "200" || "$code" == "302" ]]; then
      ha_ready=true
      break
    fi
    sleep 2
  done
  if [[ "$ha_ready" != true ]]; then
    echo "warning: Home Assistant did not answer within 240s; inspect $DATA_DIR/ha-core.log" >&2
  fi
fi

LAN_IP="$(detect_lan_ip)"
MESH_URL="$(detect_mesh_url "$FLEET_BIN")"

echo ""
echo "Home Assistant UI URLs:"
echo "  Mesh (SSO-protected): $MESH_URL"
echo "  LAN (local network):  http://$LAN_IP:8123"
echo "  Plugin status page:   $MESH_URL/_fleet"
if [[ "$WITH_RING_ALARM" == true ]]; then
  echo "  Ring Alarm 2FA UI:    $MESH_URL/_fleet/ring-auth/"
fi

if [[ "$SKIP_TOKEN" == true ]]; then
  echo ""
  echo "Next steps:"
  echo "  1. Open $MESH_URL (or http://$LAN_IP:8123) and create your owner account."
  echo "  2. In Home Assistant: Profile -> Security -> Long-lived access tokens -> Create 'fleet-ha-plugin'."
  echo "  3. Run: $REPO_ROOT/scripts/setup.sh --token-only"
  exit 0
fi

require_cmd op "1Password CLI ('op') is required to store HA_TOKEN"
echo ""
echo "Complete browser onboarding first, then create a Long-Lived Access Token named 'fleet-ha-plugin' under Profile -> Security."
printf "Paste HA Long-Lived Access Token (input hidden): "
read -rs HA_TOKEN_INPUT
echo ""
if [[ -z "${HA_TOKEN_INPUT// /}" ]]; then
  echo "error: empty token provided" >&2
  exit 1
fi

echo "==> Saving ha_token to 1Password (op://$VAULT/$ITEM/ha_token)..."
"$FLEET_BIN" plugin setup --state-dir "$STATE_DIR" --non-interactive --vault "$VAULT" --item "$ITEM" --set "ha_token=$HA_TOKEN_INPUT" "$PLUGIN_NAME"
unset HA_TOKEN_INPUT

echo "==> Restarting $PLUGIN_NAME..."
"$FLEET_BIN" plugin restart --state-dir "$STATE_DIR" "$PLUGIN_NAME"

for _ in $(seq 1 60); do
  health_json="$(curl -fsS "$PLUGIN_URL/healthz" 2>/dev/null || true)"
  ha_code="$(curl -s -o /dev/null -w '%{http_code}' "$HA_URL/" || true)"
  if [[ "$ha_code" == "200" || "$ha_code" == "302" ]] && echo "$health_json" | grep -q '"ha_token_configured":true' && echo "$health_json" | grep -q '"connected":true'; then
    break
  fi
  sleep 1
done

echo "==> Running verification checks..."
"$STATE_DIR/plugins/$PLUGIN_NAME/runtime/$PLUGIN_NAME" doctor --data-dir "$DATA_DIR" --ha-url "$HA_URL" --url "$PLUGIN_URL"
"$FLEET_BIN" plugin doctor --state-dir "$STATE_DIR" "$PLUGIN_NAME"
