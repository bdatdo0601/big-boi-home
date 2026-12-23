package mcp

import (
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/bdatdo0601/big-boi-home/internal/config"
	"github.com/bdatdo0601/big-boi-home/internal/ha"
)

var interestingAttrKeys = []string{
	"friendly_name",
	"device_class",
	"unit_of_measurement",
	"brightness",
	"color_temp_kelvin",
	"rgb_color",
	"temperature",
	"target_temp_high",
	"target_temp_low",
	"current_temperature",
	"current_humidity",
	"hvac_mode",
	"hvac_modes",
	"hvac_action",
	"battery_level",
	"is_locked",
	"supported_features",
}

// Server exposes thin Home Assistant tools over MCP.
type Server struct {
	haClient   *ha.Client
	wsClient   *ha.WSClient
	supervisor *ha.Supervisor
	cfgStore   *config.Store
}

// NewServer constructs an MCP Server wrapping Home Assistant clients and config store.
func NewServer(haClient *ha.Client, wsClient *ha.WSClient, supervisor *ha.Supervisor, cfgStore *config.Store) *Server {
	return &Server{
		haClient:   haClient,
		wsClient:   wsClient,
		supervisor: supervisor,
		cfgStore:   cfgStore,
	}
}

func (s *Server) toolDefinitions() []toolDefinition {
	return []toolDefinition{
		{
			Name:        "ha_health",
			Description: "Check Home Assistant runtime, HTTP/WebSocket reachability, and token onboarding status.",
			InputSchema: map[string]any{"type": "object", "properties": map[string]any{}},
			Annotations: &toolAnnotations{ReadOnlyHint: true},
		},
		{
			Name:        "ha_list_states",
			Description: "List Home Assistant entities filtered by domain, area, prefix, state, or query.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"domain":        map[string]any{"type": "string", "description": "Optional HA domain (e.g. light, climate, lock, binary_sensor, sensor)"},
					"area":          map[string]any{"type": "string", "description": "Optional HA area name or area_id filter"},
					"entity_prefix": map[string]any{"type": "string", "description": "Optional entity_id prefix filter"},
					"state":         map[string]any{"type": "string", "description": "Optional exact state filter (e.g. on, off, unavailable)"},
					"query":         map[string]any{"type": "string", "description": "Optional substring match on entity_id or friendly_name"},
					"limit":         map[string]any{"type": "integer", "description": "Max entities to return (default 50, max 200)"},
				},
			},
			Annotations: &toolAnnotations{ReadOnlyHint: true},
		},
		{
			Name:        "ha_get_state",
			Description: "Fetch full current state and attributes for a single Home Assistant entity_id.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"entity_id": map[string]any{"type": "string", "description": "Target entity_id (e.g. light.living_room)"},
				},
				"required": []string{"entity_id"},
			},
			Annotations: &toolAnnotations{ReadOnlyHint: true},
		},
		{
			Name:        "ha_list_areas",
			Description: "List Home Assistant rooms/areas and their mapped entity_ids.",
			InputSchema: map[string]any{"type": "object", "properties": map[string]any{}},
			Annotations: &toolAnnotations{ReadOnlyHint: true},
		},
		{
			Name:        "ha_list_services",
			Description: "List available Home Assistant service domains, service names, and parameter schemas.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"domain": map[string]any{"type": "string", "description": "Optional domain filter (e.g. light, climate)"},
				},
			},
			Annotations: &toolAnnotations{ReadOnlyHint: true},
		},
		{
			Name:        "ha_get_history",
			Description: "Fetch recent state transitions for a single entity_id over a bounded time window.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"entity_id": map[string]any{"type": "string", "description": "Target entity_id"},
					"hours":     map[string]any{"type": "integer", "description": "Lookback window in hours (default 24, max 168)"},
				},
				"required": []string{"entity_id"},
			},
			Annotations: &toolAnnotations{ReadOnlyHint: true},
		},
		{
			Name:        "ha_camera_snapshot",
			Description: "Capture a camera image from Home Assistant and return it directly as an MCP image block plus metadata. Automatically upgrades dark/placeholder camera_proxy frames (e.g. WebRTC-only Google Nest cameras/doorbells) via live WebRTC keyframe capture or latest Nest event media.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"entity_id":   map[string]any{"type": "string", "description": "Target camera entity_id (e.g. camera.front_door_front_door)"},
					"source":      map[string]any{"type": "string", "description": "Optional capture mode: auto (default: proxy -> webrtc -> event_media), proxy, webrtc, or event_media"},
					"timeout_sec": map[string]any{"type": "integer", "description": "Optional timeout in seconds for live WebRTC capture (default 12, max 30)"},
				},
				"required": []string{"entity_id"},
			},
			Annotations: &toolAnnotations{ReadOnlyHint: true},
		},
		{
			Name:        "ha_call_service",
			Description: "Call a routine Home Assistant service (light, switch, climate, fan, media_player, scene, script, input_*). Security-sensitive domains must use ha_call_privileged_service.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"domain":    map[string]any{"type": "string", "description": "Target HA domain (e.g. light, climate)"},
					"service":   map[string]any{"type": "string", "description": "Service name (e.g. turn_on, set_temperature)"},
					"entity_id": map[string]any{"type": "string", "description": "Optional target entity_id"},
					"area_id":   map[string]any{"type": "string", "description": "Optional target area_id"},
					"data":      map[string]any{"type": "object", "description": "Optional HA service data fields (e.g. brightness_pct, temperature)"},
				},
				"required": []string{"domain", "service"},
			},
		},
		{
			Name:        "ha_call_privileged_service",
			Description: "Call a security-sensitive or disruptive Home Assistant service (lock, alarm_control_panel, cover, siren, homeassistant, camera, automation). Requires explicit user approval.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"domain":    map[string]any{"type": "string", "description": "Privileged HA domain (lock, alarm_control_panel, cover, siren, homeassistant, camera, automation)"},
					"service":   map[string]any{"type": "string", "description": "Service name (e.g. lock, unlock, open_cover)"},
					"entity_id": map[string]any{"type": "string", "description": "Optional target entity_id"},
					"area_id":   map[string]any{"type": "string", "description": "Optional target area_id"},
					"data":      map[string]any{"type": "object", "description": "Optional HA service data fields"},
				},
				"required": []string{"domain", "service"},
			},
			Annotations: &toolAnnotations{DestructiveHint: true},
		},
	}
}

func (s *Server) callTool(ctx context.Context, name string, rawArgs json.RawMessage) (toolCallResult, *rpcError) {
	switch name {
	case "ha_health":
		res, isErr := s.toolHealth(ctx)
		return textResult(res, isErr), nil
	case "ha_list_states":
		res, isErr := s.toolListStates(ctx, rawArgs)
		return textResult(res, isErr), nil
	case "ha_get_state":
		res, isErr := s.toolGetState(ctx, rawArgs)
		return textResult(res, isErr), nil
	case "ha_list_areas":
		res, isErr := s.toolListAreas(ctx)
		return textResult(res, isErr), nil
	case "ha_list_services":
		res, isErr := s.toolListServices(ctx, rawArgs)
		return textResult(res, isErr), nil
	case "ha_get_history":
		res, isErr := s.toolGetHistory(ctx, rawArgs)
		return textResult(res, isErr), nil
	case "ha_camera_snapshot":
		return s.toolCameraSnapshot(ctx, rawArgs), nil
	case "ha_call_service":
		res, isErr := s.toolCallService(ctx, rawArgs, false)
		return textResult(res, isErr), nil
	case "ha_call_privileged_service":
		res, isErr := s.toolCallService(ctx, rawArgs, true)
		return textResult(res, isErr), nil
	default:
		return toolCallResult{}, &rpcError{Code: -32601, Message: "unknown tool: " + name}
	}
}

func (s *Server) toolHealth(ctx context.Context) (string, bool) {
	probe := s.haClient.ProbeUnauthenticated(ctx)
	out := map[string]any{
		"ha_url":              s.haClient.BaseURL(),
		"ha_token_configured": s.haClient.HasToken(),
		"probe":               probe,
		"config_source":       s.cfgStore.Source(),
		"read_only":           s.cfgStore.Current().Guardrails.ReadOnly,
	}
	if s.supervisor != nil {
		out["supervisor"] = s.supervisor.Status()
	}
	if s.wsClient != nil {
		out["websocket"] = s.wsClient.Status()
	}
	if s.haClient.HasToken() && probe.Reachable {
		if cfg, err := s.haClient.GetConfig(ctx); err == nil {
			out["ha_version"] = cfg.Version
			out["location_name"] = cfg.LocationName
			out["time_zone"] = cfg.TimeZone
		}
		if states, err := s.haClient.ListStates(ctx); err == nil {
			out["entity_count"] = len(states)
		}
	} else if !s.haClient.HasToken() {
		out["next_step"] = "Complete Home Assistant onboarding and store the long-lived token via `fleet plugin setup big-boi-home`."
	}
	return marshalCompact(out)
}

func (s *Server) toolListStates(ctx context.Context, rawArgs json.RawMessage) (string, bool) {
	var args struct {
		Domain       string `json:"domain"`
		Area         string `json:"area"`
		EntityPrefix string `json:"entity_prefix"`
		State        string `json:"state"`
		Query        string `json:"query"`
		Limit        int    `json:"limit"`
	}
	if !unmarshalArgs(rawArgs, &args) {
		return "invalid arguments", true
	}
	states, err := s.haClient.ListStates(ctx)
	if err != nil {
		return err.Error(), true
	}

	limit := args.Limit
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}

	areaByEntity := s.resolveEntityAreaMap(ctx)
	wantDomain := strings.ToLower(strings.TrimSpace(args.Domain))
	wantArea := strings.ToLower(strings.TrimSpace(args.Area))
	wantPrefix := strings.ToLower(strings.TrimSpace(args.EntityPrefix))
	wantState := strings.ToLower(strings.TrimSpace(args.State))
	wantQuery := strings.ToLower(strings.TrimSpace(args.Query))

	type compactEntity struct {
		EntityID     string         `json:"entity_id"`
		State        string         `json:"state"`
		FriendlyName string         `json:"friendly_name,omitempty"`
		Area         string         `json:"area,omitempty"`
		LastChanged  string         `json:"last_changed,omitempty"`
		Attributes   map[string]any `json:"attributes,omitempty"`
	}

	items := make([]compactEntity, 0, min(limit, len(states)))
	totalMatched := 0
	for _, st := range states {
		dom, _, _ := strings.Cut(strings.ToLower(st.EntityID), ".")
		if wantDomain != "" && dom != wantDomain {
			continue
		}
		if wantPrefix != "" && !strings.HasPrefix(strings.ToLower(st.EntityID), wantPrefix) {
			continue
		}
		if wantState != "" && strings.ToLower(st.State) != wantState {
			continue
		}
		areaName := areaByEntity[st.EntityID]
		if wantArea != "" && !strings.Contains(strings.ToLower(areaName), wantArea) {
			continue
		}
		friendly, _ := st.Attributes["friendly_name"].(string)
		if wantQuery != "" {
			if !strings.Contains(strings.ToLower(st.EntityID), wantQuery) && !strings.Contains(strings.ToLower(friendly), wantQuery) {
				continue
			}
		}
		totalMatched++
		if len(items) >= limit {
			continue
		}
		items = append(items, compactEntity{
			EntityID:     st.EntityID,
			State:        st.State,
			FriendlyName: friendly,
			Area:         areaName,
			LastChanged:  st.LastChanged,
			Attributes:   trimAttributes(st.Attributes),
		})
	}
	return marshalCompact(map[string]any{
		"total_matched": totalMatched,
		"returned":      len(items),
		"entities":      items,
	})
}

func (s *Server) toolGetState(ctx context.Context, rawArgs json.RawMessage) (string, bool) {
	var args struct {
		EntityID string `json:"entity_id"`
	}
	if !unmarshalArgs(rawArgs, &args) || strings.TrimSpace(args.EntityID) == "" {
		return "entity_id is required", true
	}
	st, err := s.haClient.GetState(ctx, args.EntityID)
	if err != nil {
		return err.Error(), true
	}
	return marshalCompact(st)
}

func (s *Server) toolListAreas(ctx context.Context) (string, bool) {
	if s.wsClient == nil {
		return "WebSocket client unavailable", true
	}
	areas, err := s.wsClient.ListAreas(ctx)
	if err != nil {
		return err.Error(), true
	}
	ents, _ := s.wsClient.ListEntityRegistry(ctx)
	deviceAreas := s.deviceAreaMap(ctx)

	byArea := make(map[string][]string, len(areas))
	for _, e := range ents {
		if e.Disabled != nil {
			continue
		}
		areaID := cmp.Or(e.AreaID, deviceAreas[e.DeviceID])
		if areaID != "" {
			byArea[areaID] = append(byArea[areaID], e.EntityID)
		}
	}
	type areaOut struct {
		AreaID   string   `json:"area_id"`
		Name     string   `json:"name"`
		Entities []string `json:"entities,omitempty"`
	}
	out := make([]areaOut, 0, len(areas))
	for _, a := range areas {
		slices.Sort(byArea[a.AreaID])
		out = append(out, areaOut{AreaID: a.AreaID, Name: a.Name, Entities: byArea[a.AreaID]})
	}
	return marshalCompact(map[string]any{"areas": out})
}

func (s *Server) toolListServices(ctx context.Context, rawArgs json.RawMessage) (string, bool) {
	var args struct {
		Domain string `json:"domain"`
	}
	if !unmarshalArgs(rawArgs, &args) {
		return "invalid arguments", true
	}
	services, err := s.haClient.ListServices(ctx)
	if err != nil {
		return err.Error(), true
	}
	want := strings.ToLower(strings.TrimSpace(args.Domain))
	if want == "" {
		type domainSummary struct {
			Domain   string   `json:"domain"`
			Services []string `json:"services"`
		}
		summary := make([]domainSummary, 0, len(services))
		for _, sd := range services {
			names := slices.Sorted(maps.Keys(sd.Services))
			summary = append(summary, domainSummary{Domain: sd.Domain, Services: names})
		}
		return marshalCompact(map[string]any{"domains": summary})
	}
	var filtered []ha.ServiceDomain
	for _, sd := range services {
		if strings.EqualFold(sd.Domain, want) {
			filtered = append(filtered, sd)
		}
	}
	return marshalCompact(map[string]any{"domains": filtered})
}

func (s *Server) toolGetHistory(ctx context.Context, rawArgs json.RawMessage) (string, bool) {
	var args struct {
		EntityID string `json:"entity_id"`
		Hours    int    `json:"hours"`
	}
	if !unmarshalArgs(rawArgs, &args) || strings.TrimSpace(args.EntityID) == "" {
		return "entity_id is required", true
	}
	hist, err := s.haClient.GetHistory(ctx, args.EntityID, args.Hours)
	if err != nil {
		return err.Error(), true
	}
	return marshalCompact(map[string]any{
		"entity_id": args.EntityID,
		"hours":     cmp.Or(args.Hours, 24),
		"series":    hist,
	})
}

func (s *Server) toolCameraSnapshot(ctx context.Context, rawArgs json.RawMessage) toolCallResult {
	var args struct {
		EntityID   string `json:"entity_id"`
		Source     string `json:"source"`
		TimeoutSec int    `json:"timeout_sec"`
	}
	if !unmarshalArgs(rawArgs, &args) || strings.TrimSpace(args.EntityID) == "" {
		return textResult("entity_id is required", true)
	}
	var timeout time.Duration
	if args.TimeoutSec > 0 {
		timeout = time.Duration(args.TimeoutSec) * time.Second
	}
	snap, err := ha.CaptureCameraSnapshot(ctx, s.haClient, s.wsClient, args.EntityID, ha.CameraSnapshotOptions{
		Source:  args.Source,
		Timeout: timeout,
	})
	if err != nil {
		return textResult(err.Error(), true)
	}
	metaText, isErr := marshalCompact(snap)
	if isErr {
		return textResult(metaText, true)
	}
	return toolCallResult{
		Content: []contentBlock{
			{Type: "text", Text: metaText},
			{
				Type:     "image",
				Data:     base64.StdEncoding.EncodeToString(snap.Data),
				MimeType: snap.MIMEType,
			},
		},
		StructuredContent: snap,
		IsError:           false,
	}
}

func (s *Server) toolCallService(ctx context.Context, rawArgs json.RawMessage, privileged bool) (string, bool) {
	var args struct {
		Domain   string         `json:"domain"`
		Service  string         `json:"service"`
		EntityID string         `json:"entity_id"`
		AreaID   string         `json:"area_id"`
		Data     map[string]any `json:"data"`
	}
	if !unmarshalArgs(rawArgs, &args) {
		return "invalid arguments", true
	}
	domain := strings.ToLower(strings.TrimSpace(args.Domain))
	service := strings.ToLower(strings.TrimSpace(args.Service))
	if domain == "" || service == "" {
		return "domain and service are required", true
	}

	cfg := s.cfgStore.Current()
	if cfg.Guardrails.ReadOnly {
		return "big-boi-home is currently in readOnly mode (guardrails.readOnly=true); service calls are blocked", true
	}

	isPrivDomain := config.IsPrivilegedDomain(domain)
	if privileged {
		if !isPrivDomain {
			return fmt.Sprintf("domain %q is not a privileged domain; use ha_call_service instead", domain), true
		}
	} else {
		if isPrivDomain {
			return fmt.Sprintf("domain %q is security-sensitive; use ha_call_privileged_service so the owner can approve it", domain), true
		}
		if !cfg.Guardrails.IsDomainAllowedWrite(domain) {
			return fmt.Sprintf("domain %q is not in guardrails.allowedWriteDomains", domain), true
		}
	}

	payload := make(map[string]any, len(args.Data)+2)
	for k, v := range args.Data {
		payload[k] = v
	}
	if id := strings.TrimSpace(args.EntityID); id != "" {
		payload["entity_id"] = id
	}
	if area := strings.TrimSpace(args.AreaID); area != "" {
		payload["area_id"] = area
	}

	changed, err := s.haClient.CallService(ctx, domain, service, payload)
	if err != nil {
		return err.Error(), true
	}
	return marshalCompact(map[string]any{
		"ok":             true,
		"domain":         domain,
		"service":        service,
		"changed_states": changed,
	})
}

func (s *Server) deviceAreaMap(ctx context.Context) map[string]string {
	out := make(map[string]string)
	if s.wsClient == nil {
		return out
	}
	devs, err := s.wsClient.ListDeviceRegistry(ctx)
	if err != nil {
		return out
	}
	for _, d := range devs {
		if d.ID != "" && d.AreaID != "" {
			out[d.ID] = d.AreaID
		}
	}
	return out
}

func (s *Server) resolveEntityAreaMap(ctx context.Context) map[string]string {
	out := make(map[string]string)
	if s.wsClient == nil || !s.wsClient.Status().Connected {
		return out
	}
	areas, err := s.wsClient.ListAreas(ctx)
	if err != nil {
		return out
	}
	areaNames := make(map[string]string, len(areas))
	for _, a := range areas {
		areaNames[a.AreaID] = a.Name
	}
	ents, err := s.wsClient.ListEntityRegistry(ctx)
	if err != nil {
		return out
	}
	deviceAreas := s.deviceAreaMap(ctx)
	for _, e := range ents {
		areaID := cmp.Or(e.AreaID, deviceAreas[e.DeviceID])
		if name, ok := areaNames[areaID]; ok {
			out[e.EntityID] = name
		}
	}
	return out
}

func trimAttributes(attrs map[string]any) map[string]any {
	if len(attrs) == 0 {
		return nil
	}
	trimmed := make(map[string]any)
	for _, k := range interestingAttrKeys {
		if v, ok := attrs[k]; ok && v != nil {
			trimmed[k] = v
		}
	}
	if len(trimmed) == 0 {
		return nil
	}
	return trimmed
}
