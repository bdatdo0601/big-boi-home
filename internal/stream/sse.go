// Package stream filters Home Assistant WebSocket events and serves Fleet-compatible SSE streams.
package stream

import (
	"cmp"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/bdatdo0601/big-boi-home/internal/config"
	"github.com/bdatdo0601/big-boi-home/internal/ha"
)

const (
	fleetEventSchemaVersionV1 = "fleet.event.v1"
	maxBufferRecords          = 500
)

// FleetEventEntity captures entity correlation fields matching Fleet's fleet.event.v1 schema.
type FleetEventEntity struct {
	Provider  string `json:"provider,omitempty"`
	Account   string `json:"account,omitempty"`
	ChannelID string `json:"channel_id,omitempty"`
}

// FleetBusEvent matches Fleet's internal/events.Event JSON contract for SSE stream ingestion.
type FleetBusEvent struct {
	SchemaVersion string            `json:"schema_version,omitempty"`
	Type          string            `json:"type"`
	Kind          string            `json:"kind,omitempty"`
	Severity      string            `json:"severity,omitempty"`
	Source        string            `json:"source,omitempty"`
	Actor         string            `json:"actor,omitempty"`
	Subject       string            `json:"subject,omitempty"`
	ChannelHint   string            `json:"channel_hint,omitempty"`
	DedupeKey     string            `json:"dedupe_key,omitempty"`
	Title         string            `json:"title,omitempty"`
	Summary       string            `json:"summary,omitempty"`
	Tags          []string          `json:"tags,omitempty"`
	Visibility    string            `json:"visibility,omitempty"`
	OccurredAt    string            `json:"occurred_at,omitempty"`
	Entity        *FleetEventEntity `json:"entity,omitempty"`
	Payload       map[string]any    `json:"payload,omitempty"`
	CreatedAt     string            `json:"created_at,omitempty"`
}

// Record wraps a FleetBusEvent with a monotonic cursor for SSE resumption.
type Record struct {
	Cursor int64
	Event  FleetBusEvent
}

// Broker filters HA events according to PluginConfig, applies cooldowns, and fans out SSE updates.
type Broker struct {
	cfgStore *config.Store
	nowFn    func() time.Time

	mu          sync.Mutex
	nextCursor  int64
	records     []Record
	cooldowns   map[string]time.Time
	subscribers map[chan struct{}]struct{}
}

// NewBroker constructs an SSE event broker backed by cfgStore.
func NewBroker(cfgStore *config.Store) *Broker {
	return &Broker{
		cfgStore:    cfgStore,
		nowFn:       time.Now,
		cooldowns:   make(map[string]time.Time),
		subscribers: make(map[chan struct{}]struct{}),
	}
}

// HandleWSEvent evaluates a Home Assistant WebSocket event and publishes matching home.* events.
func (b *Broker) HandleWSEvent(ev ha.WSEvent) {
	cfg := b.cfgStore.Current()
	if !cfg.Events.Enabled {
		return
	}
	now := b.nowFn().UTC()

	switch ev.EventType {
	case "ring_event":
		b.handleRingEvent(cfg.Events, ev, now)
	case "state_changed":
		var data ha.StateChangedData
		if err := json.Unmarshal(ev.Data, &data); err != nil || data.EntityID == "" {
			return
		}
		b.handleStateChanged(cfg.Events, data, now)
	}
}

// HandleHealthChange publishes home.integration.disconnected when HA WebSocket drops for >60s.
func (b *Broker) HandleHealthChange(connected bool, reason string) {
	cfg := b.cfgStore.Current()
	if !cfg.Events.Enabled || !cfg.Events.IntegrationHealth || connected {
		return
	}
	now := b.nowFn().UTC()
	b.publish(FleetBusEvent{
		Type:        "home.integration.disconnected",
		Kind:        "health",
		Severity:    "warning",
		Actor:       "homeassistant",
		Subject:     "Home Assistant WebSocket",
		ChannelHint: "general",
		DedupeKey:   "home:ha:ws_disconnected",
		Title:       "Home Assistant connection lost",
		Summary:     cmp.Or(strings.TrimSpace(reason), "WebSocket disconnected for over 60 seconds"),
		Tags:        []string{"home", "health"},
		Payload:     map[string]any{"reason": reason},
	}, now)
}

func (b *Broker) handleRingEvent(cfg config.EventsConfig, ev ha.WSEvent, now time.Time) {
	if !cfg.DoorbellDing {
		return
	}
	var payload map[string]any
	_ = json.Unmarshal(ev.Data, &payload)
	kind := strings.ToLower(strVal(payload["kind"]))
	if kind != "" && kind != "ding" {
		return
	}
	deviceID := cmp.Or(strVal(payload["device_id"]), strVal(payload["doorbot_id"]), "doorbell")
	if !b.allowCooldown("ding:"+deviceID, 10*time.Second, now) {
		return
	}
	b.publish(FleetBusEvent{
		Type:        "home.doorbell.ding",
		Kind:        "doorbell",
		Severity:    "attention",
		Actor:       "ring:" + deviceID,
		Subject:     "Doorbell",
		ChannelHint: "general",
		DedupeKey:   fmt.Sprintf("home:ding:%s:%d", deviceID, now.Unix()/10),
		Title:       "Doorbell pressed",
		Summary:     fmt.Sprintf("Doorbell %s rang", deviceID),
		Tags:        []string{"home", "doorbell"},
		Entity:      &FleetEventEntity{Provider: "homeassistant", Account: "ring", ChannelID: deviceID},
		Payload:     payload,
	}, now)
}

func (b *Broker) handleStateChanged(cfg config.EventsConfig, data ha.StateChangedData, now time.Time) {
	if data.NewState == nil || !cfg.EntityAllowed(data.EntityID) {
		return
	}
	newSt := data.NewState
	oldVal := ""
	if data.OldState != nil {
		oldVal = strings.ToLower(strings.TrimSpace(data.OldState.State))
	}
	newVal := strings.ToLower(strings.TrimSpace(newSt.State))
	domain, _, _ := strings.Cut(strings.ToLower(data.EntityID), ".")
	friendly := cmp.Or(strVal(newSt.Attributes["friendly_name"]), data.EntityID)
	deviceClass := strings.ToLower(strVal(newSt.Attributes["device_class"]))

	// 1. Doorbell ding via event or binary_sensor entity.
	if cfg.DoorbellDing && (deviceClass == "doorbell" || strings.Contains(strings.ToLower(data.EntityID), "doorbell_ding")) {
		isDing := false
		if domain == "binary_sensor" && newVal == "on" && oldVal != "on" {
			isDing = true
		} else if domain == "event" && newVal != "" && newVal != "unknown" && newVal != "unavailable" && newVal != oldVal {
			isDing = true
		}
		if isDing && b.allowCooldown("ding:"+data.EntityID, 10*time.Second, now) {
			b.publish(FleetBusEvent{
				Type:        "home.doorbell.ding",
				Kind:        "doorbell",
				Severity:    "attention",
				Actor:       data.EntityID,
				Subject:     friendly,
				ChannelHint: "general",
				DedupeKey:   fmt.Sprintf("home:ding:%s:%d", data.EntityID, now.Unix()/10),
				Title:       friendly + " rang",
				Summary:     fmt.Sprintf("Doorbell press detected on %s", friendly),
				Tags:        []string{"home", "doorbell"},
				Entity:      &FleetEventEntity{Provider: "homeassistant", Account: domain, ChannelID: data.EntityID},
				Payload:     map[string]any{"entity_id": data.EntityID, "state": newSt.State},
			}, now)
		}
		return
	}

	// 2. Doorbell/camera motion (opt-in, debounced).
	if cfg.DoorbellMotion && domain == "binary_sensor" && (deviceClass == "motion" || strings.Contains(strings.ToLower(data.EntityID), "motion")) {
		if newVal == "on" && oldVal != "on" {
			cooldown := time.Duration(cfg.MotionCooldownSeconds) * time.Second
			if b.allowCooldown("motion:"+data.EntityID, cooldown, now) {
				b.publishWithConfig(cfg, FleetBusEvent{
					Type:        "home.doorbell.motion",
					Kind:        "motion",
					Severity:    "info",
					Actor:       data.EntityID,
					Subject:     friendly,
					ChannelHint: "general",
					DedupeKey:   fmt.Sprintf("home:motion:%s:%d", data.EntityID, now.Unix()/maxInt64(int64(cfg.MotionCooldownSeconds), 1)),
					Title:       "Motion: " + friendly,
					Summary:     fmt.Sprintf("Motion detected by %s", friendly),
					Tags:        []string{"home", "motion"},
					Entity:      &FleetEventEntity{Provider: "homeassistant", Account: domain, ChannelID: data.EntityID},
					Payload:     map[string]any{"entity_id": data.EntityID, "state": newSt.State},
				}, now)
			}
		}
		return
	}

	// 3. Security devices (locks, alarms, garage covers).
	if cfg.SecurityState && (domain == "lock" || domain == "alarm_control_panel" || domain == "cover") {
		if oldVal != "" && oldVal != "unknown" && newVal != oldVal && newVal != "unknown" {
			b.publish(FleetBusEvent{
				Type:        "home.security.state_changed",
				Kind:        "security",
				Severity:    "attention",
				Actor:       data.EntityID,
				Subject:     friendly,
				ChannelHint: "general",
				DedupeKey:   fmt.Sprintf("home:security:%s:%s:%d", data.EntityID, newVal, now.Unix()/5),
				Title:       fmt.Sprintf("%s is %s", friendly, newSt.State),
				Summary:     fmt.Sprintf("%s changed from %s to %s", friendly, oldVal, newSt.State),
				Tags:        []string{"home", "security", domain},
				Entity:      &FleetEventEntity{Provider: "homeassistant", Account: domain, ChannelID: data.EntityID},
				Payload:     map[string]any{"entity_id": data.EntityID, "old_state": oldVal, "new_state": newSt.State},
			}, now)
		}
		return
	}

	// 4. Climate alerts (offline or out-of-bounds temperature).
	if cfg.ClimateAlerts && domain == "climate" {
		if newVal == "unavailable" && oldVal != "unavailable" && b.allowCooldown("climate-unavail:"+data.EntityID, 30*time.Minute, now) {
			b.publish(FleetBusEvent{
				Type:        "home.climate.alert",
				Kind:        "climate",
				Severity:    "warning",
				Actor:       data.EntityID,
				Subject:     friendly,
				ChannelHint: "general",
				DedupeKey:   fmt.Sprintf("home:climate-unavail:%s:%d", data.EntityID, now.Unix()/1800),
				Title:       friendly + " unavailable",
				Summary:     fmt.Sprintf("Thermostat %s went unavailable", friendly),
				Tags:        []string{"home", "climate"},
				Entity:      &FleetEventEntity{Provider: "homeassistant", Account: "climate", ChannelID: data.EntityID},
				Payload:     map[string]any{"entity_id": data.EntityID, "state": newSt.State},
			}, now)
			return
		}
		if tempF, ok := extractTempF(newSt.Attributes); ok {
			if tempF < cfg.ClimateMinF || tempF > cfg.ClimateMaxF {
				if b.allowCooldown("climate-temp:"+data.EntityID, 30*time.Minute, now) {
					b.publish(FleetBusEvent{
						Type:        "home.climate.alert",
						Kind:        "climate",
						Severity:    "warning",
						Actor:       data.EntityID,
						Subject:     friendly,
						ChannelHint: "general",
						DedupeKey:   fmt.Sprintf("home:climate-temp:%s:%d", data.EntityID, now.Unix()/1800),
						Title:       fmt.Sprintf("%s at %.1f°F", friendly, tempF),
						Summary:     fmt.Sprintf("%s temperature %.1f°F is outside %.0f–%.0f°F", friendly, tempF, cfg.ClimateMinF, cfg.ClimateMaxF),
						Tags:        []string{"home", "climate"},
						Entity:      &FleetEventEntity{Provider: "homeassistant", Account: "climate", ChannelID: data.EntityID},
						Payload:     map[string]any{"entity_id": data.EntityID, "temperature_f": tempF, "min_f": cfg.ClimateMinF, "max_f": cfg.ClimateMaxF},
					}, now)
				}
			}
		}
		return
	}

	// 5. Battery low.
	if cfg.BatteryLow && domain == "sensor" && deviceClass == "battery" {
		if pct, err := strconv.ParseFloat(newVal, 64); err == nil && pct >= 0 && pct < cfg.BatteryThresholdPct {
			if b.allowCooldown("battery:"+data.EntityID, 24*time.Hour, now) {
				b.publishWithConfig(cfg, FleetBusEvent{
					Type:        "home.battery.low",
					Kind:        "battery",
					Severity:    "info",
					Actor:       data.EntityID,
					Subject:     friendly,
					ChannelHint: "general",
					DedupeKey:   fmt.Sprintf("home:battery:%s:%d", data.EntityID, now.Unix()/86400),
					Title:       fmt.Sprintf("Low battery: %s (%.0f%%)", friendly, pct),
					Summary:     fmt.Sprintf("%s battery is at %.0f%% (below %.0f%%)", friendly, pct, cfg.BatteryThresholdPct),
					Tags:        []string{"home", "battery"},
					Entity:      &FleetEventEntity{Provider: "homeassistant", Account: "sensor", ChannelID: data.EntityID},
					Payload:     map[string]any{"entity_id": data.EntityID, "battery_pct": pct},
				}, now)
			}
		}
	}
}

func (b *Broker) allowCooldown(key string, window time.Duration, now time.Time) bool {
	if window <= 0 {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if last, ok := b.cooldowns[key]; ok && now.Sub(last) < window {
		return false
	}
	b.cooldowns[key] = now
	return true
}

func (b *Broker) publishWithConfig(cfg config.EventsConfig, ev FleetBusEvent, now time.Time) {
	if ev.Severity == "info" && cfg.QuietHours.InQuietHours(now) {
		return
	}
	b.publish(ev, now)
}

func (b *Broker) publish(ev FleetBusEvent, now time.Time) {
	ts := now.UTC().Format(time.RFC3339)
	ev.SchemaVersion = fleetEventSchemaVersionV1
	ev.Source = cmp.Or(ev.Source, "big-boi-home")
	ev.Visibility = cmp.Or(ev.Visibility, "private")
	ev.OccurredAt = cmp.Or(ev.OccurredAt, ts)
	ev.CreatedAt = cmp.Or(ev.CreatedAt, ts)

	b.mu.Lock()
	b.nextCursor++
	rec := Record{Cursor: b.nextCursor, Event: ev}
	b.records = append(b.records, rec)
	if len(b.records) > maxBufferRecords {
		b.records = b.records[len(b.records)-maxBufferRecords:]
	}
	subs := make([]chan struct{}, 0, len(b.subscribers))
	for ch := range b.subscribers {
		subs = append(subs, ch)
	}
	b.mu.Unlock()

	for _, ch := range subs {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func (b *Broker) subscribe() (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	b.mu.Lock()
	b.subscribers[ch] = struct{}{}
	b.mu.Unlock()
	return ch, func() {
		b.mu.Lock()
		delete(b.subscribers, ch)
		b.mu.Unlock()
	}
}

func (b *Broker) latestCursor() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.nextCursor
}

func (b *Broker) afterCursor(cursor int64) []Record {
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []Record
	for _, r := range b.records {
		if r.Cursor > cursor {
			out = append(out, r)
		}
	}
	return out
}

// ServeHTTP serves GET /events/stream as a Fleet-compatible SSE stream.
func (b *Broker) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	rawCursor := cmp.Or(strings.TrimSpace(r.URL.Query().Get("cursor")), strings.TrimSpace(r.Header.Get("Last-Event-ID")))
	cursor := b.latestCursor()
	if rawCursor != "" {
		if parsed, err := strconv.ParseInt(rawCursor, 10, 64); err == nil && parsed >= 0 {
			cursor = parsed
		}
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	wakeCh, unsub := b.subscribe()
	defer unsub()

	sendBatch := func() bool {
		records := b.afterCursor(cursor)
		for _, rec := range records {
			payload, err := json.Marshal(rec.Event)
			if err != nil {
				continue
			}
			if _, err := fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", rec.Cursor, fleetEventSchemaVersionV1, payload); err != nil {
				return false
			}
			cursor = rec.Cursor
		}
		if len(records) > 0 {
			flusher.Flush()
		}
		return true
	}

	if !sendBatch() {
		return
	}

	keepalive := time.NewTicker(25 * time.Second)
	defer keepalive.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-wakeCh:
			if !sendBatch() {
				return
			}
		case <-keepalive.C:
			if _, err := fmt.Fprint(w, ": keepalive\n\n"); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

func extractTempF(attrs map[string]any) (float64, bool) {
	if attrs == nil {
		return 0, false
	}
	raw, ok := attrs["current_temperature"]
	if !ok || raw == nil {
		return 0, false
	}
	var temp float64
	switch v := raw.(type) {
	case float64:
		temp = v
	case int:
		temp = float64(v)
	default:
		return 0, false
	}
	unit := strVal(attrs["temperature_unit"])
	if strings.Contains(strings.ToUpper(unit), "C") {
		temp = temp*9.0/5.0 + 32.0
	}
	return temp, true
}

func strVal(v any) string {
	s, _ := v.(string)
	return strings.TrimSpace(s)
}

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
