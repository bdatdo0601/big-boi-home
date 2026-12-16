// Package config loads, defaults, and hot-reloads big-boi-home plugin configuration.
package config

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

const defaultPluginName = "big-boi-home"

var defaultAllowedWriteDomains = []string{
	"light",
	"switch",
	"climate",
	"fan",
	"media_player",
	"scene",
	"script",
	"input_boolean",
	"input_number",
	"input_select",
	"input_button",
}

var defaultPrivilegedDomains = []string{
	"lock",
	"alarm_control_panel",
	"cover",
	"siren",
	"homeassistant",
	"camera",
	"automation",
}

// QuietHoursConfig suppresses low-severity info events during scheduled quiet hours.
type QuietHoursConfig struct {
	Enabled  bool   `json:"enabled"`
	Start    string `json:"start"`
	End      string `json:"end"`
	Timezone string `json:"timezone,omitempty"`
}

// EventsConfig controls Home Assistant WebSocket event filtering and cooldowns.
type EventsConfig struct {
	Enabled               bool             `json:"enabled"`
	DoorbellDing          bool             `json:"doorbellDing"`
	DoorbellMotion        bool             `json:"doorbellMotion"`
	SecurityState         bool             `json:"securityState"`
	ClimateAlerts         bool             `json:"climateAlerts"`
	BatteryLow            bool             `json:"batteryLow"`
	IntegrationHealth     bool             `json:"integrationHealth"`
	MotionCooldownSeconds int              `json:"motionCooldownSeconds"`
	ClimateMinF           float64          `json:"climateMinF"`
	ClimateMaxF           float64          `json:"climateMaxF"`
	BatteryThresholdPct   float64          `json:"batteryThresholdPct"`
	AllowEntities         []string         `json:"allowEntities,omitempty"`
	IgnoreEntities        []string         `json:"ignoreEntities,omitempty"`
	QuietHours            QuietHoursConfig `json:"quietHours"`
}

// GuardrailsConfig controls MCP service call permissions.
type GuardrailsConfig struct {
	ReadOnly            bool     `json:"readOnly"`
	AllowedWriteDomains []string `json:"allowedWriteDomains"`
}

// RingMQTTConfig controls optional local Mosquitto + ring-mqtt supervision for Ring Alarm / sensors.
type RingMQTTConfig struct {
	Enabled          bool     `json:"enabled"`
	ManagedMosquitto *bool    `json:"managedMosquitto,omitempty"`
	MQTTURL          string   `json:"mqttUrl"`
	EnableCameras    bool     `json:"enableCameras"`
	EnableModes      bool     `json:"enableModes"`
	EnablePanic      bool     `json:"enablePanic"`
	DisarmCode       string   `json:"disarmCode,omitempty"`
	LocationIDs      []string `json:"locationIds,omitempty"`
}

// IsManagedMosquitto reports whether big-boi-home supervises a loopback Mosquitto broker when RingMQTT is enabled.
func (r RingMQTTConfig) IsManagedMosquitto() bool {
	return r.ManagedMosquitto == nil || *r.ManagedMosquitto
}

// RuntimeConfig controls the bundled Home Assistant Core process and optional sidecars.
type RuntimeConfig struct {
	ManagedHA *bool          `json:"managedHA,omitempty"`
	HAPort    int            `json:"haPort"`
	HAHost    string         `json:"haHost"`
	RingMQTT  RingMQTTConfig `json:"ringMqtt"`
}

// IsManagedHA returns whether big-boi-home supervises the local Home Assistant Core process.
func (r RuntimeConfig) IsManagedHA() bool {
	return r.ManagedHA == nil || *r.ManagedHA
}

// PluginConfig holds all runtime, guardrail, and event settings for big-boi-home.
type PluginConfig struct {
	Events     EventsConfig     `json:"events"`
	Guardrails GuardrailsConfig `json:"guardrails"`
	Runtime    RuntimeConfig    `json:"runtime"`
}

// Default returns a PluginConfig populated with safe defaults.
func Default() PluginConfig {
	managed := true
	return PluginConfig{
		Events: EventsConfig{
			Enabled:               true,
			DoorbellDing:          true,
			DoorbellMotion:        false,
			SecurityState:         true,
			ClimateAlerts:         true,
			BatteryLow:            true,
			IntegrationHealth:     true,
			MotionCooldownSeconds: 120,
			ClimateMinF:           55,
			ClimateMaxF:           82,
			BatteryThresholdPct:   20,
			QuietHours: QuietHoursConfig{
				Enabled: false,
				Start:   "22:00",
				End:     "07:00",
			},
		},
		Guardrails: GuardrailsConfig{
			ReadOnly:            false,
			AllowedWriteDomains: slices.Clone(defaultAllowedWriteDomains),
		},
		Runtime: RuntimeConfig{
			ManagedHA: &managed,
			HAPort:    8123,
			HAHost:    "0.0.0.0",
			RingMQTT: RingMQTTConfig{
				Enabled:          false,
				ManagedMosquitto: &managed,
				MQTTURL:          "mqtt://127.0.0.1:1883",
			},
		},
	}
}

func normalize(cfg PluginConfig) PluginConfig {
	if cfg.Events.MotionCooldownSeconds < 0 {
		cfg.Events.MotionCooldownSeconds = 0
	}
	if cfg.Events.ClimateMaxF < cfg.Events.ClimateMinF {
		cfg.Events.ClimateMinF, cfg.Events.ClimateMaxF = 55, 82
	}
	if cfg.Events.BatteryThresholdPct < 0 || cfg.Events.BatteryThresholdPct > 100 {
		cfg.Events.BatteryThresholdPct = 20
	}
	cfg.Events.QuietHours.Start = cmp.Or(strings.TrimSpace(cfg.Events.QuietHours.Start), "22:00")
	cfg.Events.QuietHours.End = cmp.Or(strings.TrimSpace(cfg.Events.QuietHours.End), "07:00")

	cleanDomains := make([]string, 0, len(cfg.Guardrails.AllowedWriteDomains))
	for _, d := range cfg.Guardrails.AllowedWriteDomains {
		trimmed := strings.ToLower(strings.TrimSpace(d))
		if trimmed != "" && !slices.Contains(cleanDomains, trimmed) {
			cleanDomains = append(cleanDomains, trimmed)
		}
	}
	cfg.Guardrails.AllowedWriteDomains = cleanDomains

	if cfg.Runtime.HAPort <= 0 || cfg.Runtime.HAPort > 65535 {
		cfg.Runtime.HAPort = 8123
	}
	cfg.Runtime.HAHost = cmp.Or(strings.TrimSpace(cfg.Runtime.HAHost), "0.0.0.0")
	cfg.Runtime.RingMQTT.MQTTURL = cmp.Or(strings.TrimSpace(cfg.Runtime.RingMQTT.MQTTURL), "mqtt://127.0.0.1:1883")
	return cfg
}

// ParseJSON unmarshals JSON configuration over defaults and normalizes values.
func ParseJSON(raw []byte) (PluginConfig, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return Default(), nil
	}

	var envelope struct {
		Config json.RawMessage `json:"config"`
	}
	if err := json.Unmarshal([]byte(trimmed), &envelope); err == nil && len(envelope.Config) > 0 && string(envelope.Config) != "null" {
		trimmed = string(envelope.Config)
	}

	cfg := Default()
	if err := json.Unmarshal([]byte(trimmed), &cfg); err != nil {
		return PluginConfig{}, fmt.Errorf("parse plugin config: %w", err)
	}
	return normalize(cfg), nil
}

// EntityAllowed evaluates AllowEntities and IgnoreEntities glob patterns for an entity_id.
func (c EventsConfig) EntityAllowed(entityID string) bool {
	id := strings.ToLower(strings.TrimSpace(entityID))
	if id == "" {
		return false
	}
	for _, pat := range c.IgnoreEntities {
		if matchGlob(pat, id) {
			return false
		}
	}
	if len(c.AllowEntities) == 0 {
		return true
	}
	for _, pat := range c.AllowEntities {
		if matchGlob(pat, id) {
			return true
		}
	}
	return false
}

func matchGlob(pattern, value string) bool {
	pat := strings.ToLower(strings.TrimSpace(pattern))
	if pat == "" {
		return false
	}
	ok, err := path.Match(pat, value)
	if err != nil {
		return pat == value
	}
	return ok
}

// InQuietHours reports whether now falls inside the configured quiet hours window.
func (q QuietHoursConfig) InQuietHours(now time.Time) bool {
	if !q.Enabled {
		return false
	}
	loc := now.Location()
	if tz := strings.TrimSpace(q.Timezone); tz != "" {
		if loaded, err := time.LoadLocation(tz); err == nil {
			loc = loaded
		}
	}
	localNow := now.In(loc)
	startMin, okStart := parseHHMM(q.Start)
	endMin, okEnd := parseHHMM(q.End)
	if !okStart || !okEnd || startMin == endMin {
		return false
	}
	curMin := localNow.Hour()*60 + localNow.Minute()
	if startMin < endMin {
		return curMin >= startMin && curMin < endMin
	}
	// Overnight window (e.g. 22:00 -> 07:00).
	return curMin >= startMin || curMin < endMin
}

func parseHHMM(raw string) (int, bool) {
	parts := strings.Split(strings.TrimSpace(raw), ":")
	if len(parts) != 2 {
		return 0, false
	}
	h, errH := strconv.Atoi(parts[0])
	m, errM := strconv.Atoi(parts[1])
	if errH != nil || errM != nil || h < 0 || h > 23 || m < 0 || m > 59 {
		return 0, false
	}
	return h*60 + m, true
}

// IsDomainAllowedWrite reports whether domain is permitted for routine ha_call_service writes.
func (g GuardrailsConfig) IsDomainAllowedWrite(domain string) bool {
	if g.ReadOnly {
		return false
	}
	d := strings.ToLower(strings.TrimSpace(domain))
	return slices.Contains(g.AllowedWriteDomains, d)
}

// IsPrivilegedDomain reports whether domain requires ha_call_privileged_service approval.
func IsPrivilegedDomain(domain string) bool {
	d := strings.ToLower(strings.TrimSpace(domain))
	return slices.Contains(defaultPrivilegedDomains, d)
}

// Store manages loading and hot-reloading PluginConfig from Fleet, file paths, or defaults.
type Store struct {
	dataDir     string
	fleetAPIURL string
	configPath  string
	tokenFile   string
	httpClient  *http.Client

	mu     sync.RWMutex
	cfg    PluginConfig
	source string
}

// NewStore creates a config Store and loads initial settings.
func NewStore(dataDir, fleetAPIURL, configPath string) *Store {
	tokenFile := strings.TrimSpace(os.Getenv("FLEET_ADMIN_TOKEN_FILE"))
	if tokenFile == "" {
		if home, err := os.UserHomeDir(); err == nil && home != "" {
			tokenFile = filepath.Join(home, ".fleet", "admin.token")
		}
	}
	return &Store{
		dataDir:     strings.TrimSpace(dataDir),
		fleetAPIURL: strings.TrimRight(strings.TrimSpace(fleetAPIURL), "/"),
		configPath:  strings.TrimSpace(configPath),
		tokenFile:   tokenFile,
		httpClient:  &http.Client{Timeout: 5 * time.Second},
		cfg:         Default(),
		source:      "default",
	}
}

// Current returns the active PluginConfig snapshot.
func (s *Store) Current() PluginConfig {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.cfg
}

// Source returns the source used during the last successful load ("path", "fleet", "local", or "default").
func (s *Store) Source() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.source
}

// Reload loads configuration from FLEET_PLUGIN_CONFIG_PATH, Fleet API, local JSON, or defaults.
func (s *Store) Reload(ctx context.Context) (PluginConfig, error) {
	if s.configPath != "" {
		if cfg, ok, err := readConfigFile(s.configPath); err != nil {
			return s.Current(), err
		} else if ok {
			s.set(cfg, "path")
			return cfg, nil
		}
	}

	if s.fleetAPIURL != "" {
		if cfg, ok, err := s.fetchFromFleet(ctx); err == nil && ok {
			s.set(cfg, "fleet")
			return cfg, nil
		}
	}

	if s.dataDir != "" {
		localPath := filepath.Join(s.dataDir, "plugin-config.json")
		if cfg, ok, err := readConfigFile(localPath); err != nil {
			return s.Current(), err
		} else if ok {
			s.set(cfg, "local")
			return cfg, nil
		}
	}

	def := Default()
	s.set(def, "default")
	return def, nil
}

func (s *Store) set(cfg PluginConfig, source string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cfg = cfg
	s.source = source
}

func readConfigFile(filePath string) (PluginConfig, bool, error) {
	raw, err := os.ReadFile(filePath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return PluginConfig{}, false, nil
		}
		return PluginConfig{}, false, fmt.Errorf("read config %s: %w", filePath, err)
	}
	cfg, err := ParseJSON(raw)
	if err != nil {
		return PluginConfig{}, false, err
	}
	return cfg, true, nil
}

func (s *Store) resolveAdminToken() string {
	if tok := strings.TrimSpace(os.Getenv("FLEET_ADMIN_TOKEN")); tok != "" {
		return tok
	}
	if s.tokenFile != "" {
		if raw, err := os.ReadFile(s.tokenFile); err == nil {
			if tok := strings.TrimSpace(string(raw)); tok != "" {
				return tok
			}
		}
	}
	return ""
}

func (s *Store) fetchFromFleet(ctx context.Context) (PluginConfig, bool, error) {
	endpoint := fmt.Sprintf("%s/v1/plugins/%s/config", s.fleetAPIURL, defaultPluginName)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return PluginConfig{}, false, err
	}
	if tok := s.resolveAdminToken(); tok != "" {
		req.Header.Set("X-Fleet-Admin-Token", tok)
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	resp, err := s.httpClient.Do(req)
	if err != nil {
		return PluginConfig{}, false, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusNotFound {
		return PluginConfig{}, false, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return PluginConfig{}, false, fmt.Errorf("fleet config HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return PluginConfig{}, false, err
	}
	cfg, err := ParseJSON(body)
	if err != nil {
		return PluginConfig{}, false, err
	}
	return cfg, true, nil
}
