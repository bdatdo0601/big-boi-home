package config

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestParseJSONDefaultsAndOverrides(t *testing.T) {
	cfg, err := ParseJSON([]byte(`{
		"config": {
			"events": {
				"doorbellMotion": true,
				"motionCooldownSeconds": 45,
				"ignoreEntities": ["binary_sensor.street_*"]
			},
			"guardrails": {
				"readOnly": true,
				"allowedWriteDomains": ["light"]
			}
		}
	}`))
	if err != nil {
		t.Fatalf("ParseJSON failed: %v", err)
	}
	if !cfg.Events.DoorbellDing {
		t.Fatalf("expected default doorbellDing=true to be preserved")
	}
	if !cfg.Events.DoorbellMotion || cfg.Events.MotionCooldownSeconds != 45 {
		t.Fatalf("unexpected motion config: %+v", cfg.Events)
	}
	if !cfg.Guardrails.ReadOnly || len(cfg.Guardrails.AllowedWriteDomains) != 1 || cfg.Guardrails.AllowedWriteDomains[0] != "light" {
		t.Fatalf("unexpected guardrails: %+v", cfg.Guardrails)
	}
	if cfg.Guardrails.IsDomainAllowedWrite("light") {
		t.Fatalf("expected readOnly=true to deny writes")
	}
	if !cfg.Runtime.IsManagedHA() {
		t.Fatalf("expected managedHA default true")
	}
	if cfg.Runtime.RingMQTT.Enabled || !cfg.Runtime.RingMQTT.IsManagedMosquitto() || cfg.Runtime.RingMQTT.MQTTURL != "mqtt://127.0.0.1:1883" {
		t.Fatalf("unexpected ringMqtt defaults: %+v", cfg.Runtime.RingMQTT)
	}

	ringCfg, err := ParseJSON([]byte(`{"runtime":{"ringMqtt":{"enabled":true,"disarmCode":"1234","enableCameras":true}}}`))
	if err != nil {
		t.Fatalf("ParseJSON ringMqtt failed: %v", err)
	}
	if !ringCfg.Runtime.RingMQTT.Enabled || ringCfg.Runtime.RingMQTT.DisarmCode != "1234" || !ringCfg.Runtime.RingMQTT.EnableCameras || ringCfg.Runtime.RingMQTT.MQTTURL != "mqtt://127.0.0.1:1883" {
		t.Fatalf("unexpected ringMqtt override: %+v", ringCfg.Runtime.RingMQTT)
	}
}

func TestEntityAllowedAndQuietHours(t *testing.T) {
	events := EventsConfig{
		AllowEntities:  []string{"binary_sensor.*_doorbell*", "lock.*"},
		IgnoreEntities: []string{"binary_sensor.street_*"},
		QuietHours: QuietHoursConfig{
			Enabled:  true,
			Start:    "22:00",
			End:      "07:00",
			Timezone: "UTC",
		},
	}
	if !events.EntityAllowed("binary_sensor.front_doorbell_ding") {
		t.Fatalf("expected front doorbell to be allowed")
	}
	if events.EntityAllowed("binary_sensor.street_doorbell_motion") {
		t.Fatalf("expected ignored entity to be denied")
	}
	if events.EntityAllowed("light.kitchen") {
		t.Fatalf("expected non-matching allowEntities to be denied")
	}

	night := time.Date(2026, 12, 15, 23, 30, 0, 0, time.UTC)
	day := time.Date(2026, 12, 15, 14, 0, 0, 0, time.UTC)
	if !events.QuietHours.InQuietHours(night) {
		t.Fatalf("expected 23:30 UTC to be in quiet hours")
	}
	if events.QuietHours.InQuietHours(day) {
		t.Fatalf("expected 14:00 UTC to be outside quiet hours")
	}
}

func TestStoreReloadPriority(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/plugins/big-boi-home/config" {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write([]byte(`{"events":{"climateMinF":60,"climateMaxF":78}}`))
	}))
	defer srv.Close()

	tmp := t.TempDir()
	localPath := filepath.Join(tmp, "plugin-config.json")
	if err := os.WriteFile(localPath, []byte(`{"events":{"batteryThresholdPct":15}}`), 0o600); err != nil {
		t.Fatalf("write local config: %v", err)
	}

	st := NewStore(tmp, srv.URL, "")
	cfg, err := st.Reload(context.Background())
	if err != nil {
		t.Fatalf("Reload from fleet failed: %v", err)
	}
	if st.Source() != "fleet" || cfg.Events.ClimateMinF != 60 {
		t.Fatalf("expected fleet source with climateMinF=60, got source=%s cfg=%+v", st.Source(), cfg)
	}

	overridePath := filepath.Join(tmp, "override.json")
	if err := os.WriteFile(overridePath, []byte(`{"guardrails":{"readOnly":true}}`), 0o600); err != nil {
		t.Fatalf("write override: %v", err)
	}
	stPath := NewStore(tmp, srv.URL, overridePath)
	cfgPath, err := stPath.Reload(context.Background())
	if err != nil {
		t.Fatalf("Reload from path failed: %v", err)
	}
	if stPath.Source() != "path" || !cfgPath.Guardrails.ReadOnly {
		t.Fatalf("expected path source with readOnly=true, got source=%s cfg=%+v", stPath.Source(), cfgPath)
	}
}
