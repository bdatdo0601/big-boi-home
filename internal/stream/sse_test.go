package stream

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/bdatdo0601/big-boi-home/internal/config"
	"github.com/bdatdo0601/big-boi-home/internal/ha"
)

func mustJSON(t *testing.T, v any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return b
}

func TestBrokerFilteringAndCooldowns(t *testing.T) {
	tmp := t.TempDir()
	st := config.NewStore(tmp, "", "")
	b := NewBroker(st)
	now := time.Date(2026, 12, 15, 14, 0, 0, 0, time.UTC)
	b.nowFn = func() time.Time { return now }

	// 1. Light changes are ignored.
	b.HandleWSEvent(ha.WSEvent{
		EventType: "state_changed",
		Data: mustJSON(t, ha.StateChangedData{
			EntityID: "light.kitchen",
			OldState: &ha.State{EntityID: "light.kitchen", State: "off"},
			NewState: &ha.State{EntityID: "light.kitchen", State: "on"},
		}),
	})
	if len(b.afterCursor(0)) != 0 {
		t.Fatalf("expected light state change to be ignored")
	}

	// 2. Doorbell ding emits and dedupes within 10s.
	ding := ha.WSEvent{
		EventType: "state_changed",
		Data: mustJSON(t, ha.StateChangedData{
			EntityID: "binary_sensor.front_doorbell_ding",
			OldState: &ha.State{EntityID: "binary_sensor.front_doorbell_ding", State: "off"},
			NewState: &ha.State{EntityID: "binary_sensor.front_doorbell_ding", State: "on", Attributes: map[string]any{"device_class": "doorbell", "friendly_name": "Front Door"}},
		}),
	}
	b.HandleWSEvent(ding)
	now = now.Add(3 * time.Second)
	b.HandleWSEvent(ding)
	recs := b.afterCursor(0)
	if len(recs) != 1 || recs[0].Event.Type != "home.doorbell.ding" {
		t.Fatalf("expected 1 deduped doorbell ding, got %+v", recs)
	}

	// 3. Motion is off by default.
	b.HandleWSEvent(ha.WSEvent{
		EventType: "state_changed",
		Data: mustJSON(t, ha.StateChangedData{
			EntityID: "binary_sensor.front_motion",
			OldState: &ha.State{EntityID: "binary_sensor.front_motion", State: "off"},
			NewState: &ha.State{EntityID: "binary_sensor.front_motion", State: "on", Attributes: map[string]any{"device_class": "motion"}},
		}),
	})
	if len(b.afterCursor(0)) != 1 {
		t.Fatalf("expected motion ignored when doorbellMotion=false")
	}

	// 4. Security lock change emits attention event.
	b.HandleWSEvent(ha.WSEvent{
		EventType: "state_changed",
		Data: mustJSON(t, ha.StateChangedData{
			EntityID: "lock.front_door",
			OldState: &ha.State{EntityID: "lock.front_door", State: "locked"},
			NewState: &ha.State{EntityID: "lock.front_door", State: "unlocked", Attributes: map[string]any{"friendly_name": "Front Lock"}},
		}),
	})
	// 5. Climate out-of-range emits warning.
	b.HandleWSEvent(ha.WSEvent{
		EventType: "state_changed",
		Data: mustJSON(t, ha.StateChangedData{
			EntityID: "climate.hallway",
			OldState: &ha.State{EntityID: "climate.hallway", State: "heat"},
			NewState: &ha.State{EntityID: "climate.hallway", State: "heat", Attributes: map[string]any{"friendly_name": "Hallway", "current_temperature": 50.0, "temperature_unit": "°F"}},
		}),
	})
	// 6. Battery low emits info.
	b.HandleWSEvent(ha.WSEvent{
		EventType: "state_changed",
		Data: mustJSON(t, ha.StateChangedData{
			EntityID: "sensor.doorbell_battery",
			OldState: &ha.State{EntityID: "sensor.doorbell_battery", State: "22"},
			NewState: &ha.State{EntityID: "sensor.doorbell_battery", State: "15", Attributes: map[string]any{"device_class": "battery", "friendly_name": "Doorbell Battery"}},
		}),
	})

	recs = b.afterCursor(0)
	if len(recs) != 4 {
		t.Fatalf("expected 4 total events, got %d: %+v", len(recs), recs)
	}
	if recs[1].Event.Type != "home.security.state_changed" || recs[2].Event.Type != "home.climate.alert" || recs[3].Event.Type != "home.battery.low" {
		t.Fatalf("unexpected event sequence: %+v", recs)
	}
}

func TestSSEServerStreamsEvents(t *testing.T) {
	st := config.NewStore(t.TempDir(), "", "")
	b := NewBroker(st)

	srv := httptest.NewServer(b)
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/events/stream", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET /events/stream failed: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK || !strings.Contains(resp.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("unexpected SSE status/headers: %d %+v", resp.StatusCode, resp.Header)
	}

	// Emit event after connect.
	go func() {
		time.Sleep(50 * time.Millisecond)
		b.HandleHealthChange(false, "unit-test disconnect")
	}()

	scanner := bufio.NewScanner(resp.Body)
	var gotData string
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "data: ") {
			gotData = strings.TrimPrefix(line, "data: ")
			break
		}
	}
	if !strings.Contains(gotData, "home.integration.disconnected") {
		t.Fatalf("expected home.integration.disconnected in SSE stream, got %q", gotData)
	}
}
