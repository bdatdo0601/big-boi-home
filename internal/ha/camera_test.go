package ha

import (
	"bytes"
	"encoding/json"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

func makeTestColorJPEG(t *testing.T, w, h int) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	for y := range h {
		for x := range w {
			img.SetRGBA(x, y, color.RGBA{R: uint8((x * 255) / max(1, w)), G: 140, B: uint8((y * 255) / max(1, h)), A: 255})
		}
	}
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, img, &jpeg.Options{Quality: 80}); err != nil {
		t.Fatalf("encode jpeg: %v", err)
	}
	return buf.Bytes()
}

func makeDarkPlaceholderPNG(t *testing.T) []byte {
	t.Helper()
	img := image.NewGray(image.Rect(0, 0, 640, 480))
	for y := 100; y < 220; y++ {
		for x := 520; x < 630; x++ {
			img.SetGray(x, y, color.Gray{Y: 64})
		}
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatalf("encode png: %v", err)
	}
	return buf.Bytes()
}

func TestInspectImageAndPlaceholderDetection(t *testing.T) {
	t.Parallel()

	nestState := &State{
		EntityID: "camera.front_door_front_door",
		State:    "streaming",
		Attributes: map[string]any{
			"brand":         "Google Nest",
			"friendly_name": "Front Door",
		},
	}

	placeholder := makeDarkPlaceholderPNG(t)
	st, mimeType := InspectImage(placeholder, "image/png")
	if !st.Decoded || st.Width != 640 || st.Height != 480 || !st.Grayscale || mimeType != "image/png" {
		t.Fatalf("unexpected placeholder stats: %+v mime=%s", st, mimeType)
	}
	if !IsLikelyPlaceholder(st, len(placeholder), nestState) {
		t.Fatalf("expected 640x480 dark grayscale PNG to be detected as likely placeholder: %+v", st)
	}

	realJPEG := makeTestColorJPEG(t, 320, 240)
	realStats, realMIME := InspectImage(realJPEG, "image/jpeg")
	if !realStats.Decoded || realStats.Grayscale || realMIME != "image/jpeg" {
		t.Fatalf("unexpected color JPEG stats: %+v mime=%s", realStats, realMIME)
	}
	if IsLikelyPlaceholder(realStats, len(realJPEG), nestState) {
		t.Fatalf("did not expect real color JPEG to be flagged as placeholder")
	}
}

func TestCaptureCameraSnapshotProxyAndEventFallback(t *testing.T) {
	t.Parallel()

	placeholderPNG := makeDarkPlaceholderPNG(t)
	realJPEG := makeTestColorJPEG(t, 320, 240)
	eventJPEG := makeTestColorJPEG(t, 160, 120)
	serveEventMedia := true

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/websocket" {
			conn, err := websocket.Accept(w, r, nil)
			if err != nil {
				return
			}
			defer func() { _ = conn.Close(websocket.StatusNormalClosure, "") }()
			_ = wsjson.Write(r.Context(), conn, map[string]any{"type": "auth_required"})
			var auth map[string]any
			if err := wsjson.Read(r.Context(), conn, &auth); err != nil {
				return
			}
			_ = wsjson.Write(r.Context(), conn, map[string]any{"type": "auth_ok"})
			for {
				var req map[string]any
				if err := wsjson.Read(r.Context(), conn, &req); err != nil {
					return
				}
				id := req["id"]
				switch req["type"] {
				case "camera/webrtc/get_client_config":
					_ = wsjson.Write(r.Context(), conn, map[string]any{
						"id":      id,
						"type":    "result",
						"success": true,
						"result":  map[string]any{"configuration": map[string]any{"iceServers": []any{}}},
					})
				case "camera/webrtc/offer":
					_ = wsjson.Write(r.Context(), conn, map[string]any{
						"id":      id,
						"type":    "result",
						"success": false,
						"error":   map[string]any{"code": "webrtc_unavailable", "message": "mock webrtc disabled"},
					})
				case "config/entity_registry/list":
					_ = wsjson.Write(r.Context(), conn, map[string]any{
						"id":      id,
						"type":    "result",
						"success": true,
						"result": []map[string]any{
							{"entity_id": "camera.front_door_front_door", "device_id": "dev-front-1"},
						},
					})
				case "media_source/browse_media":
					cid, _ := req["media_content_id"].(string)
					if cid == "media-source://nest" {
						children := []map[string]any{}
						if serveEventMedia {
							children = append(children, map[string]any{
								"title":            "Front Door",
								"media_content_id": "media-source://nest/event_media/dev-front-1",
								"can_expand":       true,
							})
						}
						_ = wsjson.Write(r.Context(), conn, map[string]any{
							"id":      id,
							"type":    "result",
							"success": true,
							"result":  map[string]any{"title": "Nest", "children": children},
						})
					} else {
						_ = wsjson.Write(r.Context(), conn, map[string]any{
							"id":      id,
							"type":    "result",
							"success": true,
							"result": map[string]any{
								"title": "Front Door",
								"children": []map[string]any{
									{
										"title":            "Person · 18:10",
										"media_content_id": "media-source://nest/event_media/dev-front-1/ev-1",
										"thumbnail":        "/api/nest/event_media/dev-front-1/ev-1/thumbnail",
									},
								},
							},
						})
					}
				default:
					_ = wsjson.Write(r.Context(), conn, map[string]any{
						"id":      id,
						"type":    "result",
						"success": true,
						"result":  json.RawMessage(`{}`),
					})
				}
			}
		}

		if r.Header.Get("Authorization") != "Bearer test-token" {
			http.Error(w, "401: Unauthorized", http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/api/states/camera.driveway":
			_, _ = w.Write([]byte(`{"entity_id":"camera.driveway","state":"idle","attributes":{"friendly_name":"Driveway"}}`))
		case "/api/camera_proxy/camera.driveway":
			w.Header().Set("Content-Type", "image/jpeg")
			_, _ = w.Write(realJPEG)
		case "/api/states/camera.front_door_front_door":
			_, _ = w.Write([]byte(`{"entity_id":"camera.front_door_front_door","state":"streaming","attributes":{"brand":"Google Nest","friendly_name":"Front Door"}}`))
		case "/api/camera_proxy/camera.front_door_front_door":
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(placeholderPNG)
		case "/api/nest/event_media/dev-front-1/ev-1/thumbnail":
			w.Header().Set("Content-Type", "image/jpeg")
			_, _ = w.Write(eventJPEG)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cli := NewClient(srv.URL, "test-token")
	ws := NewWSClient(cli, nil, nil)

	// 1. Standard camera returns camera_proxy directly without fallback.
	res, err := CaptureCameraSnapshot(t.Context(), cli, ws, "camera.driveway", CameraSnapshotOptions{Timeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("CaptureCameraSnapshot(driveway): %v", err)
	}
	if res.Source != SnapshotSourceProxy || res.LikelyPlaceholder || !bytes.Equal(res.Data, realJPEG) {
		t.Fatalf("unexpected driveway snapshot result: %+v", res)
	}

	// 2. Nest camera placeholder upgrades through event_media fallback when WebRTC fails.
	nestRes, err := CaptureCameraSnapshot(t.Context(), cli, ws, "camera.front_door_front_door", CameraSnapshotOptions{Timeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("CaptureCameraSnapshot(front_door): %v", err)
	}
	if nestRes.Source != SnapshotSourceEventMedia || !bytes.Equal(nestRes.Data, eventJPEG) {
		t.Fatalf("expected event_media fallback JPEG, got source=%s len=%d attempts=%v", nestRes.Source, len(nestRes.Data), nestRes.FallbackAttempts)
	}
	if nestRes.EventTitle != "Person · 18:10" || !strings.Contains(nestRes.Warning, "most recent recorded Nest event") {
		t.Fatalf("unexpected event_media metadata: title=%q warning=%q", nestRes.EventTitle, nestRes.Warning)
	}

	// 3. When WebRTC and event_media both fail, return proxy placeholder with explicit warning.
	serveEventMedia = false
	fallbackRes, err := CaptureCameraSnapshot(t.Context(), cli, ws, "camera.front_door_front_door", CameraSnapshotOptions{Timeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("CaptureCameraSnapshot(placeholder fallback): %v", err)
	}
	if fallbackRes.Source != SnapshotSourceProxy || !fallbackRes.LikelyPlaceholder || fallbackRes.Warning == "" {
		t.Fatalf("expected placeholder warning on fallback, got %+v", fallbackRes)
	}
}

func TestSplitAnnexBNALUsAndVP8IVF(t *testing.T) {
	t.Parallel()

	stream := []byte{0, 0, 0, 1, 0x67, 0x42, 0, 0, 1, 0x68, 0xce, 0, 0, 0, 1, 0x65, 0x88}
	nals := splitAnnexBNALUs(stream)
	if len(nals) != 3 {
		t.Fatalf("expected 3 NALs, got %d", len(nals))
	}
	if nals[0][0]&0x1F != 7 || nals[1][0]&0x1F != 8 || nals[2][0]&0x1F != 5 {
		t.Fatalf("unexpected NAL types: %x %x %x", nals[0][0], nals[1][0], nals[2][0])
	}

	vp8Frame := []byte{0x10, 0x00, 0x00, 0x9d, 0x01, 0x2a, 0x80, 0x02, 0xe0, 0x01, 0xaa, 0xbb}
	ivf := wrapVP8InIVF(vp8Frame)
	if string(ivf[:4]) != "DKIF" || string(ivf[8:12]) != "VP80" || len(ivf) != 32+12+len(vp8Frame) {
		t.Fatalf("unexpected IVF header/len: %q %q len=%d", string(ivf[:4]), string(ivf[8:12]), len(ivf))
	}
}
