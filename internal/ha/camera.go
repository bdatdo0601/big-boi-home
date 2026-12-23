package ha

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"image"
	"image/color"
	_ "image/gif"
	_ "image/jpeg"
	_ "image/png"
	"mime"
	"net/http"
	"strings"
	"time"
)

const (
	// SnapshotSourceAuto fetches camera_proxy first, then upgrades WebRTC placeholders via live WebRTC or Nest event media.
	SnapshotSourceAuto = "auto"
	// SnapshotSourceProxy fetches directly from /api/camera_proxy/<entity_id>.
	SnapshotSourceProxy = "proxy"
	// SnapshotSourceWebRTC captures a live video keyframe over Home Assistant's camera/webrtc/offer WebSocket API.
	SnapshotSourceWebRTC = "webrtc"
	// SnapshotSourceEventMedia fetches the latest recorded Nest event thumbnail via media-source://nest.
	SnapshotSourceEventMedia = "event_media"
)

// CameraSnapshotOptions tunes camera snapshot capture behavior.
type CameraSnapshotOptions struct {
	Source  string
	Timeout time.Duration
}

// ImageStats summarizes basic dimensions and brightness characteristics of a decoded image.
type ImageStats struct {
	Format     string  `json:"format,omitempty"`
	Width      int     `json:"width,omitempty"`
	Height     int     `json:"height,omitempty"`
	Grayscale  bool    `json:"grayscale,omitempty"`
	MinLuma    uint8   `json:"min_luma,omitempty"`
	MaxLuma    uint8   `json:"max_luma,omitempty"`
	MeanLuma   float64 `json:"mean_luma,omitempty"`
	Decoded    bool    `json:"-"`
	SHA256Head string  `json:"sha256,omitempty"`
}

// CameraSnapshotResult holds the captured image bytes plus diagnostic metadata.
type CameraSnapshotResult struct {
	EntityID          string     `json:"entity_id"`
	FriendlyName      string     `json:"friendly_name,omitempty"`
	Brand             string     `json:"brand,omitempty"`
	Source            string     `json:"source"`
	MIMEType          string     `json:"mime_type"`
	SizeBytes         int        `json:"size_bytes"`
	Stats             ImageStats `json:"stats,omitempty"`
	LikelyPlaceholder bool       `json:"likely_placeholder,omitempty"`
	Warning           string     `json:"warning,omitempty"`
	EventTitle        string     `json:"event_title,omitempty"`
	EventMediaID      string     `json:"event_media_id,omitempty"`
	FallbackAttempts  []string   `json:"fallback_attempts,omitempty"`
	Data              []byte     `json:"-"`
}

// InspectImage decodes image dimensions, color space, and sampled luminance statistics.
func InspectImage(data []byte, contentType string) (ImageStats, string) {
	var st ImageStats
	if len(data) == 0 {
		return st, normalizeImageMIME(contentType, data)
	}
	sum := sha256.Sum256(data)
	st.SHA256Head = hex.EncodeToString(sum[:6])

	img, format, err := image.Decode(bytes.NewReader(data))
	if err != nil {
		return st, normalizeImageMIME(contentType, data)
	}
	b := img.Bounds()
	st.Decoded = true
	st.Format = format
	st.Width = b.Dx()
	st.Height = b.Dy()
	switch img.ColorModel() {
	case color.GrayModel, color.Gray16Model:
		st.Grayscale = true
	}

	stepX := max(1, st.Width/64)
	stepY := max(1, st.Height/64)
	minL := uint8(255)
	maxL := uint8(0)
	var sumL uint64
	var count uint64
	for y := b.Min.Y; y < b.Max.Y; y += stepY {
		for x := b.Min.X; x < b.Max.X; x += stepX {
			g := color.GrayModel.Convert(img.At(x, y)).(color.Gray).Y
			if g < minL {
				minL = g
			}
			if g > maxL {
				maxL = g
			}
			sumL += uint64(g)
			count++
		}
	}
	if count > 0 {
		st.MinLuma = minL
		st.MaxLuma = maxL
		st.MeanLuma = float64(sumL*100/count) / 100.0
	}

	effMIME := normalizeImageMIME(contentType, data)
	if effMIME == "" && format != "" {
		effMIME = "image/" + format
	}
	return st, effMIME
}

func normalizeImageMIME(contentType string, data []byte) string {
	if strings.TrimSpace(contentType) != "" {
		if mt, _, err := mime.ParseMediaType(contentType); err == nil && strings.HasPrefix(mt, "image/") {
			return mt
		}
	}
	if len(data) > 0 {
		if sniff := http.DetectContentType(data); strings.HasPrefix(sniff, "image/") {
			return sniff
		}
	}
	return "image/jpeg"
}

// IsLikelyPlaceholder detects Home Assistant's static dark grayscale placeholder returned by
// WebRTC-only cameras (notably Google Nest cameras/doorbells) on /api/camera_proxy and camera.snapshot.
func IsLikelyPlaceholder(st ImageStats, sizeBytes int, entityState *State) bool {
	if !st.Decoded || sizeBytes == 0 {
		return false
	}
	// HA's Nest WebRTC placeholder is a small 640x480 8-bit grayscale PNG (~2.7 KB, max luma ~68, mean ~7).
	if st.Format == "png" && st.Grayscale && st.Width == 640 && st.Height == 480 && sizeBytes <= 16384 && st.MaxLuma <= 80 && st.MeanLuma <= 20 {
		return true
	}
	// Also treat tiny solid-black / near-blank frames from Google Nest streaming entities as placeholders.
	if entityState != nil {
		brand, _ := entityState.Attributes["brand"].(string)
		if strings.Contains(strings.ToLower(brand), "nest") && sizeBytes <= 8192 && st.MaxLuma <= 10 {
			return true
		}
	}
	return false
}

// CaptureCameraSnapshot captures a camera image from Home Assistant using a 3-tier pipeline:
// 1) /api/camera_proxy/<entity_id> (fast path for RTSP/MJPEG/HLS/generic cameras)
// 2) Live WebRTC keyframe via camera/webrtc/offer + ffmpeg (for WebRTC-only Nest cameras)
// 3) Latest Nest event thumbnail via media-source://nest (fallback when live WebRTC is unavailable)
func CaptureCameraSnapshot(ctx context.Context, client *Client, wsClient *WSClient, entityID string, opts CameraSnapshotOptions) (CameraSnapshotResult, error) {
	cleanID := strings.TrimSpace(entityID)
	if cleanID == "" {
		return CameraSnapshotResult{}, errors.New("entity_id is required")
	}
	if !strings.HasPrefix(strings.ToLower(cleanID), "camera.") {
		return CameraSnapshotResult{}, fmt.Errorf("entity_id %q is not a camera entity (expected camera.*)", cleanID)
	}
	source := strings.ToLower(strings.TrimSpace(cmp.Or(opts.Source, SnapshotSourceAuto)))
	switch source {
	case SnapshotSourceAuto, SnapshotSourceProxy, SnapshotSourceWebRTC, SnapshotSourceEventMedia:
	default:
		return CameraSnapshotResult{}, fmt.Errorf("invalid source %q (expected auto, proxy, webrtc, or event_media)", opts.Source)
	}
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = 12 * time.Second
	}
	if timeout > 30*time.Second {
		timeout = 30 * time.Second
	}

	var entityState *State
	var friendlyName, brand string
	if st, err := client.GetState(ctx, cleanID); err == nil {
		entityState = &st
		friendlyName, _ = st.Attributes["friendly_name"].(string)
		brand, _ = st.Attributes["brand"].(string)
	}

	baseResult := func(src string, data []byte, ct string) CameraSnapshotResult {
		stats, effMIME := InspectImage(data, ct)
		return CameraSnapshotResult{
			EntityID:     cleanID,
			FriendlyName: friendlyName,
			Brand:        brand,
			Source:       src,
			MIMEType:     effMIME,
			SizeBytes:    len(data),
			Stats:        stats,
			Data:         data,
		}
	}

	if source == SnapshotSourceWebRTC {
		if wsClient == nil {
			return CameraSnapshotResult{}, errors.New("Home Assistant WebSocket client unavailable for live WebRTC capture")
		}
		frame, err := CaptureWebRTCFrame(ctx, wsClient, cleanID, timeout)
		if err != nil {
			return CameraSnapshotResult{}, err
		}
		return baseResult(SnapshotSourceWebRTC, frame, "image/jpeg"), nil
	}

	if source == SnapshotSourceEventMedia {
		return CaptureLatestNestEventMedia(ctx, client, wsClient, cleanID, friendlyName, brand)
	}

	var attempts []string
	var proxyRes *CameraSnapshotResult
	proxyData, proxyCT, proxyErr := client.GetCameraProxy(ctx, cleanID)
	if proxyErr == nil && len(proxyData) > 0 {
		r := baseResult(SnapshotSourceProxy, proxyData, proxyCT)
		r.LikelyPlaceholder = IsLikelyPlaceholder(r.Stats, len(proxyData), entityState)
		proxyRes = &r
		if source == SnapshotSourceProxy || !r.LikelyPlaceholder {
			return r, nil
		}
		attempts = append(attempts, fmt.Sprintf("camera_proxy returned likely placeholder (%dx%d %s, %d bytes, max_luma=%d)", r.Stats.Width, r.Stats.Height, r.Stats.Format, len(proxyData), r.Stats.MaxLuma))
	} else if proxyErr != nil {
		if source == SnapshotSourceProxy {
			return CameraSnapshotResult{}, proxyErr
		}
		attempts = append(attempts, "camera_proxy: "+proxyErr.Error())
	} else {
		if source == SnapshotSourceProxy {
			return CameraSnapshotResult{}, errors.New("camera_proxy returned empty image")
		}
		attempts = append(attempts, "camera_proxy returned empty image")
	}

	// Tier 2: Live WebRTC frame capture (works for WebRTC-only Google Nest cameras).
	if wsClient != nil {
		frame, webrtcErr := CaptureWebRTCFrame(ctx, wsClient, cleanID, timeout)
		if webrtcErr == nil && len(frame) > 0 {
			r := baseResult(SnapshotSourceWebRTC, frame, "image/jpeg")
			r.FallbackAttempts = attempts
			return r, nil
		}
		if webrtcErr != nil {
			attempts = append(attempts, "webrtc: "+webrtcErr.Error())
		}

		// Tier 3: Latest Nest event media thumbnail.
		evRes, evErr := CaptureLatestNestEventMedia(ctx, client, wsClient, cleanID, friendlyName, brand)
		if evErr == nil && len(evRes.Data) > 0 {
			evRes.FallbackAttempts = attempts
			evRes.Warning = "Live frame unavailable; returning the most recent recorded Nest event thumbnail (" + cmp.Or(evRes.EventTitle, "event") + ")."
			return evRes, nil
		}
		if evErr != nil {
			attempts = append(attempts, "event_media: "+evErr.Error())
		}
	} else {
		attempts = append(attempts, "websocket client unavailable for webrtc/event_media fallback")
	}

	if proxyRes != nil {
		proxyRes.FallbackAttempts = attempts
		proxyRes.Warning = "Home Assistant camera_proxy returned a dark/low-variance placeholder frame (common for WebRTC-only Google Nest cameras), and live WebRTC/event fallbacks did not succeed."
		return *proxyRes, nil
	}
	return CameraSnapshotResult{}, fmt.Errorf("failed to capture snapshot for %s (%s)", cleanID, strings.Join(attempts, "; "))
}

// CaptureLatestNestEventMedia browses media-source://nest for the camera's most recent recorded
// event thumbnail and downloads it via Home Assistant's authenticated HTTP endpoint.
func CaptureLatestNestEventMedia(ctx context.Context, client *Client, wsClient *WSClient, entityID, friendlyName, brand string) (CameraSnapshotResult, error) {
	if wsClient == nil {
		return CameraSnapshotResult{}, errors.New("Home Assistant WebSocket client unavailable")
	}
	root, err := wsClient.BrowseMediaSource(ctx, "media-source://nest")
	if err != nil {
		return CameraSnapshotResult{}, fmt.Errorf("browse media-source://nest: %w", err)
	}
	if len(root.Children) == 0 {
		return CameraSnapshotResult{}, errors.New("no devices found in media-source://nest")
	}

	// Find device_id from entity registry if available to match Nest media nodes accurately.
	var deviceID string
	if ents, eErr := wsClient.ListEntityRegistry(ctx); eErr == nil {
		for _, e := range ents {
			if strings.EqualFold(e.EntityID, entityID) {
				deviceID = e.DeviceID
				break
			}
		}
	}

	targetNode := matchNestCameraNode(root.Children, entityID, friendlyName, deviceID)
	if targetNode == nil {
		return CameraSnapshotResult{}, fmt.Errorf("no matching Nest media folder found for %s", entityID)
	}

	eventsNode := *targetNode
	if len(eventsNode.Children) == 0 && targetNode.CanExpand && targetNode.MediaContentID != "" {
		expanded, bErr := wsClient.BrowseMediaSource(ctx, targetNode.MediaContentID)
		if bErr != nil {
			return CameraSnapshotResult{}, fmt.Errorf("browse %s: %w", targetNode.MediaContentID, bErr)
		}
		eventsNode = expanded
	}
	if len(eventsNode.Children) == 0 {
		return CameraSnapshotResult{}, fmt.Errorf("no recorded Nest events found for %s", cmp.Or(friendlyName, entityID))
	}

	for _, ev := range eventsNode.Children {
		thumbPath := strings.TrimSpace(ev.Thumbnail)
		if thumbPath == "" && ev.MediaContentID != "" && strings.HasPrefix(strings.ToLower(ev.MediaContentType), "image/") {
			if resolved, rErr := wsClient.ResolveMediaSource(ctx, ev.MediaContentID); rErr == nil {
				thumbPath = strings.TrimSpace(resolved.URL)
			}
		}
		if thumbPath == "" || !strings.HasPrefix(thumbPath, "/") {
			continue
		}
		data, ct, gErr := client.GetBinary(ctx, thumbPath, maxHARespBytes)
		if gErr != nil || len(data) == 0 {
			continue
		}
		stats, effMIME := InspectImage(data, ct)
		return CameraSnapshotResult{
			EntityID:     entityID,
			FriendlyName: friendlyName,
			Brand:        brand,
			Source:       SnapshotSourceEventMedia,
			MIMEType:     effMIME,
			SizeBytes:    len(data),
			Stats:        stats,
			EventTitle:   ev.Title,
			EventMediaID: ev.MediaContentID,
			Data:         data,
		}, nil
	}
	return CameraSnapshotResult{}, fmt.Errorf("no downloadable Nest event thumbnails found for %s", cmp.Or(friendlyName, entityID))
}

func matchNestCameraNode(children []MediaBrowseNode, entityID, friendlyName, deviceID string) *MediaBrowseNode {
	if len(children) == 0 {
		return nil
	}
	wantDev := strings.ToLower(strings.TrimSpace(deviceID))
	wantName := strings.ToLower(strings.TrimSpace(friendlyName))
	_, suffix, _ := strings.Cut(strings.ToLower(strings.TrimSpace(entityID)), ".")
	suffixSpaces := strings.ReplaceAll(suffix, "_", " ")

	for i := range children {
		c := &children[i]
		cid := strings.ToLower(c.MediaContentID)
		title := strings.ToLower(strings.TrimSpace(c.Title))
		if wantDev != "" && strings.Contains(cid, wantDev) {
			return c
		}
		if wantName != "" && (title == wantName || strings.Contains(title, wantName) || strings.Contains(wantName, title)) {
			return c
		}
		if suffixSpaces != "" && title != "" && (strings.Contains(suffixSpaces, title) || strings.Contains(title, suffixSpaces)) {
			return c
		}
	}
	if len(children) == 1 {
		return &children[0]
	}
	return nil
}
