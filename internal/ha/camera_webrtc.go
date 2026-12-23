package ha

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	"github.com/pion/rtp/codecs"
	"github.com/pion/webrtc/v4"
)

const (
	webrtcGatherTimeout = 4 * time.Second
	maxBitstreamBytes   = 4 << 20
)

// ResolveFFmpegBin locates the ffmpeg binary from FFMPEG_BIN, PATH, or standard install directories.
func ResolveFFmpegBin() (string, error) {
	if explicit := strings.TrimSpace(os.Getenv("FFMPEG_BIN")); explicit != "" {
		if st, err := os.Stat(explicit); err == nil && !st.IsDir() {
			return explicit, nil
		}
		return "", fmt.Errorf("FFMPEG_BIN %q does not exist", explicit)
	}
	if p, err := exec.LookPath("ffmpeg"); err == nil {
		return p, nil
	}
	for _, cand := range []string{"/opt/homebrew/bin/ffmpeg", "/usr/local/bin/ffmpeg", "/usr/bin/ffmpeg"} {
		if st, err := os.Stat(cand); err == nil && !st.IsDir() {
			return cand, nil
		}
	}
	return "", errors.New("ffmpeg binary not found (install with `brew install ffmpeg` to enable live WebRTC camera snapshots)")
}

// CaptureWebRTCFrame negotiates a short-lived WebRTC stream via Home Assistant's
// camera/webrtc/offer WebSocket API, grabs the first video keyframe (H.264 or VP8),
// decodes it to JPEG with ffmpeg, and closes the session.
func CaptureWebRTCFrame(ctx context.Context, wsClient *WSClient, entityID string, timeout time.Duration) ([]byte, error) {
	if wsClient == nil {
		return nil, errors.New("WebSocket client unavailable")
	}
	ffmpegBin, err := ResolveFFmpegBin()
	if err != nil {
		return nil, err
	}
	if timeout <= 0 {
		timeout = 12 * time.Second
	}
	capCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	iceServers := resolveWebRTCICEServers(capCtx, wsClient, entityID)

	me := &webrtc.MediaEngine{}
	if err := registerSnapshotCodecs(me); err != nil {
		return nil, fmt.Errorf("register WebRTC codecs: %w", err)
	}
	api := webrtc.NewAPI(webrtc.WithMediaEngine(me))
	pc, err := api.NewPeerConnection(webrtc.Configuration{ICEServers: iceServers})
	if err != nil {
		return nil, fmt.Errorf("create WebRTC PeerConnection: %w", err)
	}
	defer func() { _ = pc.Close() }()

	// Google Nest SDM strictly requires m= lines in order: audio -> video -> application (data channel).
	if _, err := pc.AddTransceiverFromKind(webrtc.RTPCodecTypeAudio, webrtc.RTPTransceiverInit{
		Direction: webrtc.RTPTransceiverDirectionRecvonly,
	}); err != nil {
		return nil, fmt.Errorf("add audio transceiver: %w", err)
	}
	if _, err := pc.AddTransceiverFromKind(webrtc.RTPCodecTypeVideo, webrtc.RTPTransceiverInit{
		Direction: webrtc.RTPTransceiverDirectionRecvonly,
	}); err != nil {
		return nil, fmt.Errorf("add video transceiver: %w", err)
	}
	if _, err := pc.CreateDataChannel("dataSendChannel", nil); err != nil {
		return nil, fmt.Errorf("create WebRTC data channel: %w", err)
	}

	frameCh := make(chan []byte, 1)
	errCh := make(chan error, 2)
	sendErr := func(e error) {
		if e == nil {
			return
		}
		select {
		case errCh <- e:
		default:
		}
	}

	pc.OnTrack(func(track *webrtc.TrackRemote, _ *webrtc.RTPReceiver) {
		if track.Kind() != webrtc.RTPCodecTypeVideo {
			// Drain non-video RTP packets so buffers do not stall.
			go func() {
				buf := make([]byte, 1500)
				for {
					if _, _, rErr := track.Read(buf); rErr != nil {
						return
					}
				}
			}()
			return
		}

		// Periodically request keyframes (PLI) until a keyframe is captured.
		pliStop := make(chan struct{})
		go func() {
			t := time.NewTicker(400 * time.Millisecond)
			defer t.Stop()
			for {
				_ = pc.WriteRTCP([]rtcp.Packet{&rtcp.PictureLossIndication{MediaSSRC: uint32(track.SSRC())}})
				select {
				case <-pliStop:
					return
				case <-capCtx.Done():
					return
				case <-t.C:
				}
			}
		}()
		defer close(pliStop)

		codecMime := strings.ToLower(track.Codec().MimeType)
		var jpegBytes []byte
		var decErr error
		switch {
		case strings.Contains(codecMime, "h264"):
			jpegBytes, decErr = captureH264KeyframeJPEG(capCtx, ffmpegBin, track)
		case strings.Contains(codecMime, "vp8"):
			jpegBytes, decErr = captureVP8KeyframeJPEG(capCtx, ffmpegBin, track)
		default:
			decErr = fmt.Errorf("unsupported WebRTC video codec %q", track.Codec().MimeType)
		}
		if decErr != nil {
			sendErr(decErr)
			return
		}
		select {
		case frameCh <- jpegBytes:
		default:
		}
	})

	offer, err := pc.CreateOffer(nil)
	if err != nil {
		return nil, fmt.Errorf("create WebRTC offer: %w", err)
	}
	gatherComplete := webrtc.GatheringCompletePromise(pc)
	if err := pc.SetLocalDescription(offer); err != nil {
		return nil, fmt.Errorf("set local description: %w", err)
	}

	// Wait briefly for local ICE host candidates (Google Nest SDM requires real candidates in the offer).
	select {
	case <-gatherComplete:
	case <-time.After(webrtcGatherTimeout):
	case <-capCtx.Done():
		return nil, capCtx.Err()
	}

	localDesc := pc.LocalDescription()
	if localDesc == nil || strings.TrimSpace(localDesc.SDP) == "" {
		return nil, errors.New("WebRTC local SDP offer is empty")
	}

	conn, err := wsClient.dialAndAuth(capCtx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = conn.Close(websocket.StatusNormalClosure, "") }()

	var wsWriteMu sync.Mutex
	var wsNextID int64 = 1
	var sessionMu sync.Mutex
	var sessionID string
	var queuedCandidates []webrtc.ICECandidateInit

	sendCandidate := func(sid string, c webrtc.ICECandidateInit) {
		wsWriteMu.Lock()
		wsNextID++
		id := wsNextID
		_ = wsjson.Write(capCtx, conn, map[string]any{
			"id":         id,
			"type":       "camera/webrtc/candidate",
			"entity_id":  entityID,
			"session_id": sid,
			"candidate":  c,
		})
		wsWriteMu.Unlock()
	}

	pc.OnICECandidate(func(c *webrtc.ICECandidate) {
		if c == nil {
			return
		}
		init := c.ToJSON()
		sessionMu.Lock()
		sid := sessionID
		if sid == "" {
			queuedCandidates = append(queuedCandidates, init)
			sessionMu.Unlock()
			return
		}
		sessionMu.Unlock()
		sendCandidate(sid, init)
	})

	wsWriteMu.Lock()
	writeErr := wsjson.Write(capCtx, conn, map[string]any{
		"id":        int64(1),
		"type":      "camera/webrtc/offer",
		"entity_id": entityID,
		"offer":     localDesc.SDP,
	})
	wsWriteMu.Unlock()
	if writeErr != nil {
		return nil, fmt.Errorf("send camera/webrtc/offer: %w", writeErr)
	}

	// Signaling reader loop for the camera/webrtc/offer subscription.
	go func() {
		for {
			var msg struct {
				ID      int64           `json:"id"`
				Type    string          `json:"type"`
				Success *bool           `json:"success"`
				Event   json.RawMessage `json:"event"`
				Error   *struct {
					Code    string `json:"code"`
					Message string `json:"message"`
				} `json:"error"`
			}
			if rErr := wsjson.Read(capCtx, conn, &msg); rErr != nil {
				if capCtx.Err() == nil {
					sendErr(fmt.Errorf("read HA WebRTC signaling: %w", rErr))
				}
				return
			}
			if msg.Type == "result" && msg.ID == 1 && msg.Success != nil && !*msg.Success {
				if msg.Error != nil {
					sendErr(fmt.Errorf("camera/webrtc/offer failed (%s): %s", msg.Error.Code, msg.Error.Message))
				} else {
					sendErr(errors.New("camera/webrtc/offer failed"))
				}
				return
			}
			if msg.Type != "event" || msg.ID != 1 || len(msg.Event) == 0 {
				continue
			}
			var ev struct {
				Type      string          `json:"type"`
				SessionID string          `json:"session_id"`
				Answer    string          `json:"answer"`
				Candidate json.RawMessage `json:"candidate"`
				Code      string          `json:"code"`
				Message   string          `json:"message"`
			}
			if json.Unmarshal(msg.Event, &ev) != nil {
				continue
			}
			switch ev.Type {
			case "session":
				if ev.SessionID != "" {
					sessionMu.Lock()
					sessionID = ev.SessionID
					pending := queuedCandidates
					queuedCandidates = nil
					sessionMu.Unlock()
					for _, cand := range pending {
						sendCandidate(ev.SessionID, cand)
					}
				}
			case "answer":
				if ev.Answer != "" {
					if aErr := pc.SetRemoteDescription(webrtc.SessionDescription{
						Type: webrtc.SDPTypeAnswer,
						SDP:  ev.Answer,
					}); aErr != nil {
						sendErr(fmt.Errorf("apply WebRTC answer: %w", aErr))
						return
					}
				}
			case "candidate":
				if cand, ok := parseHACandidate(ev.Candidate); ok {
					_ = pc.AddICECandidate(cand)
				}
			case "error":
				sendErr(fmt.Errorf("HA WebRTC error (%s): %s", ev.Code, ev.Message))
				return
			}
		}
	}()

	select {
	case frame := <-frameCh:
		return frame, nil
	case e := <-errCh:
		return nil, e
	case <-capCtx.Done():
		return nil, fmt.Errorf("timed out waiting for WebRTC video keyframe from %s", entityID)
	}
}

func registerSnapshotCodecs(me *webrtc.MediaEngine) error {
	if err := me.RegisterCodec(webrtc.RTPCodecParameters{
		RTPCodecCapability: webrtc.RTPCodecCapability{
			MimeType:    webrtc.MimeTypeOpus,
			ClockRate:   48000,
			Channels:    2,
			SDPFmtpLine: "minptime=10;useinbandfec=1",
		},
		PayloadType: 111,
	}, webrtc.RTPCodecTypeAudio); err != nil {
		return err
	}
	if err := me.RegisterCodec(webrtc.RTPCodecParameters{
		RTPCodecCapability: webrtc.RTPCodecCapability{
			MimeType:    webrtc.MimeTypeH264,
			ClockRate:   90000,
			SDPFmtpLine: "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42e01f",
		},
		PayloadType: 102,
	}, webrtc.RTPCodecTypeVideo); err != nil {
		return err
	}
	if err := me.RegisterCodec(webrtc.RTPCodecParameters{
		RTPCodecCapability: webrtc.RTPCodecCapability{
			MimeType:    webrtc.MimeTypeH264,
			ClockRate:   90000,
			SDPFmtpLine: "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42001f",
		},
		PayloadType: 106,
	}, webrtc.RTPCodecTypeVideo); err != nil {
		return err
	}
	if err := me.RegisterCodec(webrtc.RTPCodecParameters{
		RTPCodecCapability: webrtc.RTPCodecCapability{
			MimeType:  webrtc.MimeTypeVP8,
			ClockRate: 90000,
		},
		PayloadType: 96,
	}, webrtc.RTPCodecTypeVideo); err != nil {
		return err
	}
	return nil
}

func resolveWebRTCICEServers(ctx context.Context, wsClient *WSClient, entityID string) []webrtc.ICEServer {
	servers := []webrtc.ICEServer{{URLs: []string{"stun:stun.l.google.com:19302"}}}
	cfgCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	cfg, err := wsClient.GetWebRTCClientConfig(cfgCtx, entityID)
	if err != nil || len(cfg.Configuration.ICEServers) == 0 {
		return servers
	}
	var parsed []webrtc.ICEServer
	for _, s := range cfg.Configuration.ICEServers {
		var urls []string
		switch v := s.URLs.(type) {
		case string:
			if strings.TrimSpace(v) != "" {
				urls = []string{strings.TrimSpace(v)}
			}
		case []any:
			for _, item := range v {
				if str, ok := item.(string); ok && strings.TrimSpace(str) != "" {
					urls = append(urls, strings.TrimSpace(str))
				}
			}
		}
		if len(urls) == 0 {
			continue
		}
		srv := webrtc.ICEServer{URLs: urls, Username: s.Username}
		if s.Credential != "" {
			srv.Credential = s.Credential
			srv.CredentialType = webrtc.ICECredentialTypePassword
		}
		parsed = append(parsed, srv)
	}
	if len(parsed) > 0 {
		return parsed
	}
	return servers
}

func parseHACandidate(raw json.RawMessage) (webrtc.ICECandidateInit, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return webrtc.ICECandidateInit{}, false
	}
	var candStr string
	if json.Unmarshal(trimmed, &candStr) == nil && strings.TrimSpace(candStr) != "" {
		return webrtc.ICECandidateInit{Candidate: candStr}, true
	}
	var obj webrtc.ICECandidateInit
	if json.Unmarshal(trimmed, &obj) == nil && strings.TrimSpace(obj.Candidate) != "" {
		return obj, true
	}
	return webrtc.ICECandidateInit{}, false
}

// captureH264KeyframeJPEG reads RTP packets from track until a complete H.264 IDR keyframe
// (with SPS + PPS) is assembled in Annex-B format, then decodes a single JPEG via ffmpeg.
func captureH264KeyframeJPEG(ctx context.Context, ffmpegBin string, track *webrtc.TrackRemote) ([]byte, error) {
	var depkt codecs.H264Packet
	var sps, pps []byte
	var buf bytes.Buffer
	haveIDR := false
	idrTimestamp := uint32(0)

	for {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		pkt, _, err := track.ReadRTP()
		if err != nil {
			return nil, fmt.Errorf("read H264 RTP: %w", err)
		}
		raw, err := depkt.Unmarshal(pkt.Payload)
		if err != nil || len(raw) == 0 {
			continue
		}
		for _, nal := range splitAnnexBNALUs(raw) {
			if len(nal) == 0 {
				continue
			}
			nalType := nal[0] & 0x1F
			switch nalType {
			case 7: // SPS
				sps = append(sps[:0], nal...)
			case 8: // PPS
				pps = append(pps[:0], nal...)
			case 5: // IDR slice
				if !haveIDR {
					buf.Reset()
					if len(sps) > 0 {
						buf.Write([]byte{0, 0, 0, 1})
						buf.Write(sps)
					}
					if len(pps) > 0 {
						buf.Write([]byte{0, 0, 0, 1})
						buf.Write(pps)
					}
					haveIDR = true
					idrTimestamp = pkt.Timestamp
				}
				buf.Write([]byte{0, 0, 0, 1})
				buf.Write(nal)
			default:
				if haveIDR && pkt.Timestamp == idrTimestamp {
					buf.Write([]byte{0, 0, 0, 1})
					buf.Write(nal)
				}
			}
		}

		// Complete IDR frame when RTP marker is set or timestamp advances after we collected SPS+PPS+IDR.
		if haveIDR && len(sps) > 0 && len(pps) > 0 && (pkt.Marker || pkt.Timestamp != idrTimestamp || buf.Len() > maxBitstreamBytes) {
			jpeg, decErr := decodeStreamToJPEG(ctx, ffmpegBin, "h264", buf.Bytes())
			if decErr == nil && len(jpeg) > 0 {
				return jpeg, nil
			}
			// Reset and wait for next keyframe if partial decode failed.
			haveIDR = false
			buf.Reset()
		}
	}
}

func splitAnnexBNALUs(data []byte) [][]byte {
	var nals [][]byte
	start := -1
	i := 0
	for i < len(data) {
		scLen := 0
		if i+3 < len(data) && data[i] == 0 && data[i+1] == 0 && data[i+2] == 0 && data[i+3] == 1 {
			scLen = 4
		} else if i+2 < len(data) && data[i] == 0 && data[i+1] == 0 && data[i+2] == 1 {
			scLen = 3
		}
		if scLen > 0 {
			if start >= 0 && i > start {
				nals = append(nals, data[start:i])
			}
			i += scLen
			start = i
			continue
		}
		i++
	}
	if start >= 0 && start < len(data) {
		nals = append(nals, data[start:])
	}
	if len(nals) == 0 && len(data) > 0 {
		nals = append(nals, data)
	}
	return nals
}

// captureVP8KeyframeJPEG reads RTP packets from track until a complete VP8 keyframe arrives,
// wraps it in a minimal IVF container, and decodes a single JPEG via ffmpeg.
func captureVP8KeyframeJPEG(ctx context.Context, ffmpegBin string, track *webrtc.TrackRemote) ([]byte, error) {
	var frameBuf bytes.Buffer
	collecting := false
	frameTS := uint32(0)

	for {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		pkt, _, err := track.ReadRTP()
		if err != nil {
			return nil, fmt.Errorf("read VP8 RTP: %w", err)
		}
		var vp8 codecs.VP8Packet
		payload, err := vp8.Unmarshal(pkt.Payload)
		if err != nil || len(payload) == 0 {
			continue
		}
		if vp8.S == 1 && vp8.PID == 0 {
			isKeyframe := (payload[0] & 0x01) == 0
			if isKeyframe {
				frameBuf.Reset()
				collecting = true
				frameTS = pkt.Timestamp
			} else if collecting && pkt.Timestamp != frameTS {
				collecting = false
			}
		}
		if !collecting {
			continue
		}
		frameBuf.Write(payload)
		if pkt.Marker && frameBuf.Len() > 10 {
			ivf := wrapVP8InIVF(frameBuf.Bytes())
			jpeg, decErr := decodeStreamToJPEG(ctx, ffmpegBin, "ivf", ivf)
			if decErr == nil && len(jpeg) > 0 {
				return jpeg, nil
			}
			collecting = false
			frameBuf.Reset()
		}
		if frameBuf.Len() > maxBitstreamBytes {
			collecting = false
			frameBuf.Reset()
		}
	}
}

func wrapVP8InIVF(frame []byte) []byte {
	w, h := uint16(640), uint16(480)
	if len(frame) >= 10 && frame[3] == 0x9d && frame[4] == 0x01 && frame[5] == 0x2a {
		w = binary.LittleEndian.Uint16(frame[6:8]) & 0x3FFF
		h = binary.LittleEndian.Uint16(frame[8:10]) & 0x3FFF
	}
	var out bytes.Buffer
	out.Grow(32 + 12 + len(frame))
	out.WriteString("DKIF")
	_ = binary.Write(&out, binary.LittleEndian, uint16(0))  // version
	_ = binary.Write(&out, binary.LittleEndian, uint16(32)) // header size
	out.WriteString("VP80")
	_ = binary.Write(&out, binary.LittleEndian, w)
	_ = binary.Write(&out, binary.LittleEndian, h)
	_ = binary.Write(&out, binary.LittleEndian, uint32(30)) // framerate
	_ = binary.Write(&out, binary.LittleEndian, uint32(1))  // timescale
	_ = binary.Write(&out, binary.LittleEndian, uint32(1))  // frame count
	_ = binary.Write(&out, binary.LittleEndian, uint32(0))  // unused

	_ = binary.Write(&out, binary.LittleEndian, uint32(len(frame)))
	_ = binary.Write(&out, binary.LittleEndian, uint64(0))
	out.Write(frame)
	return out.Bytes()
}

func decodeStreamToJPEG(ctx context.Context, ffmpegBin, inputFormat string, bitstream []byte) ([]byte, error) {
	decCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(
		decCtx,
		ffmpegBin,
		"-hide_banner",
		"-loglevel", "error",
		"-f", inputFormat,
		"-i", "pipe:0",
		"-frames:v", "1",
		"-f", "image2pipe",
		"-vcodec", "mjpeg",
		"-q:v", "4",
		"pipe:1",
	)
	cmd.Stdin = bytes.NewReader(bitstream)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg != "" {
			return nil, fmt.Errorf("ffmpeg decode (%s): %s", inputFormat, msg)
		}
		return nil, fmt.Errorf("ffmpeg decode (%s): %w", inputFormat, err)
	}
	if stdout.Len() == 0 {
		return nil, fmt.Errorf("ffmpeg decode (%s) produced empty JPEG", inputFormat)
	}
	return stdout.Bytes(), nil
}

// Ensure rtp package is referenced cleanly when building with older Go tooling.
var _ *rtp.Packet
var _ io.Reader
