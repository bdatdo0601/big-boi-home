package ha

import (
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/bdatdo0601/big-boi-home/internal/config"
)

const (
	ringMQTTRepoURL    = "https://github.com/tsightler/ring-mqtt.git"
	ringMQTTVersionTag = "v5.9.3"
	ringMQTTPort       = "55123"
)

// RingMQTTDir returns the managed ring-mqtt runtime directory under dataDir.
func RingMQTTDir(dataDir string) string {
	return filepath.Join(dataDir, "runtimes", "ring-mqtt")
}

// ResolveMosquittoBin locates the mosquitto binary.
func ResolveMosquittoBin() (string, error) {
	return resolveBinary("MOSQUITTO_BIN", "mosquitto", []string{
		"/opt/homebrew/sbin/mosquitto",
		"/usr/local/sbin/mosquitto",
		"/usr/sbin/mosquitto",
		"/usr/bin/mosquitto",
	})
}

// ResolveNodeBin locates a Node.js binary, preferring LTS majors supported by ring-client-api (22, 24, 20).
func ResolveNodeBin() (string, error) {
	if explicit := strings.TrimSpace(os.Getenv("NODE_BIN")); explicit != "" {
		if st, err := os.Stat(explicit); err == nil && !st.IsDir() {
			return explicit, nil
		}
		return "", fmt.Errorf("NODE_BIN %q does not exist", explicit)
	}

	candidates := collectNodeCandidates()
	var fallback string
	for _, majorTarget := range []int{22, 24, 20} {
		for _, c := range candidates {
			major, ok := probeNodeMajorVersion(c)
			if !ok {
				continue
			}
			if fallback == "" {
				fallback = c
			}
			if major == majorTarget {
				return c, nil
			}
		}
	}
	if fallback != "" {
		return fallback, nil
	}
	return "", errors.New("node binary not found in PATH, nvm, or standard locations")
}

func collectNodeCandidates() []string {
	var candidates []string
	add := func(p string) {
		p = strings.TrimSpace(p)
		if p == "" || slices.Contains(candidates, p) {
			return
		}
		if st, err := os.Stat(p); err == nil && !st.IsDir() {
			candidates = append(candidates, p)
		}
	}

	if p, err := exec.LookPath("node"); err == nil {
		add(p)
	}
	for _, p := range []string{
		"/opt/homebrew/opt/node@22/bin/node",
		"/opt/homebrew/opt/node@24/bin/node",
		"/opt/homebrew/opt/node@20/bin/node",
		"/usr/local/opt/node@22/bin/node",
		"/usr/local/opt/node@24/bin/node",
		"/usr/local/opt/node@20/bin/node",
	} {
		add(p)
	}

	home, _ := os.UserHomeDir()
	if home != "" {
		for _, nvmRoot := range []string{
			filepath.Join(home, ".config", "nvm", "versions", "node"),
			filepath.Join(home, ".nvm", "versions", "node"),
		} {
			matches, _ := filepath.Glob(filepath.Join(nvmRoot, "v*", "bin", "node"))
			slices.Sort(matches)
			slices.Reverse(matches)
			for _, m := range matches {
				add(m)
			}
		}
	}

	for _, p := range []string{
		"/opt/homebrew/bin/node",
		"/usr/local/bin/node",
		"/usr/bin/node",
	} {
		add(p)
	}
	return candidates
}

func probeNodeMajorVersion(binPath string) (int, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, binPath, "-v").Output()
	if err != nil {
		return 0, false
	}
	return parseNodeMajorVersion(string(out))
}

func parseNodeMajorVersion(raw string) (int, bool) {
	trimmed := strings.TrimPrefix(strings.TrimSpace(raw), "v")
	majorStr, _, _ := strings.Cut(trimmed, ".")
	if majorStr == "" {
		return 0, false
	}
	major, err := strconv.Atoi(majorStr)
	if err != nil || major <= 0 {
		return 0, false
	}
	return major, true
}

// ResolveNPMBin locates the npm binary.
func ResolveNPMBin() (string, error) {
	return resolveBinary("NPM_BIN", "npm", []string{
		"/opt/homebrew/bin/npm",
		"/usr/local/bin/npm",
		"/usr/bin/npm",
	})
}

func resolveBinary(envKey, name string, fallbacks []string) (string, error) {
	if explicit := strings.TrimSpace(os.Getenv(envKey)); explicit != "" {
		if st, err := os.Stat(explicit); err == nil && !st.IsDir() {
			return explicit, nil
		}
		return "", fmt.Errorf("%s %q does not exist", envKey, explicit)
	}
	if p, err := exec.LookPath(name); err == nil {
		return p, nil
	}
	for _, c := range fallbacks {
		if st, err := os.Stat(c); err == nil && !st.IsDir() {
			return c, nil
		}
	}
	return "", fmt.Errorf("%s binary not found in PATH or standard locations", name)
}

// EnsureMosquittoConfig writes a loopback-only mosquitto.conf inside dataDir.
func EnsureMosquittoConfig(dataDir string) (string, error) {
	if strings.TrimSpace(dataDir) == "" {
		return "", errors.New("dataDir is required")
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return "", fmt.Errorf("create dataDir: %w", err)
	}
	persistDir := filepath.Join(dataDir, "mosquitto-data")
	if err := os.MkdirAll(persistDir, 0o700); err != nil {
		return "", fmt.Errorf("create mosquitto data dir: %w", err)
	}
	confPath := filepath.Join(dataDir, "mosquitto.conf")
	logPath := filepath.Join(dataDir, "mosquitto.log")
	content := fmt.Sprintf(`# Managed by big-boi-home (loopback only)
listener 1883 127.0.0.1
allow_anonymous true
persistence true
persistence_location %s/
log_dest file %s
`, persistDir, logPath)
	if err := os.WriteFile(confPath, []byte(content), 0o600); err != nil {
		return "", fmt.Errorf("write mosquitto.conf: %w", err)
	}
	return confPath, nil
}

// EnsureRingMQTTConfig writes ring-mqtt/config.json synchronized with plugin config.
func EnsureRingMQTTConfig(dataDir string, cfg config.RingMQTTConfig) (string, error) {
	dir := RingMQTTDir(dataDir)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", fmt.Errorf("create ring-mqtt dir: %w", err)
	}
	locIDs := cfg.LocationIDs
	if locIDs == nil {
		locIDs = []string{}
	}
	payload := map[string]any{
		"mqtt_url":        cmp.Or(strings.TrimSpace(cfg.MQTTURL), "mqtt://127.0.0.1:1883"),
		"mqtt_options":    "",
		"livestream_user": "",
		"livestream_pass": "",
		"disarm_code":     cfg.DisarmCode,
		"enable_cameras":  cfg.EnableCameras,
		"enable_modes":    cfg.EnableModes,
		"enable_panic":    cfg.EnablePanic,
		"hass_topic":      "homeassistant/status",
		"ring_topic":      "ring",
		"location_ids":    locIDs,
	}
	confPath := filepath.Join(dir, "config.json")
	if err := writeJSONAtomic(confPath, payload); err != nil {
		return "", err
	}
	return confPath, nil
}

// BootstrapRingMQTT installs ring-mqtt at pinned tag v5.9.3 under ${DATA_DIR}/runtimes/ring-mqtt.
func BootstrapRingMQTT(ctx context.Context, dataDir string, cfg config.RingMQTTConfig, logOut io.Writer) error {
	if strings.TrimSpace(dataDir) == "" {
		return errors.New("dataDir is required")
	}
	if logOut == nil {
		logOut = io.Discard
	}
	npmBin, err := ResolveNPMBin()
	if err != nil {
		return err
	}
	if _, err := ResolveNodeBin(); err != nil {
		return err
	}

	dir := RingMQTTDir(dataDir)
	if err := os.MkdirAll(filepath.Dir(dir), 0o755); err != nil {
		return fmt.Errorf("create runtimes dir: %w", err)
	}

	entryJS := filepath.Join(dir, "ring-mqtt.js")
	if _, err := os.Stat(entryJS); errors.Is(err, os.ErrNotExist) {
		_, _ = fmt.Fprintf(logOut, "cloning ring-mqtt %s into %s\n", ringMQTTVersionTag, dir)
		if err := runLoggedCmd(ctx, logOut, "git", "clone", "--depth", "1", "--branch", ringMQTTVersionTag, ringMQTTRepoURL, dir); err != nil {
			return fmt.Errorf("git clone ring-mqtt: %w", err)
		}
	}

	nodeModules := filepath.Join(dir, "node_modules")
	if _, err := os.Stat(nodeModules); errors.Is(err, os.ErrNotExist) {
		_, _ = fmt.Fprintf(logOut, "installing ring-mqtt npm dependencies...\n")
		installCmd := "ci"
		if _, lockErr := os.Stat(filepath.Join(dir, "package-lock.json")); errors.Is(lockErr, os.ErrNotExist) {
			installCmd = "install"
		}
		cmd := exec.CommandContext(ctx, npmBin, installCmd, "--omit=dev")
		cmd.Dir = dir
		cmd.Stdout = logOut
		cmd.Stderr = logOut
		cmd.Env = prependPathEnv(filepath.Dir(npmBin))
		if err := cmd.Run(); err != nil {
			return fmt.Errorf("npm %s failed: %w", installCmd, err)
		}
	}

	if _, err := EnsureMosquittoConfig(dataDir); err != nil {
		return err
	}
	if _, err := EnsureRingMQTTConfig(dataDir, cfg); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(logOut, "ring-mqtt runtime ready (%s)\n", entryJS)
	return nil
}

// RingMQTTStatus summarizes the managed Mosquitto and ring-mqtt sidecars.
type RingMQTTStatus struct {
	Enabled         bool   `json:"enabled"`
	State           string `json:"state"` // "disabled" | "bootstrapping" | "starting" | "needs_2fa" | "connected" | "restarting" | "error"
	MosquittoState  string `json:"mosquitto_state"`
	MQTTReachable   bool   `json:"mqtt_reachable"`
	AuthUIReachable bool   `json:"auth_ui_reachable"`
	PID             int    `json:"pid,omitempty"`
	MosquittoPID    int    `json:"mosquitto_pid,omitempty"`
	LastError       string `json:"last_error,omitempty"`
	AuthPath        string `json:"auth_path"`
	LogPath         string `json:"log_path,omitempty"`
}

// RingMQTTSupervisor supervises loopback Mosquitto and ring-mqtt when runtime.ringMqtt.enabled is true.
type RingMQTTSupervisor struct {
	dataDir  string
	cfgStore *config.Store
	logOut   io.Writer
	notifyCh chan struct{}

	mu             sync.RWMutex
	enabled        bool
	state          string
	mosquittoState string
	pid            int
	mosquittoPID   int
	lastError      string
}

// NewRingMQTTSupervisor constructs a sidecar supervisor driven by cfgStore.
func NewRingMQTTSupervisor(dataDir string, cfgStore *config.Store, logOut io.Writer) *RingMQTTSupervisor {
	return &RingMQTTSupervisor{
		dataDir:        dataDir,
		cfgStore:       cfgStore,
		logOut:         cmp.Or(logOut, io.Discard),
		notifyCh:       make(chan struct{}, 1),
		state:          "disabled",
		mosquittoState: "disabled",
	}
}

// NotifyConfigChanged wakes the supervisor so config reloads take effect immediately.
func (s *RingMQTTSupervisor) NotifyConfigChanged() {
	select {
	case s.notifyCh <- struct{}{}:
	default:
	}
}

// Status probes live MQTT/2FA endpoints and returns a RingMQTTStatus snapshot.
func (s *RingMQTTSupervisor) Status() RingMQTTStatus {
	s.mu.RLock()
	st := RingMQTTStatus{
		Enabled:        s.enabled,
		State:          s.state,
		MosquittoState: s.mosquittoState,
		PID:            s.pid,
		MosquittoPID:   s.mosquittoPID,
		LastError:      s.lastError,
		AuthPath:       "/_fleet/ring-auth/",
		LogPath:        filepath.Join(s.dataDir, "ring-mqtt.log"),
	}
	s.mu.RUnlock()

	if !st.Enabled {
		return st
	}
	st.MQTTReachable = probeTCP("127.0.0.1:1883", 300*time.Millisecond)
	if authReachable, connected := probeRingAuthUI(); authReachable {
		st.AuthUIReachable = true
		if connected {
			st.State = "connected"
		} else if st.State == "running" || st.State == "starting" {
			st.State = "needs_2fa"
		}
	} else if st.PID > 0 && hasRingRefreshToken(s.dataDir) {
		st.State = "connected"
	}
	return st
}

func (s *RingMQTTSupervisor) setEnabled(enabled bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.enabled = enabled
	if !enabled {
		s.state = "disabled"
		s.mosquittoState = "disabled"
		s.pid = 0
		s.mosquittoPID = 0
		s.lastError = ""
	}
}

func (s *RingMQTTSupervisor) setState(state string, pid int, errMsg string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.state = state
	s.pid = pid
	s.lastError = errMsg
}

func (s *RingMQTTSupervisor) setMosquittoState(state string, pid int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.mosquittoState = state
	s.mosquittoPID = pid
}

// Run supervises Mosquitto and ring-mqtt whenever runtime.ringMqtt.enabled is true.
func (s *RingMQTTSupervisor) Run(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			s.setEnabled(false)
			return
		}
		cfg := s.cfgStore.Current().Runtime.RingMQTT
		if !cfg.Enabled {
			s.setEnabled(false)
			select {
			case <-ctx.Done():
				return
			case <-s.notifyCh:
			}
			continue
		}

		s.setEnabled(true)
		sessionCtx, sessionCancel := context.WithCancel(ctx)
		var wg sync.WaitGroup

		if cfg.IsManagedMosquitto() {
			wg.Add(1)
			go func() {
				defer wg.Done()
				s.runMosquittoLoop(sessionCtx)
			}()
		} else {
			s.setMosquittoState("external", 0)
		}

		wg.Add(1)
		go func(activeCfg config.RingMQTTConfig) {
			defer wg.Done()
			s.runRingMQTTLoop(sessionCtx, activeCfg)
		}(cfg)

		// Wait until config changes meaningfully or parent context cancels.
		for sessionCtx.Err() == nil {
			select {
			case <-ctx.Done():
				sessionCancel()
			case <-s.notifyCh:
				nextCfg := s.cfgStore.Current().Runtime.RingMQTT
				if !nextCfg.Enabled || !reflect.DeepEqual(nextCfg, cfg) {
					sessionCancel()
				}
			}
		}
		wg.Wait()
		sessionCancel()
	}
}

func (s *RingMQTTSupervisor) runMosquittoLoop(ctx context.Context) {
	if probeTCP("127.0.0.1:1883", 300*time.Millisecond) {
		s.setMosquittoState("external", 0)
		<-ctx.Done()
		return
	}

	mosqBin, err := ResolveMosquittoBin()
	if err != nil {
		s.setMosquittoState("error", 0)
		s.setState("error", 0, err.Error())
		<-ctx.Done()
		return
	}
	confPath, err := EnsureMosquittoConfig(s.dataDir)
	if err != nil {
		s.setMosquittoState("error", 0)
		s.setState("error", 0, err.Error())
		<-ctx.Done()
		return
	}

	backoff := 2 * time.Second
	for ctx.Err() == nil {
		cmd := exec.Command(mosqBin, "-c", confPath)
		if err := cmd.Start(); err != nil {
			s.setMosquittoState("error", 0)
		} else {
			s.setMosquittoState("running", cmd.Process.Pid)
			_ = waitChildWithShutdown(ctx, cmd, 8*time.Second)
		}
		if ctx.Err() != nil {
			s.setMosquittoState("disabled", 0)
			return
		}
		s.setMosquittoState("restarting", 0)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		if backoff < 30*time.Second {
			backoff *= 2
		}
	}
}

func (s *RingMQTTSupervisor) runRingMQTTLoop(ctx context.Context, cfg config.RingMQTTConfig) {
	// Wait briefly for Mosquitto to bind 127.0.0.1:1883.
	for range 25 {
		if ctx.Err() != nil || probeTCP("127.0.0.1:1883", 200*time.Millisecond) {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}

	backoff := 2 * time.Second
	for ctx.Err() == nil {
		s.setState("bootstrapping", 0, "")
		if err := BootstrapRingMQTT(ctx, s.dataDir, cfg, s.logOut); err != nil {
			if ctx.Err() != nil {
				return
			}
			s.setState("error", 0, err.Error())
			select {
			case <-ctx.Done():
				return
			case <-time.After(30 * time.Second):
			}
			continue
		}

		nodeBin, err := ResolveNodeBin()
		if err != nil {
			s.setState("error", 0, err.Error())
			<-ctx.Done()
			return
		}

		logPath := filepath.Join(s.dataDir, "ring-mqtt.log")
		logFile, lErr := os.OpenFile(logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
		if lErr != nil {
			s.setState("error", 0, lErr.Error())
			select {
			case <-ctx.Done():
				return
			case <-time.After(10 * time.Second):
			}
			continue
		}

		dir := RingMQTTDir(s.dataDir)
		cmd := exec.Command(nodeBin, filepath.Join(dir, "ring-mqtt.js"))
		cmd.Dir = dir
		cmd.Stdout = logFile
		cmd.Stderr = logFile
		cmd.Env = append(prependPathEnv(filepath.Dir(nodeBin)), "DEBUG=ring-mqtt")

		startedAt := time.Now()
		s.setState("starting", 0, "")
		if err := cmd.Start(); err != nil {
			_ = logFile.Close()
			s.setState("error", 0, err.Error())
		} else {
			s.setState("running", cmd.Process.Pid, "")
			exitErr := waitChildWithShutdown(ctx, cmd, 10*time.Second)
			_ = logFile.Close()
			if ctx.Err() != nil {
				return
			}
			if time.Since(startedAt) > 2*time.Minute {
				backoff = 2 * time.Second
			}
			errText := ""
			if exitErr != nil {
				errText = exitErr.Error()
			}
			s.setState("restarting", 0, errText)
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		if backoff < 30*time.Second {
			backoff *= 2
			if backoff > 30*time.Second {
				backoff = 30 * time.Second
			}
		}
	}
}

func waitChildWithShutdown(ctx context.Context, cmd *exec.Cmd, grace time.Duration) error {
	waitCh := make(chan error, 1)
	go func() {
		waitCh <- cmd.Wait()
	}()
	select {
	case err := <-waitCh:
		return err
	case <-ctx.Done():
		if runtime.GOOS != "windows" {
			_ = cmd.Process.Signal(syscall.SIGTERM)
		} else {
			_ = cmd.Process.Kill()
		}
		select {
		case err := <-waitCh:
			return err
		case <-time.After(grace):
			_ = cmd.Process.Kill()
			return <-waitCh
		}
	}
}

func prependPathEnv(dir string) []string {
	cur := os.Getenv("PATH")
	next := dir
	if cur != "" {
		next = dir + string(os.PathListSeparator) + cur
	}
	env := make([]string, 0, len(os.Environ())+1)
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "PATH=") || strings.HasPrefix(kv, "HA_TOKEN=") {
			continue
		}
		env = append(env, kv)
	}
	return append(env, "PATH="+next)
}

func probeTCP(addr string, timeout time.Duration) bool {
	conn, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

func probeRingAuthUI() (reachable bool, connected bool) {
	cl := &http.Client{Timeout: 300 * time.Millisecond}
	resp, err := cl.Get("http://127.0.0.1:" + ringMQTTPort + "/get-state")
	if err != nil {
		return false, false
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return false, false
	}
	var payload struct {
		Connected bool `json:"connected"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&payload); err != nil {
		return true, false
	}
	return true, payload.Connected
}

func hasRingRefreshToken(dataDir string) bool {
	raw, err := os.ReadFile(filepath.Join(RingMQTTDir(dataDir), "ring-state.json"))
	if err != nil {
		return false
	}
	var st struct {
		RingToken string `json:"ring_token"`
	}
	if err := json.Unmarshal(raw, &st); err != nil {
		return false
	}
	tok := strings.TrimSpace(st.RingToken)
	if tok == "" {
		return false
	}
	if decoded, err := decodeBase64Any(tok); err == nil {
		var authObj map[string]any
		if json.Unmarshal(decoded, &authObj) == nil {
			rt, _ := authObj["rt"].(string)
			return strings.TrimSpace(rt) != ""
		}
	}
	return true
}

func decodeBase64Any(raw string) ([]byte, error) {
	for _, enc := range []*base64.Encoding{
		base64.StdEncoding,
		base64.RawStdEncoding,
		base64.URLEncoding,
		base64.RawURLEncoding,
	} {
		if b, err := enc.DecodeString(raw); err == nil {
			return b, nil
		}
	}
	return nil, errors.New("invalid base64")
}
