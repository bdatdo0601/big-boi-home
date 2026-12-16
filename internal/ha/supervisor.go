// Package ha supervises a bundled Home Assistant Core uv virtualenv and talks to HA REST/WebSocket APIs.
package ha

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	defaultPythonSpec   = "3.14"
	bootstrapTimeout    = 15 * time.Minute
	shutdownGracePeriod = 15 * time.Second
)

const defaultHAConfigYAML = `# Managed defaults for big-boi-home (safe to edit; HTTP proxy config lives in .storage/http).
default_config:

automation: !include automations.yaml
script: !include scripts.yaml
scene: !include scenes.yaml
`

const legacyDefaultHTTPBlock = `
# Allow Fleet edge reverse proxy on loopback to forward mesh UI and WebSocket traffic.
http:
  use_x_forwarded_for: true
  trusted_proxies:
    - 127.0.0.1
    - ::1
`

const legacyAppendedHTTPBlock = `
# Added by big-boi-home so Fleet edge reverse proxy can forward mesh UI traffic.
http:
  use_x_forwarded_for: true
  trusted_proxies:
    - 127.0.0.1
    - ::1
`

// VenvDir returns the managed Home Assistant virtualenv path inside dataDir.
func VenvDir(dataDir string) string {
	return filepath.Join(dataDir, "runtimes", "homeassistant")
}

// ConfigDir returns the Home Assistant configuration directory inside dataDir.
func ConfigDir(dataDir string) string {
	return filepath.Join(dataDir, "ha-config")
}

// HassBinPath returns the expected hass binary path inside the managed virtualenv.
func HassBinPath(dataDir string) string {
	return filepath.Join(VenvDir(dataDir), "bin", "hass")
}

// ResolveUVBin locates the uv binary from UV_BIN, PATH, or common user/Homebrew directories.
func ResolveUVBin() (string, error) {
	if explicit := strings.TrimSpace(os.Getenv("UV_BIN")); explicit != "" {
		if st, err := os.Stat(explicit); err == nil && !st.IsDir() {
			return explicit, nil
		}
		return "", fmt.Errorf("UV_BIN %q does not exist", explicit)
	}
	if p, err := exec.LookPath("uv"); err == nil {
		return p, nil
	}
	home, _ := os.UserHomeDir()
	candidates := []string{
		filepath.Join(home, ".local", "bin", "uv"),
		filepath.Join(home, ".cargo", "bin", "uv"),
		"/opt/homebrew/bin/uv",
		"/usr/local/bin/uv",
		"/usr/bin/uv",
	}
	for _, c := range candidates {
		if c == "" {
			continue
		}
		if st, err := os.Stat(c); err == nil && !st.IsDir() {
			return c, nil
		}
	}
	return "", errors.New("uv binary not found in PATH, ~/.local/bin/uv, or /opt/homebrew/bin/uv")
}

// EnsureConfig initializes ha-config/, strips legacy YAML http blocks, and configures .storage/http for loopback reverse-proxy headers.
func EnsureConfig(configDir string) error {
	if err := os.MkdirAll(configDir, 0o700); err != nil {
		return fmt.Errorf("create HA config dir: %w", err)
	}
	for _, emptyYAML := range []string{"automations.yaml", "scripts.yaml", "scenes.yaml"} {
		p := filepath.Join(configDir, emptyYAML)
		if _, err := os.Stat(p); errors.Is(err, os.ErrNotExist) {
			if err := os.WriteFile(p, []byte("[]\n"), 0o600); err != nil {
				return fmt.Errorf("create %s: %w", emptyYAML, err)
			}
		}
	}

	cfgPath := filepath.Join(configDir, "configuration.yaml")
	raw, err := os.ReadFile(cfgPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if wErr := os.WriteFile(cfgPath, []byte(defaultHAConfigYAML), 0o600); wErr != nil {
				return fmt.Errorf("create configuration.yaml: %w", wErr)
			}
		} else {
			return fmt.Errorf("read configuration.yaml: %w", err)
		}
	} else {
		text := string(raw)
		cleaned := strings.ReplaceAll(text, legacyDefaultHTTPBlock, "\n")
		cleaned = strings.ReplaceAll(cleaned, legacyAppendedHTTPBlock, "\n")
		cleaned = strings.TrimRight(cleaned, "\n") + "\n"
		if cleaned != text {
			if wErr := os.WriteFile(cfgPath, []byte(cleaned), 0o600); wErr != nil {
				return fmt.Errorf("clean configuration.yaml proxy block: %w", wErr)
			}
		}
	}

	if err := ensureHTTPStorage(configDir); err != nil {
		return err
	}
	if runtime.GOOS == "darwin" && strings.ToLower(strings.TrimSpace(os.Getenv("HA_ENABLE_DARWIN_BLUETOOTH"))) != "true" {
		if err := ensureDarwinBluetoothDisabled(configDir); err != nil {
			return err
		}
	}
	return nil
}

func ensureHTTPStorage(configDir string) error {
	storageDir := filepath.Join(configDir, ".storage")
	if err := os.MkdirAll(storageDir, 0o700); err != nil {
		return fmt.Errorf("create HA .storage dir: %w", err)
	}
	httpPath := filepath.Join(storageDir, "http")

	root := map[string]any{}
	if raw, err := os.ReadFile(httpPath); err == nil && len(strings.TrimSpace(string(raw))) > 0 {
		if uErr := json.Unmarshal(raw, &root); uErr != nil {
			return fmt.Errorf("parse %s: %w", httpPath, uErr)
		}
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("read %s: %w", httpPath, err)
	}

	root["version"] = 3
	root["minor_version"] = 2
	root["key"] = "http"

	data, _ := root["data"].(map[string]any)
	if data == nil {
		data = map[string]any{}
	}
	stable, _ := data["stable"].(map[string]any)
	if stable == nil {
		stable = map[string]any{}
	}

	defaults := map[string]any{
		"server_port":                 8123,
		"ssl_peer_certificate_remote": false,
		"cors_allowed_origins":        []string{"https://cast.home-assistant.io"},
		"login_attempts_threshold":    -1,
		"ip_ban_enabled":              true,
		"ssl_profile":                 "intermediate_v6",
		"use_x_frame_options":         true,
		"created_at":                  time.Now().UTC().Format(time.RFC3339),
		"error":                       nil,
		"error_message":               nil,
	}
	for k, v := range defaults {
		if _, exists := stable[k]; !exists {
			stable[k] = v
		}
	}

	stable["use_x_forwarded_for"] = true
	stable["trusted_proxies"] = mergeTrustedProxies(stable["trusted_proxies"], "127.0.0.1/32", "::1/128")

	data["stable"] = stable
	data["pending"] = nil
	data["yaml_migration_done"] = true
	root["data"] = data

	return writeJSONAtomic(httpPath, root)
}

const darwinDefaultBluetoothAddress = "00:00:00:00:00:00"

// ensureDarwinBluetoothDisabled disables macOS Core Bluetooth discovery in core.config_entries
// so headless LaunchAgent processes without Bluetooth TCC permission do not stall Stage 1 bootstrap.
func ensureDarwinBluetoothDisabled(configDir string) error {
	storageDir := filepath.Join(configDir, ".storage")
	if err := os.MkdirAll(storageDir, 0o700); err != nil {
		return fmt.Errorf("create HA .storage dir: %w", err)
	}
	entriesPath := filepath.Join(storageDir, "core.config_entries")

	root := map[string]any{}
	if raw, err := os.ReadFile(entriesPath); err == nil && len(strings.TrimSpace(string(raw))) > 0 {
		if uErr := json.Unmarshal(raw, &root); uErr != nil {
			return fmt.Errorf("parse %s: %w", entriesPath, uErr)
		}
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("read %s: %w", entriesPath, err)
	}

	if _, ok := root["version"]; !ok {
		root["version"] = 1
	}
	if _, ok := root["minor_version"]; !ok {
		root["minor_version"] = 5
	}
	root["key"] = "core.config_entries"

	data, _ := root["data"].(map[string]any)
	if data == nil {
		data = map[string]any{}
	}
	rawEntries, _ := data["entries"].([]any)
	entries := make([]any, 0, len(rawEntries)+1)
	found := false
	changed := false

	for _, item := range rawEntries {
		entry, ok := item.(map[string]any)
		if !ok {
			entries = append(entries, item)
			continue
		}
		if entry["domain"] == "bluetooth" && entry["unique_id"] == darwinDefaultBluetoothAddress {
			found = true
			if entry["disabled_by"] == nil {
				entry["disabled_by"] = "user"
				entry["modified_at"] = time.Now().UTC().Format(time.RFC3339)
				changed = true
			}
		}
		entries = append(entries, entry)
	}

	if !found {
		now := time.Now().UTC().Format(time.RFC3339)
		entries = append(entries, map[string]any{
			"created_at":               now,
			"data":                     map[string]any{},
			"disabled_by":              "user",
			"discovery_keys":           map[string]any{},
			"domain":                   "bluetooth",
			"entry_id":                 "01BIGBOIHOMEDARWINBT000001",
			"minor_version":            1,
			"modified_at":              now,
			"options":                  map[string]any{},
			"pref_disable_new_entities": false,
			"pref_disable_polling":     false,
			"source":                   "integration_discovery",
			"subentries":               []any{},
			"title":                    "macOS Core Bluetooth (disabled for headless LaunchAgent)",
			"unique_id":                darwinDefaultBluetoothAddress,
			"version":                  1,
		})
		changed = true
	}

	if !changed {
		return nil
	}

	data["entries"] = entries
	root["data"] = data
	return writeJSONAtomic(entriesPath, root)
}

func writeJSONAtomic(targetPath string, payload any) error {
	encoded, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal %s: %w", targetPath, err)
	}
	encoded = append(encoded, '\n')

	dir := filepath.Dir(targetPath)
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return fmt.Errorf("create temp storage file: %w", err)
	}
	tmpPath := tmp.Name()
	if _, err := tmp.Write(encoded); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("write temp storage file: %w", err)
	}
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("chmod temp storage file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("close temp storage file: %w", err)
	}
	if err := os.Rename(tmpPath, targetPath); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("replace %s: %w", targetPath, err)
	}
	return nil
}

func mergeTrustedProxies(existing any, required ...string) []string {
	var out []string
	switch v := existing.(type) {
	case []string:
		for _, item := range v {
			if trimmed := strings.TrimSpace(item); trimmed != "" && !slices.Contains(out, trimmed) {
				out = append(out, trimmed)
			}
		}
	case []any:
		for _, raw := range v {
			if s, ok := raw.(string); ok {
				if trimmed := strings.TrimSpace(s); trimmed != "" && !slices.Contains(out, trimmed) {
					out = append(out, trimmed)
				}
			}
		}
	}
	for _, req := range required {
		if !slices.Contains(out, req) {
			out = append(out, req)
		}
	}
	return out
}

// Bootstrap installs Home Assistant Core into ${DATA_DIR}/runtimes/homeassistant via uv and initializes ha-config/.
func Bootstrap(ctx context.Context, dataDir string, upgrade bool, logOut io.Writer) error {
	if strings.TrimSpace(dataDir) == "" {
		return errors.New("dataDir is required")
	}
	if logOut == nil {
		logOut = io.Discard
	}
	uvBin, err := ResolveUVBin()
	if err != nil {
		return err
	}

	venvDir := VenvDir(dataDir)
	configDir := ConfigDir(dataDir)
	hassBin := HassBinPath(dataDir)

	if err := os.MkdirAll(filepath.Dir(venvDir), 0o755); err != nil {
		return fmt.Errorf("create runtimes dir: %w", err)
	}

	runCtx, cancel := context.WithTimeout(ctx, bootstrapTimeout)
	defer cancel()

	_, hassErr := os.Stat(hassBin)
	needsInstall := errors.Is(hassErr, os.ErrNotExist) || upgrade

	if errors.Is(hassErr, os.ErrNotExist) {
		_, _ = fmt.Fprintf(logOut, "creating Python %s virtualenv at %s\n", defaultPythonSpec, venvDir)
		if err := runLoggedCmd(runCtx, logOut, uvBin, "venv", "--seed", "--clear", "--python", defaultPythonSpec, venvDir); err != nil {
			return fmt.Errorf("uv venv failed: %w", err)
		}
	}

	if needsInstall {
		pyBin := filepath.Join(venvDir, "bin", "python")
		_, _ = fmt.Fprintf(logOut, "installing homeassistant into %s via uv\n", venvDir)
		if err := runLoggedCmd(runCtx, logOut, uvBin, "pip", "install", "--python", pyBin, "--upgrade", "homeassistant"); err != nil {
			return fmt.Errorf("uv pip install homeassistant failed: %w", err)
		}
	}

	if _, err := os.Stat(hassBin); err != nil {
		return fmt.Errorf("hass binary missing after install at %s: %w", hassBin, err)
	}
	if err := EnsureConfig(configDir); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(logOut, "homeassistant runtime ready (%s)\n", hassBin)
	return nil
}

func runLoggedCmd(ctx context.Context, out io.Writer, bin string, args ...string) error {
	cmd := exec.CommandContext(ctx, bin, args...)
	cmd.Stdout = out
	cmd.Stderr = out
	return cmd.Run()
}

// SupervisorStatus reports the live state of the bundled Home Assistant Core child process.
type SupervisorStatus struct {
	Managed   bool   `json:"managed"`
	State     string `json:"state"` // "disabled" | "bootstrapping" | "starting" | "running" | "restarting" | "stopped" | "error"
	VenvDir   string `json:"venv_dir,omitempty"`
	ConfigDir string `json:"config_dir,omitempty"`
	HassBin   string `json:"hass_bin,omitempty"`
	PID       int    `json:"pid,omitempty"`
	Restarts  int    `json:"restarts"`
	LastError string `json:"last_error,omitempty"`
	LogPath   string `json:"log_path,omitempty"`
}

// Supervisor manages the lifecycle of the bundled Home Assistant Core process.
type Supervisor struct {
	dataDir string
	managed bool
	logOut  io.Writer

	mu        sync.RWMutex
	state     string
	pid       int
	restarts  int
	lastError string
}

// NewSupervisor creates a Supervisor for Home Assistant Core under dataDir.
func NewSupervisor(dataDir string, managed bool, logOut io.Writer) *Supervisor {
	initialState := "stopped"
	if !managed {
		initialState = "disabled"
	}
	return &Supervisor{
		dataDir: dataDir,
		managed: managed,
		logOut:  cmp.Or(logOut, io.Discard),
		state:   initialState,
	}
}

// Status returns a snapshot of the supervisor state.
func (s *Supervisor) Status() SupervisorStatus {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return SupervisorStatus{
		Managed:   s.managed,
		State:     s.state,
		VenvDir:   VenvDir(s.dataDir),
		ConfigDir: ConfigDir(s.dataDir),
		HassBin:   HassBinPath(s.dataDir),
		PID:       s.pid,
		Restarts:  s.restarts,
		LastError: s.lastError,
		LogPath:   filepath.Join(s.dataDir, "ha-core.log"),
	}
}

func (s *Supervisor) setState(state string, pid int, errMsg string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.state = state
	s.pid = pid
	s.lastError = errMsg
}

func (s *Supervisor) incRestarts() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.restarts++
}

// Run supervises Home Assistant Core until ctx is canceled.
func (s *Supervisor) Run(ctx context.Context) {
	if !s.managed {
		s.setState("disabled", 0, "")
		<-ctx.Done()
		return
	}

	backoff := 2 * time.Second
	for {
		if ctx.Err() != nil {
			s.setState("stopped", 0, "")
			return
		}

		hassBin := HassBinPath(s.dataDir)
		if _, err := os.Stat(hassBin); errors.Is(err, os.ErrNotExist) {
			s.setState("bootstrapping", 0, "")
			if bErr := Bootstrap(ctx, s.dataDir, false, s.logOut); bErr != nil {
				if ctx.Err() != nil {
					s.setState("stopped", 0, "")
					return
				}
				s.setState("error", 0, bErr.Error())
				select {
				case <-ctx.Done():
					return
				case <-time.After(30 * time.Second):
				}
				continue
			}
		} else if err := EnsureConfig(ConfigDir(s.dataDir)); err != nil {
			s.setState("error", 0, err.Error())
		}

		startedAt := time.Now()
		exitErr := s.runOnce(ctx, hassBin)
		if ctx.Err() != nil {
			s.setState("stopped", 0, "")
			return
		}
		if time.Since(startedAt) > 2*time.Minute {
			backoff = 2 * time.Second
		}
		s.incRestarts()
		errText := ""
		if exitErr != nil {
			errText = exitErr.Error()
		}
		s.setState("restarting", 0, errText)

		select {
		case <-ctx.Done():
			s.setState("stopped", 0, "")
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

func (s *Supervisor) runOnce(ctx context.Context, hassBin string) error {
	configDir := ConfigDir(s.dataDir)
	logPath := filepath.Join(s.dataDir, "ha-core.log")
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("open HA log %s: %w", logPath, err)
	}
	defer func() { _ = logFile.Close() }()

	cmd := exec.Command(hassBin, "--config", configDir)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	cmd.Env = buildHassEnv(VenvDir(s.dataDir))

	s.setState("starting", 0, "")
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start hass: %w", err)
	}
	s.setState("running", cmd.Process.Pid, "")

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
		case <-waitCh:
			return ctx.Err()
		case <-time.After(shutdownGracePeriod):
			_ = cmd.Process.Kill()
			<-waitCh
			return ctx.Err()
		}
	}
}

func buildHassEnv(venvDir string) []string {
	venvBin := filepath.Join(venvDir, "bin")
	pathExtras := []string{venvBin}
	if uvBin, err := ResolveUVBin(); err == nil {
		pathExtras = append(pathExtras, filepath.Dir(uvBin))
	}
	curPath := os.Getenv("PATH")
	newPath := strings.Join(pathExtras, string(os.PathListSeparator))
	if curPath != "" {
		newPath += string(os.PathListSeparator) + curPath
	}

	env := make([]string, 0, len(os.Environ())+2)
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "PATH=") || strings.HasPrefix(kv, "VIRTUAL_ENV=") || strings.HasPrefix(kv, "HA_TOKEN=") {
			continue
		}
		env = append(env, kv)
	}
	env = append(env, "PATH="+newPath, "VIRTUAL_ENV="+venvDir)
	return env
}
