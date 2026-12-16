// Package ha supervises a bundled Home Assistant Core uv virtualenv and talks to HA REST/WebSocket APIs.
package ha

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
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

const defaultHAConfigYAML = `# Managed defaults for big-boi-home (safe to edit; integrations are stored in .storage/).
default_config:

# Allow Fleet edge reverse proxy on loopback to forward mesh UI and WebSocket traffic.
http:
  use_x_forwarded_for: true
  trusted_proxies:
    - 127.0.0.1
    - ::1

automation: !include automations.yaml
script: !include scripts.yaml
scene: !include scenes.yaml
`

const proxyHTTPBlockYAML = `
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

// EnsureConfig initializes ha-config/ and ensures configuration.yaml allows loopback reverse-proxy headers.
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
			return os.WriteFile(cfgPath, []byte(defaultHAConfigYAML), 0o600)
		}
		return fmt.Errorf("read configuration.yaml: %w", err)
	}

	text := string(raw)
	if !strings.Contains(text, "use_x_forwarded_for") && !strings.Contains(text, "http:") {
		updated := strings.TrimRight(text, "\n") + "\n" + proxyHTTPBlockYAML
		if err := os.WriteFile(cfgPath, []byte(updated), 0o600); err != nil {
			return fmt.Errorf("update configuration.yaml proxy block: %w", err)
		}
	}
	return nil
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
