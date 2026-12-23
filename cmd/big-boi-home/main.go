package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/bdatdo0601/big-boi-home/internal/config"
	"github.com/bdatdo0601/big-boi-home/internal/ha"
	"github.com/bdatdo0601/big-boi-home/internal/mcp"
	"github.com/bdatdo0601/big-boi-home/internal/stream"
	"github.com/bdatdo0601/big-boi-home/internal/web"
)

// Version is stamped at build time via -ldflags.
var Version = "0.2.3"

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "serve":
		err = runServe(os.Args[2:])
	case "bootstrap":
		err = runBootstrap(os.Args[2:])
	case "doctor":
		err = runDoctor(os.Args[2:])
	case "version":
		fmt.Println(Version)
	case "-h", "--help", "help":
		usage()
	default:
		usage()
		err = fmt.Errorf("unknown subcommand %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Print(`usage: big-boi-home <subcommand> [flags]

Subcommands:
  serve       Run the Home Assistant Core supervisor, reverse proxy, MCP server, and SSE stream
  bootstrap   Pre-install the Home Assistant Core uv virtualenv and ha-config/
  doctor      Verify uv, Home Assistant runtime, plugin health, and MCP endpoints
  version     Print build version
`)
}

func defaultDataDir() string {
	if d := strings.TrimSpace(os.Getenv("DATA_DIR")); d != "" {
		return d
	}
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return ".big-boi-home"
	}
	return filepath.Join(home, ".local", "share", "big-boi-home")
}

func runBootstrap(args []string) error {
	fs := flag.NewFlagSet("bootstrap", flag.ContinueOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "plugin data directory")
	upgrade := fs.Bool("upgrade", false, "upgrade Home Assistant package if already installed")
	withRingMQTT := fs.Bool("ring-mqtt", false, "also bootstrap ring-mqtt and mosquitto config")
	if err := fs.Parse(args); err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := ha.Bootstrap(ctx, *dataDir, *upgrade, os.Stdout); err != nil {
		return err
	}
	if *withRingMQTT {
		cfgStore := config.NewStore(*dataDir, "", "")
		cfg, _ := cfgStore.Reload(ctx)
		return ha.BootstrapRingMQTT(ctx, *dataDir, cfg.Runtime.RingMQTT, os.Stdout)
	}
	return nil
}

func runServe(args []string) error {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	host := fs.String("host", cmp.Or(strings.TrimSpace(os.Getenv("HOST")), "127.0.0.1"), "listen host")
	port := fs.String("port", cmp.Or(strings.TrimSpace(os.Getenv("PORT")), "18435"), "listen port")
	dataDir := fs.String("data-dir", defaultDataDir(), "plugin data directory")
	haURL := fs.String("ha-url", cmp.Or(strings.TrimSpace(os.Getenv("HA_URL")), "http://127.0.0.1:8123"), "Home Assistant base URL")
	fleetAPIURL := fs.String("fleet-api-url", cmp.Or(strings.TrimSpace(os.Getenv("FLEET_API_URL")), "http://127.0.0.1:7443"), "Fleet API base URL")
	if err := fs.Parse(args); err != nil {
		return err
	}

	if err := os.MkdirAll(*dataDir, 0o700); err != nil {
		return fmt.Errorf("create data dir: %w", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	cfgStore := config.NewStore(*dataDir, *fleetAPIURL, os.Getenv("FLEET_PLUGIN_CONFIG_PATH"))
	cfg, _ := cfgStore.Reload(ctx)

	managed := cfg.Runtime.IsManagedHA()
	if raw := strings.TrimSpace(os.Getenv("HA_MANAGED")); raw != "" {
		managed = strings.EqualFold(raw, "true") || raw == "1" || strings.EqualFold(raw, "yes")
	}

	haClient := ha.NewClient(*haURL, os.Getenv("HA_TOKEN"))
	broker := stream.NewBroker(cfgStore)
	wsClient := ha.NewWSClient(haClient, broker.HandleWSEvent, broker.HandleHealthChange)
	supervisor := ha.NewSupervisor(*dataDir, managed, os.Stdout)
	ringSup := ha.NewRingMQTTSupervisor(*dataDir, cfgStore, os.Stdout)
	mcpSrv := mcp.NewServer(haClient, wsClient, supervisor, cfgStore)

	statusFn := func(probeCtx context.Context) web.StatusSnapshot {
		pCtx, cancel := context.WithTimeout(probeCtx, 2*time.Second)
		defer cancel()
		ringSt := ringSup.Status()
		return web.StatusSnapshot{
			Plugin:          "big-boi-home",
			Version:         Version,
			HAURL:           haClient.BaseURL(),
			TokenConfigured: haClient.HasToken(),
			ConfigSource:    cfgStore.Source(),
			Probe:           haClient.ProbeUnauthenticated(pCtx),
			Supervisor:      supervisor.Status(),
			RingMQTT:        &ringSt,
			WebSocket:       wsClient.Status(),
			Config:          cfgStore.Current(),
		}
	}

	ringAuthURL := cmp.Or(strings.TrimSpace(os.Getenv("RING_AUTH_URL")), "http://127.0.0.1:55123")
	mux, err := buildMux(haClient.BaseURL(), ringAuthURL, cfgStore, mcpSrv, broker, statusFn, ringSup.NotifyConfigChanged)
	if err != nil {
		return err
	}

	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		supervisor.Run(ctx)
	}()
	go func() {
		defer wg.Done()
		ringSup.Run(ctx)
	}()
	go func() {
		defer wg.Done()
		wsClient.Run(ctx)
	}()

	addr := net.JoinHostPort(*host, *port)
	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		log.Printf("big-boi-home %s listening on http://%s (ha=%s, managed=%v)", Version, addr, haClient.BaseURL(), managed)
		if lErr := srv.ListenAndServe(); lErr != nil && !errors.Is(lErr, http.ErrServerClosed) {
			errCh <- lErr
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
	case lErr := <-errCh:
		stop()
		wg.Wait()
		return lErr
	}

	shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
	wg.Wait()
	return nil
}

func buildMux(
	haURL string,
	ringAuthURL string,
	cfgStore *config.Store,
	mcpSrv *mcp.Server,
	broker *stream.Broker,
	statusFn func(context.Context) web.StatusSnapshot,
	onReload func(),
) (http.Handler, error) {
	proxy, err := web.NewHAProxy(haURL, statusFn)
	if err != nil {
		return nil, err
	}
	ringProxy, err := web.NewRingAuthProxy(ringAuthURL, statusFn)
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(statusFn(r.Context()))
	})
	mux.Handle("/mcp", requireLoopbackHandler(mcpSrv.HTTPHandler()))
	mux.Handle("/events/stream", requireLoopbackHandler(broker))
	mux.HandleFunc("POST /internal/config-reload", requireLoopback(func(w http.ResponseWriter, r *http.Request) {
		cfg, rErr := cfgStore.Reload(r.Context())
		if rErr != nil {
			http.Error(w, rErr.Error(), http.StatusInternalServerError)
			return
		}
		if onReload != nil {
			onReload()
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":     true,
			"source": cfgStore.Source(),
			"config": cfg,
		})
	}))
	mux.HandleFunc("GET /_fleet", web.ServeStatusPage(statusFn))
	mux.HandleFunc("GET /_fleet/api/status", web.ServeStatusJSON(statusFn))
	mux.HandleFunc("GET /_fleet/ring-auth", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/_fleet/ring-auth/", http.StatusFound)
	})
	mux.Handle("/_fleet/ring-auth/", http.StripPrefix("/_fleet/ring-auth", ringProxy))
	mux.Handle("/", proxy)
	return mux, nil
}

func requireLoopback(next http.HandlerFunc) http.HandlerFunc {
	return requireLoopbackHandler(next).ServeHTTP
}

func requireLoopbackHandler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.TrimSpace(r.Header.Get("X-Forwarded-For")) != "" ||
			strings.TrimSpace(r.Header.Get("X-Fleet-Client-IP")) != "" {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		host, _, err := net.SplitHostPort(r.RemoteAddr)
		if err != nil {
			host = r.RemoteAddr
		}
		ip := net.ParseIP(strings.Trim(host, "[]"))
		if ip == nil || !ip.IsLoopback() {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func runDoctor(args []string) error {
	fs := flag.NewFlagSet("doctor", flag.ContinueOnError)
	pluginURL := fs.String("url", "http://127.0.0.1:18435", "plugin HTTP URL")
	haURL := fs.String("ha-url", cmp.Or(strings.TrimSpace(os.Getenv("HA_URL")), "http://127.0.0.1:8123"), "Home Assistant URL")
	dataDir := fs.String("data-dir", defaultDataDir(), "plugin data directory")
	if err := fs.Parse(args); err != nil {
		return err
	}

	failed := false
	check := func(name string, ok bool, detail string) {
		if ok {
			fmt.Printf("OK   %-22s %s\n", name, detail)
		} else {
			failed = true
			fmt.Printf("FAIL %-22s %s\n", name, detail)
		}
	}

	uvBin, uvErr := ha.ResolveUVBin()
	check("uv", uvErr == nil, cmp.Or(uvBin, fmt.Sprint(uvErr)))

	hassBin := ha.HassBinPath(*dataDir)
	_, hassErr := os.Stat(hassBin)
	check("ha-venv", hassErr == nil, cmp.Or(hassBin, "run `big-boi-home bootstrap`"))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	haClient := ha.NewClient(*haURL, os.Getenv("HA_TOKEN"))
	probe := haClient.ProbeUnauthenticated(ctx)
	check("ha-http", probe.Reachable, fmt.Sprintf("root=%d api=%d", probe.RootStatus, probe.APIStatus))

	resp, err := http.Get(strings.TrimRight(*pluginURL, "/") + "/healthz")
	if err != nil {
		check("plugin-healthz", false, err.Error())
	} else {
		var snap web.StatusSnapshot
		_ = json.NewDecoder(resp.Body).Decode(&snap)
		_ = resp.Body.Close()
		check("plugin-healthz", resp.StatusCode == http.StatusOK, fmt.Sprintf("http=%d token=%v ws=%v", resp.StatusCode, snap.TokenConfigured, snap.WebSocket.Connected))
		if snap.RingMQTT != nil && snap.RingMQTT.Enabled {
			ringOK := snap.RingMQTT.MQTTReachable && (snap.RingMQTT.State == "connected" || snap.RingMQTT.State == "needs_2fa")
			check("ring-mqtt", ringOK, fmt.Sprintf("state=%s mosquitto=%s mqtt=%v", snap.RingMQTT.State, snap.RingMQTT.MosquittoState, snap.RingMQTT.MQTTReachable))
		}
	}

	mcpReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(*pluginURL, "/")+"/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
	mcpReq.Header.Set("Content-Type", "application/json")
	mcpResp, mErr := http.DefaultClient.Do(mcpReq)
	if mErr != nil {
		check("mcp-tools", false, mErr.Error())
	} else {
		var payload struct {
			Result struct {
				Tools []any `json:"tools"`
			} `json:"result"`
		}
		_ = json.NewDecoder(mcpResp.Body).Decode(&payload)
		_ = mcpResp.Body.Close()
		check("mcp-tools", mcpResp.StatusCode == http.StatusOK && len(payload.Result.Tools) == 8, fmt.Sprintf("http=%d tools=%d", mcpResp.StatusCode, len(payload.Result.Tools)))
	}

	if failed {
		return errors.New("one or more doctor checks failed")
	}
	return nil
}
