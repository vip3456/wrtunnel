// Command wrtunnel is a WebRTC-based NAT traversal tool: peers behind
// NAT join a password-protected community through a signaling server,
// reach each other directly via ICE (STUN/TURN) and fall back to a
// relay bridged by the server when direct connectivity is not possible.
//
// Usage:
//
//	wrtunnel server   start the signaling + relay server (with web console)
//	wrtunnel client   join a community and expose local TCP services
//	wrtunnel tcp      join a community and forward a local port to a peer
//	wrtunnel version  print the version
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"wrtunnel/internal/panel"
	"wrtunnel/internal/signal"
	"wrtunnel/internal/tunnel"
	"wrtunnel/internal/wire"
)

// Version is injected via -ldflags at build time.
var Version = "dev"

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	switch os.Args[1] {
	case "server":
		runServer(os.Args[2:])
	case "client":
		runClient(os.Args[2:], false)
	case "tcp":
		runClient(os.Args[2:], true)
	case "version":
		fmt.Println("wrtunnel " + Version)
	default:
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `wrtunnel - WebRTC NAT traversal with P2P direct and relay fallback

Usage:
  wrtunnel server [flags]   start signaling + relay server with web console
  wrtunnel client [flags]   join a community, expose local services
  wrtunnel tcp [flags]      join a community, forward a local port
  wrtunnel version          print version

Clients read their connection settings from flags, the WRTUNNEL_SERVER /
WRTUNNEL_COMMUNITY / WRTUNNEL_PASSWORD environment variables or a JSON
config file (--config path.json). Communities are auto-created on first
join by default. Short forward syntax "--forward 9000:8080" discovers the
peer exposing the service automatically.

Run "wrtunnel <command> --help" for command specific flags.`)
}

// stringList is a repeatable string flag.
type stringList []string

func (s *stringList) String() string { return strings.Join(*s, ",") }

func (s *stringList) Set(v string) error {
	*s = append(*s, v)
	return nil
}

func runServer(args []string) {
	fs := flag.NewFlagSet("server", flag.ExitOnError)
	listen := fs.String("listen", ":8898", "listen address for signaling + management API")
	consoleListen := fs.String("console-listen", "127.0.0.1:8899", "listen address for the web console (empty disables)")
	token := fs.String("token", "", "console access token (auto-generated if empty and console on loopback)")
	apiPassword := fs.String("api-password", "", "password for the management API (empty disables auth)")
	configPath := fs.String("config", "", "path to the JSON config file")
	verbose := fs.Bool("verbose", false, "enable debug logging (ICE candidates, state changes, relay signaling)")
	var publicIPs stringList
	fs.Var(&publicIPs, "public-ip", "public address advertised in relay ICE candidates when the server sits behind NAT (repeatable)")
	relayUDPPort := fs.Int("relay-udp-port", 0, "fixed UDP port for relay traffic (0 = OS-assigned; pin it to simplify firewall rules)")
	heartbeat := fs.Duration("heartbeat", 10*time.Second, "client heartbeat interval")
	p2pTimeout := fs.Duration("p2p-timeout", 15*time.Second, "time to wait for direct P2P before relaying")
	relayTimeout := fs.Duration("relay-timeout", 30*time.Second, "time to wait for a relay bridge")
	var ice stringList
	fs.Var(&ice, "ice", "ICE server (stun:host:port or user:pass@turn:host:port), repeatable; empty uses the built-in STUN list (server relay connections use only what is set here)")
	fs.Parse(args)

	if *verbose {
		slog.SetLogLoggerLevel(slog.LevelDebug)
	}

	cfg := signal.Config{
		Listen:        *listen,
		ConsoleListen: *consoleListen,
		APIPassword:   *apiPassword,
		Token:         *token,
		PublicIPs:     publicIPs,
		RelayUDPPort:  *relayUDPPort,
		Heartbeat:     signal.Duration(*heartbeat),
		P2PTimeout:    signal.Duration(*p2pTimeout),
		RelayTimeout:  signal.Duration(*relayTimeout),
		ICEServers:    ice,
	}
	cfg, err := signal.LoadConfig(*configPath, cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "loading config:", err)
		os.Exit(1)
	}
	if cfg.Token == "" && isLoopback(cfg.ConsoleListen) {
		cfg.Token = wire.RandomID(16)
		if *configPath != "" {
			fmt.Fprintf(os.Stderr, "console token (also saved in %s): %s\n", *configPath, cfg.Token)
		} else {
			fmt.Fprintf(os.Stderr, "console token: %s\n", cfg.Token)
		}
	}

	srv := signal.New(cfg, Version)
	srv.SetConfigPath(*configPath)
	if err := srv.Open(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, "server:", err)
		os.Exit(1)
	}
	select {}
}

func runClient(args []string, visitor bool) {
	fs := flag.NewFlagSet(visitorStr(visitor), flag.ExitOnError)
	server := fs.String("server", envOr("WRTUNNEL_SERVER", ""), "signaling server URL, e.g. ws://host:8898/ws")
	community := fs.String("community", envOr("WRTUNNEL_COMMUNITY", ""), "community id")
	password := fs.String("password", envOr("WRTUNNEL_PASSWORD", ""), "community password")
	key := fs.String("key", "", "end-to-end key (default: the community password)")
	configPath := fs.String("config", envOr("WRTUNNEL_CONFIG", ""), "client config JSON file providing server/community/password and defaults")
	exposes := new(stringList)
	fs.Var(exposes, "expose", "local TCP address to expose, e.g. 127.0.0.1:8080 (repeatable)")
	exposesUDP := new(stringList)
	fs.Var(exposesUDP, "expose-udp", "local UDP address to expose, e.g. 127.0.0.1:53 (repeatable)")
	forwards := new(stringList)
	fs.Var(forwards, "forward", "TCP forward spec: localPort:servicePort (auto peer) or localAddr:peerID:servicePort (repeatable)")
	forwardsUDP := new(stringList)
	fs.Var(forwardsUDP, "forward-udp", "UDP forward spec: localPort:servicePort (auto peer) or localAddr:peerID:servicePort (repeatable)")
	forceRelay := fs.Bool("force-relay", false, "skip P2P and always relay through the server")
	autoCreate := fs.Bool("auto-create", true, "create the community on the server if it does not exist (disable with --auto-create=false)")
	p2pTimeout := fs.Duration("p2p-timeout", 15*time.Second, "time to wait for direct P2P before relaying")
	relayWait := fs.Duration("relay-wait", 30*time.Second, "overall wait for a working link")
	var ice stringList
	fs.Var(&ice, "ice", "ICE server (stun:host:port or user:pass@turn:host:port), repeatable; 'none' disables STUN entirely, empty uses the built-in STUN list")
	quiet := fs.Bool("quiet", false, "only print errors")
	verbose := fs.Bool("verbose", false, "enable debug logging (ICE candidates, state changes, relay signaling)")
	webListen := fs.String("web-listen", "", "local web panel listen address, e.g. 127.0.0.1:9100 (loopback only, empty disables)")
	fs.Parse(args)

	// Client config file: JSON with camelCase keys, filling anything the
	// flags did not set explicitly. Flags (and env vars via their
	// defaults) still win over the file.
	type clientConfigFile struct {
		Server      string   `json:"server"`
		Community   string   `json:"community"`
		Password    string   `json:"password"`
		Exposes     []string `json:"exposes"`
		ExposesUDP  []string `json:"exposesUdp"`
		Forwards    []string `json:"forwards"`
		ForwardsUDP []string `json:"forwardsUdp"`
		ICE         []string `json:"ice"`
		ForceRelay  bool     `json:"forceRelay"`
	}
	var fileCfg clientConfigFile
	if *configPath != "" {
		b, err := os.ReadFile(*configPath)
		if err != nil {
			fmt.Fprintln(os.Stderr, "reading config:", err)
			os.Exit(1)
		}
		b = bytes.TrimPrefix(b, []byte{0xEF, 0xBB, 0xBF}) // tolerate a UTF-8 BOM
		if err := json.Unmarshal(b, &fileCfg); err != nil {
			fmt.Fprintln(os.Stderr, "parsing config", *configPath, ":", err)
			os.Exit(1)
		}
	}
	if *server == "" {
		*server = fileCfg.Server
	}
	if *community == "" {
		*community = fileCfg.Community
	}
	if *password == "" {
		*password = fileCfg.Password
	}
	if len(*exposes) == 0 {
		*exposes = fileCfg.Exposes
	}
	if len(*exposesUDP) == 0 {
		*exposesUDP = fileCfg.ExposesUDP
	}
	if len(*forwards) == 0 {
		*forwards = fileCfg.Forwards
	}
	if len(*forwardsUDP) == 0 {
		*forwardsUDP = fileCfg.ForwardsUDP
	}
	if len(ice) == 0 {
		ice = fileCfg.ICE
	}
	if !*forceRelay {
		*forceRelay = fileCfg.ForceRelay
	}

	if !visitor && len(*exposes) == 0 && len(*exposesUDP) == 0 {
		fmt.Fprintln(os.Stderr, "at least one --expose (or --expose-udp) is required")
		os.Exit(2)
	}
	if visitor && len(*forwards) == 0 && len(*forwardsUDP) == 0 {
		fmt.Fprintln(os.Stderr, "at least one --forward (or --forward-udp) is required")
		os.Exit(2)
	}
	if *server == "" || *community == "" || *password == "" {
		fmt.Fprintln(os.Stderr, "--server, --community and --password are required (flags, WRTUNNEL_* env vars or a --config file)")
		os.Exit(2)
	}

	events := newEventRing(200)
	logf := func(f string, args ...any) {}
	dbgf := func(f string, args ...any) {}
	if !*quiet {
		logf = func(f string, args ...any) {
			line := fmt.Sprintf("[%s] "+f, append([]any{time.Now().Format("15:04:05")}, args...)...)
			events.add(line)
			fmt.Fprintln(os.Stderr, line)
		}
		if *verbose {
			dbgf = func(f string, args ...any) {
				fmt.Fprintf(os.Stderr, "[%s DBG] "+f+"\n", append([]any{time.Now().Format("15:04:05")}, args...)...)
			}
		}
	}
	cfg := &tunnel.Config{
		Server:     *server,
		Community:  *community,
		Password:   *password,
		Key:        *key,
		Exposes:    *exposes,
		ExposesUDP: *exposesUDP,
		ICE:        ice,
		ForceRelay: *forceRelay,
		P2PTimeout: *p2pTimeout,
		RelayWait:  *relayWait,
		Logf:       logf,
		Debugf:     dbgf,
		AutoCreate: *autoCreate,
	}
	if !visitor {
		for _, e := range *exposes {
			fmt.Fprintf(os.Stderr, "exposing %s on community %s\n", e, *community)
		}
		for _, e := range *exposesUDP {
			fmt.Fprintf(os.Stderr, "exposing %s (udp) on community %s\n", e, *community)
		}
	}

	t, err := tunnel.New(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "client:", err)
		os.Exit(1)
	}
	fmt.Fprintf(os.Stderr, "client id: %s\n", t.Me())

	if *webListen != "" {
		if err := startWebPanel(*webListen, t, events); err != nil {
			fmt.Fprintln(os.Stderr, "web panel:", err)
			os.Exit(2)
		}
	}

	ctx, stop := context.WithCancel(context.Background())
	defer stop()

	for _, spec := range *forwards {
		fwd := parseForwardSpec(spec)
		go func(spec tunnel.ForwardSpec) {
			if err := t.ServeListener(ctx, spec); err != nil {
				fmt.Fprintf(os.Stderr, "forward %s: %v\n", spec.Listen, err)
			}
		}(fwd)
		fmt.Fprintf(os.Stderr, "forwarding %s -> %s service %d\n", fwd.Listen, fwd.Peer, fwd.Service)
	}
	for _, spec := range *forwardsUDP {
		fwd := parseForwardSpec(spec)
		go func(spec tunnel.ForwardSpec) {
			if err := t.ServeUDPForward(ctx, spec); err != nil {
				fmt.Fprintf(os.Stderr, "udp forward %s: %v\n", spec.Listen, err)
			}
		}(fwd)
		fmt.Fprintf(os.Stderr, "udp forwarding %s -> %s service %d\n", fwd.Listen, fwd.Peer, fwd.Service)
	}

	if err := t.Open(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "tunnel:", err)
		os.Exit(1)
	}
}

// parseForwardSpec accepts two forms (shared by TCP and UDP forwards):
//
//	localPort:servicePort        (peer auto-discovered)
//	localAddr:peerID:servicePort (explicit peer)
//
// localAddr itself may contain a colon (IPv6), so it is split from the right.
func parseForwardSpec(spec string) tunnel.ForwardSpec {
	parts := strings.Split(spec, ":")
	switch len(parts) {
	case 2: // shorthand
		local, err1 := strconv.Atoi(parts[0])
		service, err2 := strconv.Atoi(parts[1])
		if err1 != nil || err2 != nil || local < 1 || local > 65535 || service < 1 || service > 65535 {
			fmt.Fprintf(os.Stderr, "invalid forward spec %q (want localPort:servicePort or localAddr:peerID:servicePort)\n", spec)
			os.Exit(2)
		}
		return tunnel.ForwardSpec{Listen: fmt.Sprintf("127.0.0.1:%d", local), Peer: "auto", Service: uint16(service)}
	default: // legacy: listenAddr:peerID:servicePort
		if len(parts) < 3 {
			fmt.Fprintf(os.Stderr, "invalid forward spec %q (want localPort:servicePort or localAddr:peerID:servicePort)\n", spec)
			os.Exit(2)
		}
		service, err := strconv.Atoi(parts[len(parts)-1])
		if err != nil || service < 1 || service > 65535 {
			fmt.Fprintf(os.Stderr, "invalid service port in %q\n", spec)
			os.Exit(2)
		}
		listen := strings.Join(parts[:len(parts)-2], ":")
		if !strings.Contains(listen, ":") {
			// "port:peer:service"? treat first numeric segment as port
			if p, err := strconv.Atoi(listen); err == nil {
				listen = fmt.Sprintf("127.0.0.1:%d", p)
			}
		}
		return tunnel.ForwardSpec{
			Listen:  listen,
			Peer:    parts[len(parts)-2],
			Service: uint16(service),
		}
	}
}

func visitorStr(visitor bool) string {
	if visitor {
		return "tcp"
	}
	return "client"
}

// eventRing keeps the last n log lines for the local web panel.
type eventRing struct {
	mu    sync.Mutex
	lines []string
	max   int
}

func newEventRing(n int) *eventRing { return &eventRing{max: n} }

func (e *eventRing) add(line string) {
	e.mu.Lock()
	e.lines = append(e.lines, line)
	if len(e.lines) > e.max {
		e.lines = append([]string(nil), e.lines[len(e.lines)-e.max:]...)
	}
	e.mu.Unlock()
}

func (e *eventRing) tail() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.lines...)
}

// startWebPanel serves the read-only client panel on addr (loopback only).
func startWebPanel(addr string, t *tunnel.Tunnel, events *eventRing) error {
	host, _, err := splitHostPort(addr)
	if err != nil {
		return fmt.Errorf("invalid --web-listen %q: %w", addr, err)
	}
	if host != "127.0.0.1" && host != "localhost" && host != "::1" {
		return fmt.Errorf("--web-listen must bind to a loopback address (127.0.0.1, localhost or ::1)")
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	go func() {
		_ = http.Serve(ln, panel.New(t.Snapshot, events.tail))
	}()
	fmt.Fprintf(os.Stderr, "web panel: http://%s/ (read-only, loopback only)\n", ln.Addr().String())
	return nil
}

func isLoopback(addr string) bool {
	host, _, err := splitHostPort(addr)
	if err != nil {
		return false
	}
	// an empty host means listening on all interfaces (e.g. ":8899"),
	// which is not loopback: requiring an explicit token there avoids
	// silently treating a public bind as a trusted one
	return host == "127.0.0.1" || host == "localhost" || host == "::1"
}

// envOr returns the WRTUNNEL_* environment variable value, or fallback
// when it is empty.
func envOr(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}

func splitHostPort(addr string) (string, string, error) {
	i := strings.LastIndex(addr, ":")
	if i < 0 {
		return "", "", fmt.Errorf("missing port")
	}
	return addr[:i], addr[i+1:], nil
}
