package main

import (
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"log"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	nex "github.com/NextendoNetwork/nextendo-nex"
	"github.com/lxzan/gws"
)

// NexConfig holds configuration for the Nextendo NEX server.
type NexConfig struct {
	AccessKey      string
	NexVersion     int
	AuthAddr       string
	SecureAddr     string
	PublicHost     string
	SecurePort     int
	SecurePID      uint64
	SecurePassword string
	ServerName     string
	AccountURL     string
	CertFile       string
	KeyFile        string
	RTTPlainAddr   string
	RTTPlainHost   string
	RTTPlainPort   int
	LogRequests    bool
}

// NexFacadeServer combines the Nextendo NEX auth & secure endpoints with
// the BrainCloud facade HTTP API.
type NexFacadeServer struct {
	cfg            *NexConfig
	facade         *facade
	authEndpoint   *nex.Endpoint
	authServer     *nex.Server
	secureEndpoint *nex.Endpoint
	secureServer   *nex.Server
	matchmaking    *nex.Matchmaking
	startTime      time.Time
	mu             sync.Mutex
	running        bool
	authListener   net.Listener
	secureListener net.Listener
}

// NewNexFacadeServer builds and configures both the NEX auth server (which also
// serves the BrainCloud HTTP dispatcher on non-WebSocket requests via
// CustomHTTPHandler) and the NEX secure server (matchmaking, P2P NAT traversal,
// and rankings).
func NewNexFacadeServer(cfg *NexConfig, f *facade, httpHandler http.Handler) *NexFacadeServer {
	if cfg.AccessKey == "" {
		cfg.AccessKey = "3f8c5b2a"
	}
	if cfg.NexVersion == 0 {
		cfg.NexVersion = 40000
	}
	if cfg.SecurePID == 0 {
		cfg.SecurePID = 2
	}
	if cfg.SecurePassword == "" {
		cfg.SecurePassword = "nextendo-crypt-secure"
	}
	if cfg.ServerName == "" {
		cfg.ServerName = "Nextendo-Crypt"
	}
	if cfg.PublicHost == "" {
		cfg.PublicHost = "127.0.0.1"
	}
	if cfg.SecurePort == 0 {
		cfg.SecurePort = parsePort(cfg.SecureAddr, 60010)
	}

	authSettings := nex.NewSwitchSettings(cfg.AccessKey, cfg.NexVersion)
	authEndpoint := nex.NewEndpoint(authSettings)

	secureStationURL := nex.ParseStationURL(fmt.Sprintf("prudp:/address=%s;port=%d", cfg.PublicHost, cfg.SecurePort))

	authCfg := &nex.AuthConfig{
		Settings:         authSettings,
		SecurePID:        cfg.SecurePID,
		SecurePassword:   cfg.SecurePassword,
		SecureStationURL: secureStationURL,
		ServerName:       cfg.ServerName,
		SessionKeyLength: 32,
		ResolveUser: func(username string, extraData []byte) (uint64, []byte, bool) {
			pid := resolvePID(username, extraData)
			sourceKey := authSettings.DeriveKey([]byte(username), pid)

			displayName := username
			if claims, ok := parseJWTPayloadFromBytes(extraData); ok {
				if nick := extractUsernameFromClaims(claims); nick != "" {
					displayName = nick
				}
			}

			// Ensure facade knows this profile
			profileID := profileUUID("Nintendo", username)
			f.mu.Lock()
			if _, exists := f.profiles[profileID]; !exists {
				f.profiles[profileID] = &profile{
					ID:         profileID,
					Name:       displayName,
					ExternalID: username,
					Provider:   "Nintendo",
					LoginCount: 1,
				}
			}
			f.mu.Unlock()

			if cfg.LogRequests {
				log.Printf("[NEX Auth] resolved user=%q pid=%d name=%q", username, pid, displayName)
			}
			return pid, sourceKey, true
		},
	}

	authEndpoint.Register(nex.ProtocolTicketGranting, authCfg.Handler())

	authServer := nex.NewServer(authEndpoint)
	authServer.ClientIP = requestClientIP
	if cfg.RTTPlainAddr != "" && f != nil {
		f.rttPlainPort = cfg.RTTPlainPort
		if f.rttPlainPort == 0 {
			f.rttPlainPort = parsePort(cfg.RTTPlainAddr, 10802)
		}
		f.rttPlainHost = cfg.RTTPlainHost
	}
	if httpHandler != nil {
		authServer.CustomHTTPHandler = httpHandler.ServeHTTP
	}
	authServer.CustomTextMessage = func(socket *gws.Conn, payload []byte) {
		var req map[string]any
		if err := json.Unmarshal(payload, &req); err != nil {
			return
		}
		service, _ := req["service"].(string)
		operation, _ := req["operation"].(string)
		data, _ := req["data"].(map[string]any)
		if cfg.LogRequests {
			preview := string(payload)
			if len(preview) > 480 {
				preview = preview[:480] + "..."
			}
			log.Printf("[RTT WS] service=%s operation=%s payload=%s", service, operation, preview)
		}

		profileID := ""
		if data != nil {
			profileID = firstString(data, "profileId", "profileID", "pid")
		}
		if profileID == "" {
			f.mu.Lock()
			profileID = f.rttBySocket[socket]
			f.mu.Unlock()
		}

		if service == "rtt" {
			switch operation {
			case "CONNECT":
				sessionID := ""
				if data != nil {
					sessionID = firstString(data, "sessionId")
				}
				if profileID != "" {
					f.adoptRTTProfile(profileID, sessionID)
				}
				if profileID == "" {
					if data != nil {
						profileID = firstString(data, "sessionId", "appId")
					}
				}
				if profileID == "" {
					profileID = "rtt-" + randomHex(8)
				}
				cxID := f.rttCxIDFor(profileID)
				resp := map[string]any{
					"service":   "rtt",
					"operation": "CONNECT",
					"data": map[string]any{
						"cxId":             cxID,
						"heartbeatSeconds": 30,
					},
				}
				b, _ := json.Marshal(resp)
				_ = socket.WriteMessage(gws.OpcodeText, b)
				f.registerRTTSocket(profileID, cxID, socket)
			case "HEARTBEAT":
				f.touchProfile(profileID)
				resp := map[string]any{
					"service":   "rtt",
					"operation": "HEARTBEAT",
					"data":      map[string]any{},
				}
				b, _ := json.Marshal(resp)
				_ = socket.WriteMessage(gws.OpcodeText, b)
			default:
				resp := map[string]any{
					"service":   service,
					"operation": operation,
					"data":      map[string]any{"status": "ok"},
				}
				b, _ := json.Marshal(resp)
				_ = socket.WriteMessage(gws.OpcodeText, b)
			}
			return
		}

		f.touchProfile(profileID)
	}
	authServer.CustomCloseMessage = func(socket *gws.Conn, err error) {
		if cfg.LogRequests {
			if closeErr, ok := err.(*gws.CloseError); ok {
				log.Printf("[RTT] websocket closed code=%d reason=%q err=%v", closeErr.Code, closeErr.Reason, err)
			} else {
				log.Printf("[RTT] websocket closed remote=%s err=%v", socket.RemoteAddr(), err)
			}
		}
		f.unregisterRTTSocket(socket)
	}

	secureSettings := nex.NewSwitchSettings(cfg.AccessKey, cfg.NexVersion)
	secureEndpoint := nex.NewEndpoint(secureSettings)
	secureEndpoint.SetSecureAccount(cfg.SecurePassword, cfg.SecurePID)

	matchmaking := nex.NewMatchmaking()
	secureEndpoint.OnDisconnect = func(c *nex.Connection) {
		matchmaking.RemovePlayer(c.PID)
	}
	secureEndpoint.Register(nex.ProtocolSecureConnection, nex.SecureConnectionHandler())
	secureEndpoint.Register(nex.ProtocolMatchMaking, matchmaking.MatchMakingHandler())
	secureEndpoint.Register(nex.ProtocolMatchmakeExtension, matchmaking.ExtensionHandler())
	secureEndpoint.Register(nex.ProtocolMatchMakingExt, matchmaking.MatchMakingExtHandler())
	secureEndpoint.Register(nex.ProtocolMessageDelivery, matchmaking.MessageDeliveryHandler())
	secureEndpoint.Register(nex.ProtocolNATTraversal, nex.NATTraversalHandler())
	secureEndpoint.Register(nex.ProtocolUtility, nex.UtilityHandler())
	secureEndpoint.Register(nex.ProtocolRanking, nex.RankingHandler())

	secureServer := nex.NewServer(secureEndpoint)
	secureServer.ClientIP = requestClientIP

	return &NexFacadeServer{
		cfg:            cfg,
		facade:         f,
		authEndpoint:   authEndpoint,
		authServer:     authServer,
		secureEndpoint: secureEndpoint,
		secureServer:   secureServer,
		matchmaking:    matchmaking,
		startTime:      time.Now(),
	}
}

// Start launches both the NEX secure server (background) and auth server.
func (s *NexFacadeServer) Start() error {
	s.mu.Lock()
	if s.running {
		s.mu.Unlock()
		return fmt.Errorf("server already running")
	}
	s.running = true
	s.mu.Unlock()

	useTLS := s.cfg.CertFile != "" && s.cfg.KeyFile != ""

	// Start NEX secure server
	go func() {
		log.Printf("[NEX Secure] listening on %s (TLS=%v)", s.cfg.SecureAddr, useTLS)
		securePort := parsePort(s.cfg.SecureAddr, 60010)
		var err error
		if useTLS {
			err = s.secureServer.ListenSecure(securePort, s.cfg.CertFile, s.cfg.KeyFile)
		} else {
			err = s.secureServer.ListenInsecure(securePort)
		}
		if err != nil && s.isRunning() {
			log.Printf("[NEX Secure] server error: %v", err)
		}
	}()

	if s.cfg.RTTPlainAddr != "" {
		plainSrv := &http.Server{
			Addr:              s.cfg.RTTPlainAddr,
			Handler:           s.authServer.Handler(),
			ReadHeaderTimeout: 15 * time.Second,
			IdleTimeout:       90 * time.Second,
		}
		go func() {
			log.Printf("[RTT Plain] listening on %s (TLS=false)", s.cfg.RTTPlainAddr)
			if err := plainSrv.ListenAndServe(); err != nil && s.isRunning() {
				log.Printf("[RTT Plain] server error: %v", err)
			}
		}()
	}

	// Start NEX Auth server (also hosts BrainCloud HTTP dispatcher on non-WS requests)
	log.Printf("[NEX Auth + BrainCloud] listening on %s (TLS=%v)", s.cfg.AuthAddr, useTLS)

	srv := &http.Server{
		Addr:              s.cfg.AuthAddr,
		Handler:           s.authServer.Handler(),
		ReadHeaderTimeout: 15 * time.Second,
		IdleTimeout:       90 * time.Second,
		TLSNextProto:      make(map[string]func(*http.Server, *tls.Conn, http.Handler)),
	}

	if useTLS {
		tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12}
		if s.cfg.LogRequests {
			tlsConfig.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
				log.Printf("[TLS] client remote=%s serverName=%q", hello.Conn.RemoteAddr(), hello.ServerName)
				return nil, nil
			}
		}
		srv.TLSConfig = tlsConfig
		return srv.ListenAndServeTLS(s.cfg.CertFile, s.cfg.KeyFile)
	}

	return srv.ListenAndServe()
}

func (s *NexFacadeServer) isRunning() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.running
}

// Stats returns a monitoring snapshot for the Nextendo dashboard and health checks.
func (s *NexFacadeServer) Stats() map[string]any {
	gatherings := s.matchmaking.Snapshot()
	secureConns := s.secureEndpoint.SnapshotConnections()
	authConns := s.authEndpoint.SnapshotConnections()

	s.facade.mu.Lock()
	lobbyCount := len(s.facade.lobbies)
	sessionCount := len(s.facade.sessions)
	profileCount := len(s.facade.profiles)
	lobbies := make([]*lobby, 0, lobbyCount)
	for _, l := range s.facade.lobbies {
		lobbies = append(lobbies, cloneLobby(l))
	}
	s.facade.mu.Unlock()

	return map[string]any{
		"server":                 s.cfg.ServerName,
		"game_id":                s.facade.gameID,
		"status":                 "ok",
		"uptime_seconds":         time.Since(s.startTime).Seconds(),
		"nex_auth_connections":   len(authConns),
		"nex_secure_connections": len(secureConns),
		"gatherings":             gatherings,
		"gathering_count":        len(gatherings),
		"lobbies":                lobbies,
		"lobby_count":            lobbyCount,
		"sessions_count":         sessionCount,
		"profiles_count":         profileCount,
	}
}

func resolvePID(username string, extraData []byte) uint64 {
	if n, err := strconv.ParseUint(username, 10, 64); err == nil && n > 0 {
		return n
	}
	if claims, ok := parseJWTPayloadFromBytes(extraData); ok {
		if sub, ok := claims["sub"].(string); ok {
			if n, err := strconv.ParseUint(sub, 10, 64); err == nil && n > 0 {
				return n
			}
			if n, err := strconv.ParseUint(strings.TrimPrefix(sub, "0x"), 16, 64); err == nil && n > 0 {
				return n
			}
		}
	}
	h := fnv.New32a()
	h.Write([]byte(username))
	return uint64(1800000000) | uint64(h.Sum32()&0x0FFFFFFF)
}

func parsePort(addr string, fallback int) int {
	if addr == "" {
		return fallback
	}
	if strings.Contains(addr, ":") {
		_, p, err := net.SplitHostPort(addr)
		if err == nil {
			if n, err := strconv.Atoi(p); err == nil && n > 0 {
				return n
			}
		}
	}
	trimmed := strings.TrimPrefix(addr, ":")
	if n, err := strconv.Atoi(trimmed); err == nil && n > 0 {
		return n
	}
	return fallback
}

func parseJWTPayloadFromBytes(data []byte) (map[string]any, bool) {
	if len(data) == 0 {
		return nil, false
	}
	return parseJWTPayload(string(data))
}

func parseJWTPayload(raw string) (map[string]any, bool) {
	if raw == "" {
		return nil, false
	}
	raw = strings.TrimPrefix(raw, "Bearer ")
	raw = strings.TrimSpace(raw)

	idx := strings.Index(raw, "eyJ")
	if idx < 0 {
		return nil, false
	}
	raw = raw[idx:]

	parts := strings.Split(raw, ".")
	if len(parts) < 2 {
		return nil, false
	}

	seg := parts[1]
	end := 0
	for end < len(seg) && (seg[end] == '-' || seg[end] == '_' ||
		(seg[end] >= 'a' && seg[end] <= 'z') ||
		(seg[end] >= 'A' && seg[end] <= 'Z') ||
		(seg[end] >= '0' && seg[end] <= '9')) {
		end++
	}
	seg = seg[:end]
	if len(seg) == 0 {
		return nil, false
	}

	decoded, err := base64.RawURLEncoding.DecodeString(seg)
	if err != nil {
		if m := len(seg) % 4; m != 0 {
			seg += strings.Repeat("=", 4-m)
		}
		decoded, err = base64.URLEncoding.DecodeString(seg)
		if err != nil {
			return nil, false
		}
	}

	var claims map[string]any
	if err := json.Unmarshal(decoded, &claims); err != nil {
		return nil, false
	}
	return claims, true
}

func extractUsernameFromClaims(claims map[string]any) string {
	for _, key := range []string{"username", "nickname", "screen_name", "name"} {
		if val, ok := claims[key].(string); ok && val != "" {
			return val
		}
	}
	return ""
}
