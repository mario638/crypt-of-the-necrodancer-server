package main

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lxzan/gws"
)

const (
	maxBodyBytes       = 8 << 20
	sessionTTL         = 24 * time.Hour
	defaultGameID      = "14536"
	defaultPlayerName  = "Player"
	defaultLobbyType   = "Default"
	defaultMaxPlayers  = 4
	maxLobbyPlayers    = 8
	defaultLobbyRating = 0
)

type dispatcherRequest struct {
	PacketID  int              `json:"packetId"`
	SessionID string           `json:"sessionId"`
	GameID    string           `json:"gameId"`
	Messages  []requestMessage `json:"messages"`
}

type requestMessage struct {
	Service   string          `json:"service"`
	Operation string          `json:"operation"`
	Data      json.RawMessage `json:"data"`
}

type dispatcherResponse struct {
	PacketID  int               `json:"packetId"`
	Responses []messageResponse `json:"responses"`
}

type messageResponse struct {
	Status        int    `json:"status"`
	Data          any    `json:"data,omitempty"`
	ReasonCode    int    `json:"reason_code,omitempty"`
	StatusMessage string `json:"status_message,omitempty"`
	Severity      string `json:"severity,omitempty"`
}

type profile struct {
	ID         string
	Name       string
	ExternalID string
	Provider   string
	LoginCount int
}

type session struct {
	ID        string
	ProfileID string
	Provider  string
	ExpiresAt time.Time
}

type persistedState struct {
	Profiles map[string]*profile `json:"profiles"`
	Sessions map[string]*session `json:"sessions"`
}

type lobby struct {
	ID         string         `json:"id"`
	OwnerID    string         `json:"ownerId"`
	OwnerName  string         `json:"ownerName"`
	Name       string         `json:"name"`
	Type       string         `json:"lobbyType"`
	Rating     int            `json:"rating"`
	MaxPlayers int            `json:"maxPlayers"`
	Players    []string       `json:"players"`
	Data       map[string]any `json:"data"`
	Open       bool           `json:"isOpen"`
	HostIP     string         `json:"hostIp,omitempty"`
	CreatedAt  int64          `json:"createdAt"`
}

type facade struct {
	mu             sync.Mutex
	sessions       map[string]*session
	profiles       map[string]*profile
	lobbies        map[string]*lobby
	customEntities map[string]map[string]map[string]any
	gameID         string
	defaultPlayer  string
	stateFile      string
	publicHost     string
	publicPort     int
	rttPlainPort   int
	rttPlainHost   string
	useTLS         bool
	logRequests    bool
	logResponses   bool
	nexServer      *NexFacadeServer
	relay          *RelayServer
	relayPort      int
	relayHost      string
	relayIP        string
	rttSockets     map[string]*gws.Conn
	rttBySocket    map[*gws.Conn]string
	rttCx          map[string]string
	lobbyAliases   map[string]string
	seen           map[string]time.Time
	readySent      map[string]bool
	// Track which lobbies each profile has joined (for cleanup on RTT disconnect)
	profileLobbies map[string]map[string]bool // profileID -> lobbyID -> true
}

func newFacade(gameID, defaultPlayer string, logRequests bool) *facade {
	return &facade{
		sessions:       make(map[string]*session),
		profiles:       make(map[string]*profile),
		lobbies:        make(map[string]*lobby),
		customEntities: make(map[string]map[string]map[string]any),
		gameID:         gameID,
		defaultPlayer:  defaultPlayer,
		publicHost:     "api.braincloudservers.com",
		publicPort:     443,
		useTLS:         true,
		logRequests:    logRequests,
		rttSockets:     make(map[string]*gws.Conn),
		rttBySocket:    make(map[*gws.Conn]string),
		rttCx:          make(map[string]string),
		lobbyAliases:   make(map[string]string),
		seen:           make(map[string]time.Time),
		readySent:      make(map[string]bool),
		profileLobbies: make(map[string]map[string]bool),
	}
}

// persistLocked writes the session/profile tables to disk. Callers must hold
// f.mu. The game keeps its BrainCloud session id in memory across facade
// restarts, so without this a restarted facade treats every client as a
// "Recovered" anonymous session and can no longer tell Nintendo from Windows.
func (f *facade) persistLocked() {
	if f.stateFile == "" {
		return
	}
	if f.profiles == nil || f.sessions == nil {
		return
	}
	data, err := json.MarshalIndent(persistedState{Profiles: f.profiles, Sessions: f.sessions}, "", "  ")
	if err != nil {
		log.Printf("[State] marshal failed: %v", err)
		return
	}
	tmp := f.stateFile + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		log.Printf("[State] write %s failed: %v", tmp, err)
		return
	}
	if err := os.Rename(tmp, f.stateFile); err != nil {
		log.Printf("[State] rename %s failed: %v", f.stateFile, err)
	}
}

func (f *facade) persist() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.persistLocked()
}

func (f *facade) loadState(path string) {
	f.stateFile = path
	if path == "" {
		return
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			log.Printf("[State] no existing state at %s (will create on first login)", path)
		} else {
			log.Printf("[State] read %s failed: %v", path, err)
		}
		return
	}
	var state persistedState
	if err := json.Unmarshal(data, &state); err != nil {
		log.Printf("[State] parse %s failed: %v", path, err)
		return
	}
	now := time.Now()
	f.mu.Lock()
	defer f.mu.Unlock()
	for id, p := range state.Profiles {
		if p != nil {
			f.profiles[id] = p
		}
	}
	for id, s := range state.Sessions {
		if s == nil || now.After(s.ExpiresAt) {
			continue
		}
		f.sessions[id] = s
	}
	log.Printf("[State] loaded %d profiles, %d sessions from %s", len(f.profiles), len(f.sessions), path)
}

func requestClientIP(r *http.Request) string {
	remote, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil || remote == "" {
		remote = r.RemoteAddr
	}
	ip := net.ParseIP(remote)
	if ip == nil || !ip.IsLoopback() {
		return remote
	}
	if xr := strings.TrimSpace(r.Header.Get("X-Real-IP")); xr != "" && net.ParseIP(xr) != nil {
		return xr
	}
	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		for _, part := range strings.Split(xff, ",") {
			part = strings.TrimSpace(part)
			if net.ParseIP(part) != nil {
				return part
			}
		}
	}
	return remote
}

func (f *facade) handleDispatcher(w http.ResponseWriter, r *http.Request) {
	if f.logRequests {
		log.Printf("dispatcher request remote=%s method=%s host=%s path=%s", requestClientIP(r), r.Method, r.Host, r.URL.RequestURI())
	}

	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, maxBodyBytes))
	if err != nil {
		http.Error(w, "failed to read request", http.StatusBadRequest)
		return
	}
	defer r.Body.Close()

	var req dispatcherRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{
			"packetId":       0,
			"reason_code":    40000,
			"status":         400,
			"status_message": "Malformed JSON request",
			"severity":       "ERROR",
		})
		return
	}

	if req.GameID != "" && f.gameID != "" && req.GameID != f.gameID {
		writeJSON(w, http.StatusOK, dispatcherResponse{
			PacketID: req.PacketID,
			Responses: []messageResponse{{
				Status:        403,
				ReasonCode:    40316,
				StatusMessage: "Invalid game ID in authentication request",
				Severity:      "ERROR",
			}},
		})
		return
	}

	userAgent := r.UserAgent()

	if f.logRequests {
		log.Printf("dispatcher packet=%d session=%s gameId=%s ua=%q messages=%d", req.PacketID, req.SessionID, req.GameID, userAgent, len(req.Messages))
		for _, msg := range req.Messages {
			log.Printf("message service=%s operation=%s data=%s", msg.Service, msg.Operation, redactData(msg.Data))
		}
	}

	sessionID := req.SessionID
	if sessionID == "" {
		sessionID = f.findSessionID()
	}

	clientIP := requestClientIP(r)

	responses := make([]messageResponse, 0, len(req.Messages))
	for _, msg := range req.Messages {
		response, newSessionID := f.handleMessage(sessionID, msg, clientIP, userAgent)
		if newSessionID != "" {
			sessionID = newSessionID
		}
		responses = append(responses, response)
	}

	if f.logResponses {
		for i, response := range responses {
			label := ""
			if i < len(req.Messages) {
				label = req.Messages[i].Service + "/" + req.Messages[i].Operation
			}
			data, _ := json.Marshal(response.Data)
			if len(data) > 12000 {
				data = append(data[:12000], []byte("...<truncated>")...)
			}
			log.Printf("response[%s] status=%d data=%s", label, response.Status, data)
		}
	}

	writeJSON(w, http.StatusOK, dispatcherResponse{
		PacketID:  req.PacketID,
		Responses: responses,
	})
}

func (f *facade) handleMessage(sessionID string, msg requestMessage, clientIP, userAgent string) (messageResponse, string) {
	service := strings.TrimSpace(msg.Service)
	operation := strings.ToUpper(strings.TrimSpace(msg.Operation))
	data := decodeObject(msg.Data)

	switch service {
	case "authenticationV2", "authentication":
		return f.handleAuthentication(operation, data)
	case "globalApp":
		switch operation {
		case "READ_PROPERTIES", "GET_PROPERTIES", "READ_PROPERTIES_BY_KEYS":
			return ok(f.properties()), ""
		default:
			return ok(map[string]any{}), ""
		}
	case "playerState":
		switch operation {
		case "UPDATE_NAME":
			name := firstString(data, "playerName")
			if name != "" {
				f.mu.Lock()
				if s := f.sessions[sessionID]; s != nil {
					if p := f.profiles[s.ProfileID]; p != nil {
						p.Name = name
					}
				}
				f.mu.Unlock()
			}
			return ok(map[string]any{"playerName": name}), ""
		case "UPDATE_SUMMARY", "GET_USER_STATUS", "READ_USER_STATUS":
			return ok(map[string]any{"status": "ONLINE"}), ""
		default:
			return ok(map[string]any{"success": true}), ""
		}
	case "script":
		if operation == "RUN" {
			return f.handleScript(data), ""
		}
		return ok(map[string]any{"success": true}), ""
	case "customEntity":
		return f.handleCustomEntity(sessionID, operation, data, clientIP), ""
	case "rttRegistration":
		return f.handleRTTRegistration(sessionID, operation, data, userAgent), ""
	case "lobby":
		return f.handleLobby(sessionID, operation, data, clientIP), ""
	case "event":
		return ok(map[string]any{"success": true}), ""
	default:
		return ok(map[string]any{"success": true}), ""
	}
}

func (f *facade) handleAuthentication(operation string, data map[string]any) (messageResponse, string) {
	switch operation {
	case "AUTHENTICATE", "AUTHENTICATE_PLATFORM", "AUTHENTICATE_NINTENDO", "AUTHENTICATE_STEAM":
	default:
		if operation != "" {
			return ok(map[string]any{"success": true}), ""
		}
	}

	provider := firstString(data, "authenticationType", "authType", "provider")
	if provider == "" {
		provider = "Anonymous"
	}
	externalID := firstString(data, "externalId", "externalID", "profileId", "steamId", "userID", "userId", "id")
	if externalID == "" {
		externalID = "guest"
	}

	playerNameClaim := ""
	token := firstString(data, "authenticationToken", "token", "authTicket")
	if token != "" {
		if claims, ok := parseJWTPayload(token); ok {
			playerNameClaim = extractUsernameFromClaims(claims)
			if externalID == "guest" {
				if sub, ok := claims["sub"].(string); ok && sub != "" {
					externalID = sub
				}
			}
		}
	}

	profileID := profileUUID(provider, externalID)

	f.mu.Lock()
	p := f.profiles[profileID]
	if p == nil {
		name := firstString(data, "playerName", "username", "name")
		if name == "" && playerNameClaim != "" {
			name = playerNameClaim
		}
		if name == "" {
			name = f.defaultPlayer
		}
		p = &profile{
			ID:         profileID,
			Name:       name,
			ExternalID: externalID,
			Provider:   provider,
		}
		f.profiles[profileID] = p
	} else if playerNameClaim != "" && (p.Name == "" || p.Name == f.defaultPlayer) {
		p.Name = playerNameClaim
	}
	p.LoginCount++
	loginCount := p.LoginCount
	playerName := p.Name
	f.mu.Unlock()

	sessionID := randomHex(13)
	expiresAt := time.Now().Add(sessionTTL)

	f.mu.Lock()
	f.sessions[sessionID] = &session{
		ID:        sessionID,
		ProfileID: profileID,
		Provider:  provider,
		ExpiresAt: expiresAt,
	}
	f.persistLocked()
	f.mu.Unlock()

	result := map[string]any{
		"sessionId":           sessionID,
		"profileId":           profileID,
		"playerName":          playerName,
		"loginCount":          loginCount,
		"playerSessionExpiry": int(sessionTTL.Seconds()),
		"newUser":             "false",
		"currency":            map[string]any{},
		"statistics":          map[string]any{},
		"rewards":             map[string]any{},
		"incoming_events":     []any{},
		"serverTime":          time.Now().UnixMilli(),
		"externalId":          externalID,
		"authenticationType":  provider,
	}

	return ok(result), sessionID
}

func (f *facade) handleScript(data map[string]any) messageResponse {
	name := firstString(data, "scriptName", "script")
	switch name {
	case "LobbyMetadata":
		f.mu.Lock()
		lobbiesList := make([]any, 0)
		for _, l := range f.lobbies {
			if !l.Open {
				continue
			}
			meta := make(map[string]any)
			for k, v := range l.Data {
				switch val := v.(type) {
				case string:
					meta[k] = val
				case int:
					meta[k] = strconv.Itoa(val)
				case int64:
					meta[k] = strconv.FormatInt(val, 10)
				case float64:
					meta[k] = strconv.Itoa(int(val))
				case bool:
					meta[k] = strconv.FormatBool(val)
				default:
					meta[k] = fmt.Sprintf("%v", val)
				}
			}

			if _, ok := meta["NAME"]; !ok || meta["NAME"] == "" {
				meta["NAME"] = l.Name
			}
			if _, ok := meta["LOBBY_VISIBILITY"]; !ok || meta["LOBBY_VISIBILITY"] == "" {
				meta["LOBBY_VISIBILITY"] = "2"
			}
			if _, ok := meta["PASSWORD"]; !ok {
				meta["PASSWORD"] = "0"
			}
			if _, ok := meta["PLATFORM_LOCK"]; !ok {
				meta["PLATFORM_LOCK"] = "0"
			}
			if _, ok := meta["VERSION"]; !ok || meta["VERSION"] == "" {
				meta["VERSION"] = "4.2.1"
			}
			if _, ok := meta["PLAYERS"]; !ok {
				meta["PLAYERS"] = strconv.Itoa(len(l.Players))
			}
			if _, ok := meta["MAX_PLAYERS"]; !ok {
				meta["MAX_PLAYERS"] = strconv.Itoa(normalizeLobbyPlayers(l.MaxPlayers))
			}
			if _, ok := meta["SESSION_UNIQUE_ID"]; !ok || meta["SESSION_UNIQUE_ID"] == "" {
				meta["SESSION_UNIQUE_ID"] = l.ID
			}
			// The game only writes LEVEL/MODE when a run is loaded, so a fresh
			// lobby has no label in the browser. The official Steam/GALAXY
			// lobbies use "Lobby"/"lobby"; mirror that until the host starts.
			if _, ok := meta["MODE"]; !ok || meta["MODE"] == "" {
				meta["MODE"] = "Lobby"
			}
			if _, ok := meta["LEVEL"]; !ok || meta["LEVEL"] == "" {
				meta["LEVEL"] = "lobby"
			}
			if _, ok := meta["LEVEL_COLOR"]; !ok || meta["LEVEL_COLOR"] == "" {
				meta["LEVEL_COLOR"] = "-1"
			}
			if _, ok := meta["PLATFORM"]; !ok || meta["PLATFORM"] == "" {
				meta["PLATFORM"] = strconv.Itoa(platformIDForProvider(f.profileProviderLocked(l.OwnerID)))
			}

			// Prefer a direct viewer->host ICMP estimate. PING_LOCATION is
			// removed so GameBrowser falls through to REGION_ID; for hosts
			// behind CGNAT the relay region is used with the host's measured
			// relay RTT as the second half of the estimate.
			region := f.lobbyRegion(l)
			meta["REGION_ID"] = region
			delete(meta, "PING_LOCATION")
			delete(meta, "REGION_LATENCY")
			if region == fallbackRegionID && f.relay != nil {
				if cxID := f.rttCx[l.OwnerID]; cxID != "" {
					if ping := f.relay.PingForCx(cxID); ping > 0 {
						meta["REGION_LATENCY"] = strconv.Itoa(ping)
					}
				}
			}

			hostAddr := l.HostIP
			if f.relayIP != "" {
				hostAddr = f.relayIP
			} else if hostAddr == "" || hostAddr == "127.0.0.1" {
				if f.publicHost != "" && f.publicHost != "127.0.0.1" && f.publicHost != "api.braincloudservers.com" {
					hostAddr = f.publicHost
				}
			}
			port := "10801"
			if p, ok := meta["net.host.udp.port"].(string); ok && p != "" {
				port = p
			}

			if hostAddr != "" {
				meta["net.host.udp.ip"] = hostAddr
				meta["connectString"] = hostAddr + ":" + port
			}
			meta["net.host.udp.port"] = port

			ownerID := l.OwnerID
			if ownerID == "" {
				ownerID = l.ID
			}
			if ownerID == "" {
				ownerID = "host-player"
			}
			ownerName := l.OwnerName
			if ownerName == "" || ownerName == f.defaultPlayer {
				for _, p := range f.profiles {
					if p.Name != "" && p.Name != f.defaultPlayer {
						ownerName = p.Name
						break
					}
				}
			}

			item := map[string]any{
				"id":         "bc:" + ownerID,
				"name":       l.Name,
				"numMembers": len(l.Players),
				"maxMembers": l.MaxPlayers,
				"profileId":  ownerID,
				"owner": map[string]any{
					"profileId": ownerID,
					"name":      ownerName,
				},
				"metadata": meta,
			}
			lobbiesList = append(lobbiesList, item)
		}
		f.mu.Unlock()

		return ok(map[string]any{
			"response": map[string]any{
				"lobbiesByRating": map[string]any{
					"0": lobbiesList,
				},
			},
			"success":    true,
			"reasonCode": nil,
		})
	case "CheckOnlineSubscription":
		return ok(map[string]any{
			"response": map[string]any{
				"hasSubscription": true,
				"subscribed":      true,
				"valid":           true,
			},
			"success":    true,
			"reasonCode": nil,
		})
	default:
		return ok(map[string]any{
			"response":   map[string]any{},
			"success":    true,
			"reasonCode": nil,
		})
	}
}

// serverAttributeNames maps the numeric enum ids used by the game's metadata
// API to the string keys the lobby browser expects.
var serverAttributeNames = map[string]string{
	"1": "NAME", "2": "VERSION", "3": "MAX_PLAYERS", "4": "MODS",
	"5": "TIMER", "6": "LEVEL", "7": "MODE", "8": "CHARACTERS",
	"9": "PING_LOCATION", "10": "PLAYERS", "11": "PLATFORM",
	"12": "LEVEL_COLOR", "13": "LOBBY_VISIBILITY", "14": "SESSION_UNIQUE_ID",
	"15": "PLATFORM_LOCK", "16": "PASSWORD", "17": "REGION_ID", "18": "REGION_LATENCY",
}

func mapKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func normalizeLobbyMetaKeys(data map[string]any) map[string]any {
	out := make(map[string]any, len(data))
	for key, value := range data {
		if name, ok := serverAttributeNames[strings.TrimSpace(key)]; ok {
			out[name] = value
			continue
		}
		out[key] = value
	}
	return out
}

func lobbyMetaIsOpen(data map[string]any) bool {
	visibility := firstString(data, "LOBBY_VISIBILITY", "lobbyVisibility")
	return visibility == "" || visibility == "1" || visibility == "2"
}

// lobbyForOwnerLocked returns the host's single lobby. The game creates a BC
// lobby (CREATE_LOBBY) and also writes a "LobbyMeta" custom entity, so without
// this the same host would be listed twice.
func (f *facade) lobbyForOwnerLocked(ownerID string) *lobby {
	if ownerID == "" {
		return nil
	}
	var best *lobby
	for _, l := range f.lobbies {
		if l.OwnerID != ownerID {
			continue
		}
		if best == nil || l.CreatedAt > best.CreatedAt {
			best = l
		}
	}
	return best
}

func (f *facade) handleCustomEntity(sessionID, operation string, data map[string]any, clientIP string) messageResponse {
	profileID, profileName := f.profileForSession(sessionID)
	if profileID == "" {
		profileID = "host-" + randomHex(8)
	}
	entityType := firstString(data, "entityType", "type")

	switch operation {
	case "UPDATE_SINGLETON":
		rawJSON := data["dataJson"]
		if rawJSON == nil {
			rawJSON = data["data"]
		}
		if rawJSON == nil {
			rawJSON = data["metadata"]
		}
		dataMap := decodeDataMap(rawJSON)
		if entityType == "LobbyMeta" {
			if len(dataMap) == 0 {
				dataMap = make(map[string]any, len(data))
				for key, value := range data {
					switch key {
					case "entityType", "type", "acl", "dataJson", "data", "metadata", "version":
						continue
					}
					dataMap[key] = value
				}
			}
			dataMap = normalizeLobbyMetaKeys(dataMap)
		}

		var target *lobby
		f.mu.Lock()
		if f.customEntities[profileID] == nil {
			f.customEntities[profileID] = make(map[string]map[string]any)
		}
		merged := make(map[string]any, len(f.customEntities[profileID][entityType])+len(dataMap))
		for key, value := range f.customEntities[profileID][entityType] {
			merged[key] = value
		}
		for key, value := range dataMap {
			merged[key] = value
		}
		f.customEntities[profileID][entityType] = merged
		dataMap = merged

		if entityType == "LobbyMeta" {
			lobbyName := firstString(dataMap, "NAME", "name")
			if lobbyName == "" {
				lobbyName = profileName + "'s game"
			}
			maxPlayers, hasMaxPlayers := requestedMaxPlayers(dataMap)
			target = f.lobbyForOwnerLocked(profileID)
			if target == nil {
				target = f.lobbies[profileID]
			}
			if target != nil {
				// Metadata refresh from the host (e.g. PLAYERS update); keep the
				// current member list so joining players are not dropped. The
				// CREATE_LOBBY payload can also carry fields the host never sends
				// again (notably MODS), so merge instead of replacing it.
				for key, value := range target.Data {
					if _, exists := dataMap[key]; !exists {
						dataMap[key] = value
					}
				}
				f.customEntities[profileID][entityType] = dataMap
				isOpen := lobbyMetaIsOpen(dataMap)
				target.Name = lobbyName
				target.OwnerName = profileName
				if hasMaxPlayers {
					target.MaxPlayers = maxPlayers
				} else if configured, ok := lobbyConfiguredMaxPlayers(target); ok {
					target.MaxPlayers = configured
				} else {
					target.MaxPlayers = defaultMaxPlayers
				}
				target.Data = dataMap
				target.Open = isOpen
				target.HostIP = clientIP
				if !contains(target.Players, profileID) {
					target.Players = append([]string{profileID}, target.Players...)
				}
				f.syncLobbyPlayerCountLocked(target)
				dataMap["PLAYERS"] = target.Data["PLAYERS"]
				f.customEntities[profileID][entityType] = dataMap
			} else {
				isOpen := lobbyMetaIsOpen(dataMap)
				if !hasMaxPlayers {
					maxPlayers = defaultMaxPlayers
				}
				target = &lobby{
					ID:         profileID,
					OwnerID:    profileID,
					OwnerName:  profileName,
					Name:       lobbyName,
					Type:       "Default",
					Rating:     0,
					MaxPlayers: maxPlayers,
					Players:    []string{profileID},
					Data:       dataMap,
					Open:       isOpen,
					HostIP:     clientIP,
					CreatedAt:  time.Now().UnixMilli(),
				}
				f.lobbies[profileID] = target
			}
			// Track this lobby for the owner profile
			if f.profileLobbies[profileID] == nil {
				f.profileLobbies[profileID] = make(map[string]bool)
			}
			f.profileLobbies[profileID][target.ID] = true
			f.enrichLobbyForBrowserLocked(target)
			dataMap = target.Data
			f.customEntities[profileID][entityType] = dataMap
			f.lobbyAliases[profileID] = target.ID
			f.lobbyAliases["bc:"+profileID] = target.ID
			if f.logRequests {
				log.Printf("[LobbyMeta] registered lobby for %s (%s) id=%s name=%q keys=%v ip=%s", profileName, profileID, target.ID, lobbyName, mapKeys(dataMap), clientIP)
			}
		}
		f.mu.Unlock()

		if entityType == "LobbyMeta" && target != nil && target.Open {
			snapshot := cloneLobby(target)
			go f.pushRoomReady(snapshot)
		}

		now := time.Now().UnixMilli()
		cdata := f.lobbyConnectData(target)
		return ok(map[string]any{
			"entityId":    profileID,
			"entityType":  entityType,
			"version":     1,
			"data":        dataMap,
			"connectData": cdata,
			"acl":         map[string]any{"other": 1},
			"createdAt":   now,
			"updatedAt":   now,
		})

	case "READ_SINGLETON":
		targetProfileID := firstString(data, "targetProfileId", "profileId")
		if targetProfileID == "" {
			targetProfileID = profileID
		}
		f.mu.Lock()
		entities := f.customEntities[targetProfileID]
		var dataMap map[string]any
		if entities != nil {
			dataMap = entities[entityType]
		}
		f.mu.Unlock()

		if dataMap == nil {
			dataMap = map[string]any{}
		}
		now := time.Now().UnixMilli()
		return ok(map[string]any{
			"entityId":   targetProfileID,
			"entityType": entityType,
			"version":    1,
			"data":       dataMap,
			"acl":        map[string]any{"other": 1},
			"createdAt":  now,
			"updatedAt":  now,
		})

	case "DELETE_SINGLETON":
		f.mu.Lock()
		if f.customEntities[profileID] != nil {
			delete(f.customEntities[profileID], entityType)
		}
		if entityType == "LobbyMeta" {
			l := f.findLobbyByID(profileID)
			if l == nil {
				l = f.lobbyForOwnerLocked(profileID)
			}
			if l != nil {
				f.removeLobbyLocked(l, true)
			} else {
				delete(f.lobbies, profileID)
				delete(f.lobbies, "bc:"+profileID)
			}
		}
		f.mu.Unlock()
		if entityType == "LobbyMeta" && f.logRequests {
			log.Printf("[LobbyMeta] removed lobby for %s (%s) reason=delete-singleton", profileName, profileID)
		}
		return ok(map[string]any{"success": true})

	default:
		return ok(map[string]any{"success": true})
	}
}

func isNintendoProvider(provider string) bool {
	return strings.Contains(strings.ToLower(provider), "nintendo")
}

// isNintendoUserAgent guesses the platform from the HTTP User-Agent. It only
// needs to be right for recovered sessions (after a facade restart), and it
// errs on the side of Windows (plain WS) when the agent is unknown.
func isNintendoUserAgent(userAgent string) bool {
	ua := strings.ToLower(userAgent)
	if ua == "" {
		return false
	}
	for _, marker := range []string{"nintendo", "nintendoSDK", "nx-", "nn::", "switch"} {
		if strings.Contains(ua, strings.ToLower(marker)) {
			return true
		}
	}
	return false
}

func (f *facade) sessionProvider(sessionID string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if s := f.sessions[sessionID]; s != nil {
		return s.Provider
	}
	return ""
}

func (f *facade) handleRTTRegistration(sessionID, operation string, data map[string]any, userAgent string) messageResponse {
	host := f.publicHost
	if host == "" {
		host = "api.braincloudservers.com"
	}
	port := f.publicPort
	if port == 0 {
		port = 443
	}
	ssl := f.useTLS
	provider := f.sessionProvider(sessionID)
	if provider == "" || provider == "Recovered" {
		if profileID := firstString(data, "profileId", "profileID"); profileID != "" {
			f.mu.Lock()
			if p := f.profiles[profileID]; p != nil && p.Provider != "" {
				provider = p.Provider
			}
			f.mu.Unlock()
		}
	}
	if provider == "" || provider == "Recovered" {
		if isNintendoUserAgent(userAgent) {
			provider = "Nintendo"
		}
	}
	// The Windows client uses libwebsockets+mbedtls without a usable CA bundle,
	// so it cannot validate the public certificate. Nintendo's client validates
	// fine over TLS, so only Windows/Steam clients get the plain-WS endpoint.
	// BC_RTT_PLAIN_ALL=1 gives the plain endpoint to Nintendo clients too. Needed when TLS is terminated
	// in front of this process (e.g. by UCH behind Traefik): the public port is then TLS while useTLS is
	// false here, so the default Nintendo answer (publicHost:publicPort, plain) would not be reachable.
	if f.rttPlainPort > 0 && (!isNintendoProvider(provider) || os.Getenv("BC_RTT_PLAIN_ALL") == "1") {
		port = f.rttPlainPort
		ssl = false
		if f.rttPlainHost != "" {
			host = f.rttPlainHost
		}
	}
	// BC_RTT_SSL_PORT=<port> advertises a TLS (wss) endpoint to Nintendo clients on that port. It is for a
	// deployment where a separate TLS terminator (e.g. a TCP-only reverse proxy) forwards to the plain RTT
	// listener; Nintendo's client only speaks wss. Windows/Steam clients keep the plain endpoint.
	if sp := os.Getenv("BC_RTT_SSL_PORT"); sp != "" && isNintendoProvider(provider) {
		if n, err := strconv.Atoi(sp); err == nil && n > 0 && n < 65536 {
			port = n
			ssl = true
		}
	}
	if f.logRequests {
		log.Printf("[RTT] endpoint provider=%q host=%s port=%d ssl=%v ua=%q", provider, host, port, ssl, userAgent)
	}

	return ok(map[string]any{
		"endpoints": []any{
			map[string]any{
				"protocol": "ws",
				"ssl":      ssl,
				"host":     host,
				"port":     port,
			},
		},
		"auth": map[string]any{
			"authType": "client",
			"token":    sessionID,
		},
	})
}

func decodeDataMap(raw any) map[string]any {
	switch v := raw.(type) {
	case map[string]any:
		return cloneMap(v)
	case string:
		var res map[string]any
		if err := json.Unmarshal([]byte(v), &res); err == nil && res != nil {
			return res
		}
	}
	return map[string]any{}
}

// numericIPv4 returns host as an IPv4 literal when possible. BrainCloud's
// relay client expects a numeric address in connectData; a hostname can be
// rejected by its UDP socket setup, leaving the relay packet unsent.
func numericIPv4(host string) string {
	host = strings.TrimSpace(host)
	if host == "" {
		return ""
	}
	if ip := net.ParseIP(host); ip != nil {
		if v4 := ip.To4(); v4 != nil {
			return v4.String()
		}
		return ""
	}
	ips, err := net.LookupIP(host)
	if err != nil {
		return ""
	}
	for _, ip := range ips {
		if v4 := ip.To4(); v4 != nil {
			return v4.String()
		}
	}
	return ""
}

func (f *facade) relayAddress() string {
	if f.relayIP != "" {
		return f.relayIP
	}
	host := f.relayHost
	if host == "" {
		host = f.publicHost
	}
	return resolveRelayHost(host)
}

func resolveRelayHost(host string) string {
	if host == "" || host == "127.0.0.1" || host == "localhost" || host == "api.braincloudservers.com" {
		if ip := localIPv4(); ip != "" {
			return ip
		}
	}
	if ip := numericIPv4(host); ip != "" {
		return ip
	}
	return host
}

func (f *facade) lobbyConnectData(l *lobby) map[string]any {
	port := 10801
	if f.relayPort > 0 {
		port = f.relayPort
	}
	hostAddr := f.relayAddress()
	if hostAddr == "" || hostAddr == "127.0.0.1" || hostAddr == "localhost" || hostAddr == "api.braincloudservers.com" {
		if l != nil && l.HostIP != "" {
			hostAddr = l.HostIP
		}
	}
	if l == nil {
		return map[string]any{
			"address": hostAddr,
			"ports": map[string]any{
				"udp": port,
				"tcp": port,
				"ws":  443,
			},
			"passcode": "0",
		}
	}
	passcode := "0"
	if l.Data != nil {
		if pc := firstString(l.Data, "PASSWORD", "password", "passcode"); pc != "" {
			passcode = pc
		}
	}
	return map[string]any{
		"address": hostAddr,
		"ports": map[string]any{
			"udp": port,
			"tcp": port,
			"ws":  443,
		},
		"passcode": passcode,
		"lobbyId":  l.ID,
	}
}

func (f *facade) rttMember(profileID string) map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	name := f.defaultPlayer
	if p := f.profiles[profileID]; p != nil && p.Name != "" {
		name = p.Name
	}
	return map[string]any{
		"profileId": profileID,
		"name":      name,
		"cxId":      f.rttCx[profileID],
	}
}

func (f *facade) rttLobbyPayload(l *lobby) map[string]any {
	members := make([]any, 0, len(l.Players))
	for _, pid := range l.Players {
		members = append(members, f.rttMember(pid))
	}
	return map[string]any{
		"id":         l.ID,
		"lobbyId":    l.ID,
		"ownerId":    l.OwnerID,
		"owner":      f.rttMember(l.OwnerID),
		"name":       l.Name,
		"type":       l.Type,
		"rating":     l.Rating,
		"maxPlayers": l.MaxPlayers,
		"numMembers": len(l.Players),
		"members":    members,
		"players":    append([]string(nil), l.Players...),
		"data":       cloneMap(l.Data),
		"isOpen":     l.Open,
		"open":       l.Open,
		"createdAt":  l.CreatedAt,
	}
}

func (f *facade) registerRTTSocket(profileID, cxID string, socket *gws.Conn) {
	if profileID == "" || socket == nil {
		return
	}
	f.mu.Lock()
	// If there's an existing socket for this profile, remove it from rttBySocket
	// to prevent the old socket's close handler from triggering lobby cleanup.
	if old := f.rttSockets[profileID]; old != nil && old != socket {
		delete(f.rttBySocket, old)
	}
	f.rttSockets[profileID] = socket
	f.rttBySocket[socket] = profileID
	if cxID != "" {
		f.rttCx[profileID] = cxID
	}
	f.seen[profileID] = time.Now()
	for key := range f.readySent {
		if strings.HasSuffix(key, "|"+profileID) {
			delete(f.readySent, key)
		}
	}
	// Collect all lobbies this profile is a member of (not just owned lobbies).
	// This ensures that on RTT reconnect, guests receive ROOM_READY for lobbies
	// they've joined, not just lobbies they own.
	var lobbies []*lobby
	for _, l := range f.lobbies {
		if contains(l.Players, profileID) {
			lobbies = append(lobbies, cloneLobby(l))
		}
	}
	f.mu.Unlock()
	if f.logRequests {
		log.Printf("[RTT] registered socket profile=%s cxId=%s lobbies=%d", profileID, cxID, len(lobbies))
	}
	for _, l := range lobbies {
		f.pushRoomReady(l)
	}
}

func (f *facade) unregisterRTTSocket(socket *gws.Conn) {
	if socket == nil {
		return
	}
	f.mu.Lock()
	profileID, ok := f.rttBySocket[socket]
	if !ok {
		f.mu.Unlock()
		return
	}
	// Determine if this socket is still the current one for the profile
	wasCurrent := f.rttSockets[profileID] == socket
	delete(f.rttBySocket, socket)
	if wasCurrent {
		delete(f.rttSockets, profileID)
	}
	// NOTE: RTT socket close does NOT trigger leaveLobby.
	// Lobby membership is managed by explicit LEAVE_LOBBY requests
	// and relayMemberLeft (when the relay disconnects a member).
	// The RTT socket is just a transport for the initial handshake.
	f.mu.Unlock()

	if f.logRequests {
		log.Printf("[RTT] closed socket profile=%s (wasCurrent=%v)", profileID, wasCurrent)
	}
}

func (f *facade) rttCxIDFor(profileID string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	// Reuse existing cxId for the profile on rejoin to help client state machine
	// associate the new RTT connection with the previous session.
	if cx, ok := f.rttCx[profileID]; ok {
		return cx
	}
	cx := "0:" + profileID + ":" + randomHex(6)
	f.rttCx[profileID] = cx
	return cx
}

func (f *facade) touchProfile(profileID string) {
	if profileID == "" {
		return
	}
	f.mu.Lock()
	f.seen[profileID] = time.Now()
	f.mu.Unlock()
}

// adoptRTTProfile links a session token to the real BrainCloud profile id
// reported by the RTT CONNECT. Sessions recovered after a server restart are
// keyed by "user-<token>", which would otherwise never match the lobby or the
// relay events.
func (f *facade) adoptRTTProfile(profileID, sessionID string) {
	if profileID == "" {
		return
	}
	f.mu.Lock()
	defer f.persistLocked()
	defer f.mu.Unlock()

	oldID := ""
	if sessionID != "" {
		if s := f.sessions[sessionID]; s != nil {
			oldID = s.ProfileID
			s.ProfileID = profileID
			s.ExpiresAt = time.Now().Add(sessionTTL)
			if p := f.profiles[profileID]; p != nil && p.Provider != "" && p.Provider != "Recovered" {
				s.Provider = p.Provider
			}
		} else {
			provider := ""
			if p := f.profiles[profileID]; p != nil {
				provider = p.Provider
			}
			f.sessions[sessionID] = &session{
				ID:        sessionID,
				ProfileID: profileID,
				Provider:  provider,
				ExpiresAt: time.Now().Add(sessionTTL),
			}
		}
	}
	f.seen[profileID] = time.Now()
	if oldID == "" || oldID == profileID {
		return
	}

	oldName := ""
	if p := f.profiles[oldID]; p != nil {
		oldName = p.Name
	}
	p := f.profiles[profileID]
	if p == nil {
		name := oldName
		if name == "" || name == f.defaultPlayer {
			name = f.defaultPlayer
		}
		f.profiles[profileID] = &profile{
			ID:         profileID,
			Name:       name,
			ExternalID: profileID,
			Provider:   "Nintendo",
		}
	} else if (p.Name == "" || p.Name == f.defaultPlayer) && oldName != "" {
		p.Name = oldName
	}

	if entities := f.customEntities[oldID]; entities != nil {
		if f.customEntities[profileID] == nil {
			f.customEntities[profileID] = entities
		} else {
			for key, value := range entities {
				f.customEntities[profileID][key] = value
			}
		}
		delete(f.customEntities, oldID)
	}

	if l := f.lobbies[oldID]; l != nil {
		l.OwnerID = profileID
		for i, pid := range l.Players {
			if pid == oldID {
				l.Players[i] = profileID
			}
		}
		delete(f.lobbies, oldID)
		f.lobbies[profileID] = l
		f.lobbyAliases[oldID] = profileID
		f.lobbyAliases["bc:"+oldID] = profileID
		delete(f.readySent, oldID+"|"+oldID)
	}

	delete(f.profiles, oldID)
	delete(f.seen, oldID)
	if f.logRequests {
		log.Printf("[RTT] adopted profile old=%s new=%s session=%s", oldID, profileID, sessionID)
	}
}

func (f *facade) pushRTT(profileID, service, operation string, data map[string]any) bool {
	f.mu.Lock()
	socket := f.rttSockets[profileID]
	f.mu.Unlock()
	if socket == nil {
		return false
	}
	body, err := json.Marshal(map[string]any{
		"service":   service,
		"operation": operation,
		"data":      data,
	})
	if err != nil {
		return false
	}
	if err := socket.WriteMessage(gws.OpcodeText, body); err != nil {
		if f.logRequests {
			log.Printf("[RTT push] write failed profile=%s operation=%s err=%v", profileID, operation, err)
		}
		return false
	}
	if f.logRequests {
		preview := string(body)
		if len(preview) > 320 {
			preview = preview[:320] + "..."
		}
		log.Printf("[RTT push] -> %s %s %s", profileID, operation, preview)
	}
	return true
}

func (f *facade) pushRoomReady(l *lobby) {
	if l == nil {
		return
	}
	f.pushRoomReadyOnce(l)
	go f.retryRoomReady(l)
}

func (f *facade) retryRoomReady(l *lobby) {
	for attempt := 0; attempt < 5; attempt++ {
		time.Sleep(500 * time.Millisecond)
		f.mu.Lock()
		current := f.findLobbyByID(l.ID)
		if current == nil {
			f.mu.Unlock()
			return
		}
		pending := false
		for _, pid := range current.Players {
			if !f.readySent[current.ID+"|"+pid] {
				pending = true
				break
			}
		}
		snapshot := cloneLobby(current)
		f.mu.Unlock()
		if !pending {
			return
		}
		f.pushRoomReadyOnce(snapshot)
	}
}

func (f *facade) pushRoomReadyOnce(l *lobby) {
	connectData := f.lobbyConnectData(l)
	if f.logRequests {
		if body, err := json.Marshal(connectData); err == nil {
			log.Printf("[LobbyMeta] connectData %s", string(body))
		}
	}
	passcode, _ := connectData["passcode"].(string)
	if passcode == "" {
		passcode = "0"
	}
	lobbyPayload := f.rttLobbyPayload(l)
	owner := f.rttMember(l.OwnerID)
	for _, pid := range l.Players {
		key := l.ID + "|" + pid
		f.mu.Lock()
		sent := f.readySent[key]
		f.mu.Unlock()
		if sent {
			continue
		}
		data := map[string]any{
			"lobbyId":         l.ID,
			"connectData":     connectData,
			"passcode":        passcode,
			"lobbyData":       cloneMap(l.Data),
			"sessionUniqueId": firstString(l.Data, "SESSION_UNIQUE_ID"),
			"from":            map[string]any{"member": owner},
			"lobby":           lobbyPayload,
			"state":           "ROOM_READY",
			"reason":          map[string]any{},
		}
		if f.pushRTT(pid, "lobby", "ROOM_READY", data) {
			f.mu.Lock()
			f.readySent[key] = true
			f.mu.Unlock()
		}
	}
}

func (f *facade) pushMemberJoin(l *lobby, joiner string) {
	if l == nil {
		return
	}
	member := f.rttMember(joiner)
	lobbyPayload := f.rttLobbyPayload(l)
	for _, pid := range l.Players {
		if pid == joiner {
			continue
		}
		f.pushRTT(pid, "lobby", "MEMBER_JOIN", map[string]any{
			"lobbyId":     l.ID,
			"member":      member,
			"from":        map[string]any{"member": member},
			"lobby":       lobbyPayload,
			"currentTime": time.Now().UnixMilli(),
		})
	}
}

func (f *facade) relayMemberJoined(lobbyID, cxID string) {
	if lobbyID == "" || cxID == "" {
		return
	}
	f.mu.Lock()
	var profileID string
	for candidate, candidateCX := range f.rttCx {
		if candidateCX == cxID {
			profileID = candidate
			break
		}
	}
	l := f.findLobbyByID(lobbyID)
	if profileID == "" || l == nil || !contains(l.Players, profileID) {
		f.mu.Unlock()
		return
	}
	snapshot := cloneLobby(l)
	f.mu.Unlock()
	f.pushMemberJoin(snapshot, profileID)
}

func (f *facade) cleanupStaleLobbies(maxIdle time.Duration) {
	now := time.Now()
	f.mu.Lock()
	var removed []*lobby
	for _, l := range f.lobbies {
		last := f.seen[l.OwnerID]
		if !last.IsZero() && now.Sub(last) < maxIdle {
			continue
		}
		f.removeLobbyLocked(l, true)
		removed = append(removed, l)
	}
	f.mu.Unlock()
	for _, l := range removed {
		if f.logRequests {
			log.Printf("[LobbyMeta] removed stale lobby %s owner=%s", l.ID, l.OwnerID)
		}
	}
}

func (f *facade) handleLobby(sessionID, operation string, data map[string]any, clientIP string) messageResponse {
	profileID, profileName := f.profileForSession(sessionID)
	lobbyID := firstString(data, "lobbyId", "lobbyID", "id", "lobby")

	switch operation {
	case "CREATE_LOBBY", "CREATE_LOBBY_WITH_PING_DATA":
		l := f.createLobby(profileID, profileName, data, clientIP)
		cdata := f.lobbyConnectData(l)
		return ok(map[string]any{"lobbyId": l.ID, "id": l.ID, "lobby": l, "connectData": cdata})
	case "FIND_LOBBY", "FIND_LOBBIES", "FIND_LOBBY_WITH_PING", "FIND_LOBBY_WITH_PING_DATA", "GET_LOBBIES":
		lobbies := f.findLobbies(data, f.viewerProvider(sessionID, profileID))
		return ok(map[string]any{"lobbies": lobbies})
	case "GET_REGIONS_FOR_LOBBIES":
		return f.handleRegionsForLobbies(data)
	case "PING_REGIONS":
		// PingRegions is executed inside the BrainCloud client: it pings the
		// targets returned by GET_REGIONS_FOR_LOBBIES. No server round-trip is
		// required beyond this acknowledgement.
		return ok(map[string]any{"success": true})
	case "JOIN_LOBBY":
		l, found, _ := f.joinLobby(profileID, lobbyID)
		if !found {
			return notFoundLobby()
		}
		cdata := f.lobbyConnectData(l)
		f.mu.Lock()
		delete(f.readySent, l.ID+"|"+profileID)
		f.mu.Unlock()
		f.pushRoomReady(l)
		// The game expects the lobby membership notification during the
		// JOIN_LOBBY transaction, before it starts the relay handshake.
		f.pushMemberJoin(l, profileID)
		return ok(map[string]any{"lobby": l, "connectData": cdata})
	case "GET_LOBBY":
		l, found := f.getLobby(lobbyID)
		if !found {
			return notFoundLobby()
		}
		cdata := f.lobbyConnectData(l)
		return ok(map[string]any{"lobby": l, "connectData": cdata})
	case "GET_LOBBY_DATA":
		l, found := f.getLobby(lobbyID)
		if !found {
			return notFoundLobby()
		}
		cdata := f.lobbyConnectData(l)
		data := cloneMap(l.Data)
		data["connectData"] = cdata
		return ok(map[string]any{"data": data, "connectData": cdata})
	case "GET_MY_LOBBIES":
		lobbies := f.myLobbies(profileID)
		return ok(map[string]any{"lobbies": lobbies})
	case "SET_LOBBY_METADATA", "UPDATE_LOBBY_DATA", "UPDATE_LOBBY":
		l, found := f.updateLobby(lobbyID, data)
		if !found {
			return notFoundLobby()
		}
		cdata := f.lobbyConnectData(l)
		return ok(map[string]any{"lobby": l, "connectData": cdata})
	case "REMOVE_LOBBY_METADATA", "DELETE_LOBBY_METADATA":
		l, found := f.removeLobbyMetadata(lobbyID, data)
		if !found {
			return notFoundLobby()
		}
		return ok(map[string]any{"lobby": l})
	case "LEAVE_LOBBY":
		f.leaveLobby(profileID, lobbyID)
		return ok(map[string]any{"success": true})
	case "DELETE_LOBBY", "CANCEL_LOBBY":
		f.deleteLobby(profileID, lobbyID)
		return ok(map[string]any{"success": true})
	case "PING_LOBBY":
		return ok(map[string]any{"ping": 1, "success": true})
	default:
		return ok(map[string]any{"success": true})
	}
}

const fallbackRegionID = "relay"

// lobbyRegion is the relay region. The C++ BrainCloud client measures ping
// with an HTTP request, not ICMP, so a host IP is not a usable target (the
// Switch does not run an HTTP server). The viewer pings the relay and the
// host's relay RTT is added by GameBrowser via REGION_LATENCY.
func (f *facade) lobbyRegion(l *lobby) string {
	return fallbackRegionID
}

func (f *facade) regionTarget(_ string) string {
	host := f.relayAddress()
	if host == "" || host == "127.0.0.1" || host == "localhost" {
		host = f.publicHost
	}
	if host == "" || host == "api.braincloudservers.com" {
		host = "crypt.mario638.es"
	}
	return host
}

func (f *facade) handleRegionsForLobbies(data map[string]any) messageResponse {
	lobbyTypes := stringsFrom(data, "lobbyTypes", "lobbyType", "types")

	f.mu.Lock()
	if len(lobbyTypes) == 0 {
		seen := make(map[string]bool)
		for _, l := range f.lobbies {
			if l.Type != "" && !seen[l.Type] {
				seen[l.Type] = true
				lobbyTypes = append(lobbyTypes, l.Type)
			}
		}
	}
	if len(lobbyTypes) == 0 {
		lobbyTypes = []string{defaultLobbyType}
	}

	lobbyRegions := make(map[string][]string, len(lobbyTypes))
	for _, lobbyType := range lobbyTypes {
		seen := make(map[string]bool)
		for _, l := range f.lobbies {
			if !l.Open || (lobbyType != "" && l.Type != lobbyType) {
				continue
			}
			region := f.lobbyRegion(l)
			if !seen[region] {
				seen[region] = true
				lobbyRegions[lobbyType] = append(lobbyRegions[lobbyType], region)
			}
		}
		if !seen[fallbackRegionID] {
			lobbyRegions[lobbyType] = append(lobbyRegions[lobbyType], fallbackRegionID)
		}
	}
	f.mu.Unlock()

	regions := make(map[string]bool)
	for _, list := range lobbyRegions {
		for _, region := range list {
			regions[region] = true
		}
	}
	regionPingData := make(map[string]any, len(regions))
	for region := range regions {
		regionPingData[region] = map[string]any{
			"type":   "PING",
			"target": f.regionTarget(region),
		}
	}

	if f.logRequests {
		log.Printf("[Lobby] regions types=%v pingData=%v", lobbyTypes, regionPingData)
	}
	return ok(map[string]any{
		"lobbyTypeRegions": lobbyRegions,
		"regionPingData":   regionPingData,
		"success":          true,
	})
}

func (f *facade) createLobby(ownerID, ownerName string, data map[string]any, clientIP string) *lobby {
	name := firstString(data, "name", "lobbyName", "title")
	if name == "" {
		name = ownerName + "'s game"
	}
	maxPlayers, hasMaxPlayers := requestedMaxPlayers(data)
	if !hasMaxPlayers {
		maxPlayers = defaultMaxPlayers
	}
	rating := firstInt(data, "rating")
	if rating == 0 {
		rating = defaultLobbyRating
	}
	lobbyType := firstString(data, "lobbyType", "type")
	if lobbyType == "" {
		lobbyType = defaultLobbyType
	}
	extra := lobbyData(data)
	if hasMaxPlayers {
		if firstString(extra, "MAX_PLAYERS", "maxPlayers") == "" {
			extra["MAX_PLAYERS"] = strconv.Itoa(maxPlayers)
		}
	}
	open := firstBoolDefault(data, true, "isOpen", "open")

	f.mu.Lock()
	defer f.mu.Unlock()

	// The game writes a "LobbyMeta" custom entity as well as the BC lobby.
	// Reuse that entry so the host is listed once with its real metadata.
	if existing := f.lobbyForOwnerLocked(ownerID); existing != nil {
		existing.OwnerName = ownerName
		existing.Type = lobbyType
		if hasMaxPlayers {
			existing.MaxPlayers = maxPlayers
		} else if configured, ok := lobbyConfiguredMaxPlayers(existing); ok {
			existing.MaxPlayers = configured
		} else {
			existing.MaxPlayers = defaultMaxPlayers
		}
		if firstString(existing.Data, "NAME", "name") == "" {
			existing.Name = name
		}
		if existing.Data == nil {
			existing.Data = map[string]any{}
		}
		if hasMaxPlayers {
			existing.Data["MAX_PLAYERS"] = strconv.Itoa(maxPlayers)
		}
		for key, value := range extra {
			if _, ok := existing.Data[key]; !ok {
				existing.Data[key] = value
			}
		}
		existing.HostIP = clientIP
		existing.Open = open
		if !contains(existing.Players, ownerID) {
			existing.Players = append([]string{ownerID}, existing.Players...)
		}
		f.lobbyAliases[ownerID] = existing.ID
		f.lobbyAliases["bc:"+ownerID] = existing.ID
		// Track this lobby for the owner profile
		if f.profileLobbies[ownerID] == nil {
			f.profileLobbies[ownerID] = make(map[string]bool)
		}
		f.profileLobbies[ownerID][existing.ID] = true
		f.syncLobbyPlayerCountLocked(existing)
		return cloneLobby(existing)
	}

	l := &lobby{
		ID:         randomHex(12),
		OwnerID:    ownerID,
		OwnerName:  ownerName,
		Name:       name,
		Type:       lobbyType,
		Rating:     rating,
		MaxPlayers: maxPlayers,
		Players:    []string{ownerID},
		Data:       extra,
		Open:       open,
		HostIP:     clientIP,
		CreatedAt:  time.Now().UnixMilli(),
	}
	f.lobbies[l.ID] = l
	f.lobbyAliases[ownerID] = l.ID
	f.lobbyAliases["bc:"+ownerID] = l.ID
	// Track this lobby for the owner profile
	if f.profileLobbies[ownerID] == nil {
		f.profileLobbies[ownerID] = make(map[string]bool)
	}
	f.profileLobbies[ownerID][l.ID] = true
	f.syncLobbyPlayerCountLocked(l)
	return cloneLobby(l)
}

func (f *facade) viewerProvider(sessionID, profileID string) string {
	if provider := f.sessionProvider(sessionID); provider != "" && provider != "Recovered" {
		return provider
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if p := f.profiles[profileID]; p != nil {
		return p.Provider
	}
	return ""
}

// hideBCDuplicateLocked reports whether a BrainCloud lobby should be omitted
// from this viewer's search results. PC hosts publish both a native
// Steam/GALAXY lobby and a BrainCloud copy, but the game writes the BC
// attributes through the native socket, so the BC copy never receives the
// native SESSION_UNIQUE_ID and GameBrowser cannot deduplicate it. Desktop
// viewers already receive the complete native entry; Nintendo viewers only
// have the BC backend, so they still need the copy.
func (f *facade) hideBCDuplicateLocked(l *lobby, viewerProvider string) bool {
	if l == nil || isNintendoProvider(viewerProvider) {
		return false
	}
	if viewerProvider == "" || strings.EqualFold(viewerProvider, "Recovered") || strings.EqualFold(viewerProvider, "Anonymous") {
		return false
	}
	owner := f.profiles[l.OwnerID]
	if owner == nil || isNintendoProvider(owner.Provider) {
		return false
	}
	return true
}

func platformIDForProvider(provider string) int {
	if isNintendoProvider(provider) {
		return 5
	}
	switch strings.ToLower(strings.TrimSpace(provider)) {
	case "steam":
		return 1
	case "galaxy", "gog":
		return 2
	default:
		return 0
	}
}

func (f *facade) profileProviderLocked(profileID string) string {
	if p := f.profiles[profileID]; p != nil {
		return p.Provider
	}
	return ""
}

func (f *facade) enrichLobbyForBrowserLocked(l *lobby) {
	if l.Data == nil {
		l.Data = make(map[string]any)
	}
	setDefault := func(key, value string) {
		if firstString(l.Data, key) == "" {
			l.Data[key] = value
		}
	}

	maxPlayers := normalizeLobbyPlayers(l.MaxPlayers)

	setDefault("NAME", l.Name)
	setDefault("LOBBY_VISIBILITY", "2")
	setDefault("PASSWORD", "0")
	setDefault("PLATFORM_LOCK", "0")
	setDefault("VERSION", "4.2.1")
	setDefault("MODE", "Lobby")
	setDefault("LEVEL", "lobby")
	setDefault("LEVEL_COLOR", "-1")
	setDefault("PLAYERS", strconv.Itoa(len(l.Players)))
	setDefault("MAX_PLAYERS", strconv.Itoa(maxPlayers))
	setDefault("SESSION_UNIQUE_ID", l.ID)
	setDefault("PLATFORM", strconv.Itoa(platformIDForProvider(f.profileProviderLocked(l.OwnerID))))
	setDefault("REGION_ID", fallbackRegionID)
}

func (f *facade) findLobbies(data map[string]any, viewerProvider string) []*lobby {
	lobbyType := firstString(data, "lobbyType", "type")

	f.mu.Lock()
	defer f.mu.Unlock()

	lobbies := make([]*lobby, 0, len(f.lobbies))
	hidden := 0
	for _, l := range f.lobbies {
		if !l.Open {
			hidden++
			continue
		}
		if lobbyType != "" && l.Type != lobbyType {
			continue
		}
		if f.hideBCDuplicateLocked(l, viewerProvider) {
			hidden++
			continue
		}
		clone := cloneLobby(l)
		f.enrichLobbyForBrowserLocked(clone)
		lobbies = append(lobbies, clone)
	}
	sort.Slice(lobbies, func(i, j int) bool {
		if lobbies[i].Rating != lobbies[j].Rating {
			return lobbies[i].Rating < lobbies[j].Rating
		}
		return lobbies[i].CreatedAt < lobbies[j].CreatedAt
	})
	if f.logRequests {
		log.Printf("[Lobby] find viewer=%q visible=%d hidden=%d", viewerProvider, len(lobbies), hidden)
	}
	return lobbies
}

func (f *facade) findLobbyByID(lobbyID string) *lobby {
	if l := f.lobbies[lobbyID]; l != nil {
		return l
	}
	if target, ok := f.lobbyAliases[lobbyID]; ok {
		if l := f.lobbies[target]; l != nil {
			return l
		}
	}
	trimmed := strings.TrimPrefix(lobbyID, "bc:")
	if l := f.lobbies[trimmed]; l != nil {
		return l
	}
	if target, ok := f.lobbyAliases[trimmed]; ok {
		if l := f.lobbies[target]; l != nil {
			return l
		}
	}
	return nil
}

func (f *facade) joinLobby(profileID, lobbyID string) (*lobby, bool, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()

	l := f.findLobbyByID(lobbyID)
	if l == nil {
		return nil, false, false
	}
	for _, playerID := range l.Players {
		if playerID == profileID {
			f.syncLobbyPlayerCountLocked(l)
			f.enrichLobbyForBrowserLocked(l)
			result := cloneLobby(l)
			return result, true, false
		}
	}
	if !l.Open || len(l.Players) >= l.MaxPlayers {
		return nil, false, false
	}
	l.Players = append(l.Players, profileID)
	f.syncLobbyPlayerCountLocked(l)
	f.enrichLobbyForBrowserLocked(l)
	// Track this lobby for the profile (for cleanup on RTT disconnect)
	if f.profileLobbies[profileID] == nil {
		f.profileLobbies[profileID] = make(map[string]bool)
	}
	f.profileLobbies[profileID][l.ID] = true
	result := cloneLobby(l)
	return result, true, true
}

// syncLobbyPlayerCountLocked keeps the host-reported PLAYERS metadata in sync
// with the actual membership. Some hosts never refresh it themselves, which
// leaves stale counts in the browser listing.
func (f *facade) syncLobbyPlayerCountLocked(l *lobby) {
	if l == nil {
		return
	}
	if l.Data == nil {
		l.Data = map[string]any{}
	}
	l.Data["PLAYERS"] = strconv.Itoa(len(l.Players))
}

func (f *facade) getLobby(lobbyID string) (*lobby, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()

	l := f.findLobbyByID(lobbyID)
	if l == nil {
		return nil, false
	}
	return cloneLobby(l), true
}

func (f *facade) myLobbies(profileID string) []*lobby {
	f.mu.Lock()
	defer f.mu.Unlock()

	lobbies := make([]*lobby, 0)
	for _, l := range f.lobbies {
		if l.OwnerID == profileID || contains(l.Players, profileID) {
			lobbies = append(lobbies, cloneLobby(l))
		}
	}
	return lobbies
}

func (f *facade) updateLobby(lobbyID string, data map[string]any) (*lobby, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()

	l := f.findLobbyByID(lobbyID)
	if l == nil {
		return nil, false
	}
	metadata := lobbyData(data)
	if len(metadata) == 0 {
		if key := firstString(data, "key", "metadataKey", "name"); key != "" {
			value, ok := data["value"]
			if !ok {
				value, ok = data["metadataValue"]
			}
			if ok {
				metadata = map[string]any{key: value}
			}
		}
	}
	if l.Data == nil {
		l.Data = map[string]any{}
	}
	for key, value := range normalizeLobbyMetaKeys(metadata) {
		l.Data[key] = value
	}
	if name := firstString(l.Data, "NAME", "name"); name != "" {
		l.Name = name
	}
	if mp := firstInt(l.Data, "MAX_PLAYERS", "maxPlayers"); mp > 0 {
		l.MaxPlayers = normalizeLobbyPlayers(mp)
	}
	l.Open = lobbyMetaIsOpen(l.Data)
	return cloneLobby(l), true
}

func (f *facade) removeLobbyMetadata(lobbyID string, data map[string]any) (*lobby, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()

	l := f.findLobbyByID(lobbyID)
	if l == nil {
		return nil, false
	}
	keys := stringsFrom(data, "keys", "metadataKeys", "data")
	if len(keys) == 0 {
		if key := firstString(data, "key"); key != "" {
			keys = []string{key}
		}
	}
	for _, key := range keys {
		delete(l.Data, key)
	}
	return cloneLobby(l), true
}

func (f *facade) leaveLobby(profileID, lobbyID string) {
	f.mu.Lock()
	l := f.findLobbyByID(lobbyID)
	if l == nil || !contains(l.Players, profileID) {
		f.mu.Unlock()
		return
	}

	memberName := f.defaultPlayer
	if p := f.profiles[profileID]; p != nil && p.Name != "" {
		memberName = p.Name
	}
	memberCX := f.rttCx[profileID]

	l.Players = removeString(l.Players, profileID)
	delete(f.readySent, l.ID+"|"+profileID)
	// Remove lobby from profile's tracked lobbies
	if f.profileLobbies[profileID] != nil {
		delete(f.profileLobbies[profileID], l.ID)
		if len(f.profileLobbies[profileID]) == 0 {
			delete(f.profileLobbies, profileID)
		}
	}
	if len(l.Players) == 0 {
		f.removeLobbyLocked(l, true)
		f.mu.Unlock()
		if f.logRequests {
			log.Printf("[LobbyMeta] removed lobby %s owner=%s reason=last-player-left", l.ID, l.OwnerID)
		}
		return
	}
	f.syncLobbyPlayerCountLocked(l)
	if l.OwnerID == profileID {
		// Keep the lobby alive and hand ownership to the first remaining
		// member. The relay performs its own net-id based migration; this
		// keeps the BrainCloud lobby view consistent with it.
		l.OwnerID = l.Players[0]
		l.OwnerName = f.defaultPlayer
		if p := f.profiles[l.OwnerID]; p != nil && p.Name != "" {
			l.OwnerName = p.Name
		}
	}

	snapshot := cloneLobby(l)
	f.mu.Unlock()

	member := map[string]any{
		"profileId": profileID,
		"name":      memberName,
		"cxId":      memberCX,
	}
	lobbyPayload := f.rttLobbyPayload(snapshot)
	for _, pid := range snapshot.Players {
		f.pushRTT(pid, "lobby", "MEMBER_LEFT", map[string]any{
			"lobbyId":     snapshot.ID,
			"member":      member,
			"cxId":        memberCX,
			"reason":      "LEFT_BY_CHOICE",
			"from":        map[string]any{"member": member},
			"lobby":       lobbyPayload,
			"currentTime": time.Now().UnixMilli(),
		})
	}
}

// relayMemberLeft mirrors an explicit relay disconnect into the BrainCloud
// lobby. The client leaves the relay when returning from a zone, and must be
// removed from the lobby before a later JOIN_LOBBY can establish a fresh
// session.
func (f *facade) relayMemberLeft(lobbyID, cxID string) {
	if lobbyID == "" || cxID == "" {
		return
	}

	f.mu.Lock()
	var profileID string
	for candidate, candidateCX := range f.rttCx {
		if candidateCX == cxID {
			profileID = candidate
			break
		}
	}
	f.mu.Unlock()
	if profileID == "" {
		if f.logRequests {
			log.Printf("[LobbyMeta] relay member %s not mapped to a profile", cxID)
		}
		return
	}

	f.mu.Lock()
	currentCX := f.rttCx[profileID]
	hasSocket := f.rttSockets[profileID] != nil
	f.mu.Unlock()
	if hasSocket && currentCX != "" && currentCX != cxID {
		if f.logRequests {
			log.Printf("[LobbyMeta] ignoring stale member-left profile=%s cxId=%s current=%s", profileID, cxID, currentCX)
		}
		return
	}

	f.leaveLobby(profileID, lobbyID)
}

func (f *facade) removeLobbyLocked(l *lobby, removeEntity bool) {
	if l == nil {
		return
	}
	// Clean up profileLobbies for all players in this lobby
	for _, profileID := range l.Players {
		if f.profileLobbies[profileID] != nil {
			delete(f.profileLobbies[profileID], l.ID)
			if len(f.profileLobbies[profileID]) == 0 {
				delete(f.profileLobbies, profileID)
			}
		}
	}
	for key, candidate := range f.lobbies {
		if candidate == l {
			delete(f.lobbies, key)
		}
	}
	delete(f.lobbies, l.ID)
	delete(f.lobbies, "bc:"+l.ID)
	for key, target := range f.lobbyAliases {
		if target == l.ID || key == l.ID || key == "bc:"+l.ID ||
			strings.TrimPrefix(key, "bc:") == l.ID {
			delete(f.lobbyAliases, key)
		}
	}
	for key := range f.readySent {
		if strings.HasPrefix(key, l.ID+"|") {
			delete(f.readySent, key)
		}
	}
	if removeEntity {
		if entities := f.customEntities[l.OwnerID]; entities != nil {
			delete(entities, "LobbyMeta")
			if len(entities) == 0 {
				delete(f.customEntities, l.OwnerID)
			}
		}
	}
}

func (f *facade) deleteLobby(profileID, lobbyID string) {
	f.mu.Lock()
	defer f.mu.Unlock()

	l := f.findLobbyByID(lobbyID)
	if l == nil && profileID != "" && lobbyID == "" {
		l = f.lobbyForOwnerLocked(profileID)
	}
	if l == nil {
		return
	}
	if l.OwnerID == profileID || profileID == "" {
		f.removeLobbyLocked(l, true)
		if f.logRequests {
			log.Printf("[LobbyMeta] removed lobby %s owner=%s reason=delete-lobby", l.ID, l.OwnerID)
		}
	}
}

// relayRoomClosed removes the BrainCloud lobby when the host's relay room has
// no members left. The relay id is normally the game's SESSION_UNIQUE_ID, not
// necessarily the id assigned by CREATE_LOBBY, so both are checked.
func (f *facade) relayRoomClosed(relayLobbyID string) {
	if relayLobbyID == "" {
		return
	}
	f.mu.Lock()
	l := f.findLobbyByID(relayLobbyID)
	if l == nil {
		for _, candidate := range f.lobbies {
			if firstString(candidate.Data, "SESSION_UNIQUE_ID") == relayLobbyID {
				l = candidate
				break
			}
		}
	}
	if l != nil {
		f.removeLobbyLocked(l, true)
	}
	f.mu.Unlock()
	if l != nil && f.logRequests {
		log.Printf("[LobbyMeta] removed lobby %s owner=%s reason=relay-room-closed", l.ID, l.OwnerID)
	}
}

func (f *facade) profileForSession(sessionID string) (string, string) {
	f.mu.Lock()
	defer f.mu.Unlock()

	s := f.sessions[sessionID]
	if s == nil || time.Now().After(s.ExpiresAt) {
		if sessionID != "" {
			profileID := "user-" + sessionID
			if len(sessionID) > 16 {
				profileID = "user-" + sessionID[:16]
			}
			name := f.defaultPlayer
			for _, p := range f.profiles {
				if p.Name != "" && p.Name != f.defaultPlayer {
					name = p.Name
					break
				}
			}
			p := &profile{
				ID:         profileID,
				Name:       name,
				ExternalID: profileID,
				Provider:   "Recovered",
			}
			f.profiles[profileID] = p
			f.sessions[sessionID] = &session{
				ID:        sessionID,
				ProfileID: profileID,
				Provider:  p.Provider,
				ExpiresAt: time.Now().Add(sessionTTL),
			}
			f.seen[profileID] = time.Now()
			f.persistLocked()
			return profileID, name
		}
		return "", f.defaultPlayer
	}
	p := f.profiles[s.ProfileID]
	if p == nil {
		f.seen[s.ProfileID] = time.Now()
		return s.ProfileID, f.defaultPlayer
	}
	f.seen[p.ID] = time.Now()
	return p.ID, p.Name
}

func (f *facade) findSessionID() string {
	f.mu.Lock()
	defer f.mu.Unlock()

	now := time.Now()
	for id, s := range f.sessions {
		if now.After(s.ExpiresAt) {
			delete(f.sessions, id)
		}
	}
	for id := range f.sessions {
		return id
	}
	return ""
}

func (f *facade) properties() map[string]any {
	version := `{"default":"4.2.1"}`
	bans := `{"default":{"bans":{}}}`
	disabled := `{"default":false}`
	return map[string]any{
		"CROSS_PLAY_VERSION":  map[string]any{"value": version},
		"GLOBAL_BANS":         map[string]any{"value": bans},
		"CROSS_PLAY_DISABLED": map[string]any{"value": disabled},
	}
}

func ok(data any) messageResponse {
	return messageResponse{Status: 200, Data: data}
}

func notFoundLobby() messageResponse {
	return messageResponse{
		Status:        404,
		ReasonCode:    40400,
		StatusMessage: "Lobby not found",
		Severity:      "ERROR",
	}
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(value); err != nil {
		log.Printf("encode response: %v", err)
	}
}

func decodeObject(raw json.RawMessage) map[string]any {
	if len(raw) == 0 || string(raw) == "null" {
		return map[string]any{}
	}
	var value map[string]any
	if err := json.Unmarshal(raw, &value); err == nil && value != nil {
		return value
	}
	var text string
	if err := json.Unmarshal(raw, &text); err == nil && text != "" {
		if err := json.Unmarshal([]byte(text), &value); err == nil && value != nil {
			return value
		}
	}
	return map[string]any{}
}

func lobbyData(data map[string]any) map[string]any {
	if value, ok := data["data"].(map[string]any); ok {
		return cloneMap(value)
	}
	if value, ok := data["metadata"].(map[string]any); ok {
		return cloneMap(value)
	}
	return map[string]any{}
}

func normalizeLobbyPlayers(value int) int {
	if value <= 0 {
		return defaultMaxPlayers
	}
	if value > maxLobbyPlayers {
		return maxLobbyPlayers
	}
	return value
}

// requestedMaxPlayers accepts both the BrainCloud lobby field and the game's
// numeric ServerAttribute metadata (MAX_PLAYERS). Some clients put the value
// in lobby settings or extraJson instead of the top-level method argument.
func requestedMaxPlayers(data map[string]any) (int, bool) {
	sources := []map[string]any{data}
	for _, key := range []string{"settings", "extraJson", "data", "metadata"} {
		if nested := decodeDataMap(data[key]); len(nested) > 0 {
			sources = append(sources, nested)
		}
	}
	for _, source := range sources {
		if value := firstInt(source, "MAX_PLAYERS", "maxPlayers", "max_players", "maxMembers"); value > 0 {
			return normalizeLobbyPlayers(value), true
		}
	}
	return 0, false
}

func lobbyConfiguredMaxPlayers(l *lobby) (int, bool) {
	if l == nil {
		return 0, false
	}
	if value := firstInt(l.Data, "MAX_PLAYERS", "maxPlayers", "max_players", "maxMembers"); value > 0 {
		return normalizeLobbyPlayers(value), true
	}
	if l.MaxPlayers > 0 {
		return normalizeLobbyPlayers(l.MaxPlayers), true
	}
	return 0, false
}

func cloneLobby(l *lobby) *lobby {
	if l == nil {
		return nil
	}
	players := append([]string(nil), l.Players...)
	return &lobby{
		ID:         l.ID,
		OwnerID:    l.OwnerID,
		OwnerName:  l.OwnerName,
		Name:       l.Name,
		Type:       l.Type,
		Rating:     l.Rating,
		MaxPlayers: l.MaxPlayers,
		Players:    players,
		Data:       cloneMap(l.Data),
		Open:       l.Open,
		HostIP:     l.HostIP,
		CreatedAt:  l.CreatedAt,
	}
}

func cloneMap(src map[string]any) map[string]any {
	dst := make(map[string]any, len(src))
	for key, value := range src {
		dst[key] = value
	}
	return dst
}

func firstString(data map[string]any, keys ...string) string {
	for _, key := range keys {
		value, ok := data[key]
		if !ok {
			continue
		}
		switch v := value.(type) {
		case string:
			if v != "" {
				return v
			}
		case json.Number:
			return v.String()
		case float64:
			return strconv.FormatFloat(v, 'f', -1, 64)
		}
	}
	return ""
}

func firstInt(data map[string]any, keys ...string) int {
	for _, key := range keys {
		value, ok := data[key]
		if !ok {
			continue
		}
		switch v := value.(type) {
		case float64:
			return int(v)
		case int:
			return v
		case json.Number:
			n, _ := v.Int64()
			return int(n)
		case string:
			n, _ := strconv.Atoi(v)
			return n
		}
	}
	return 0
}

func firstBool(data map[string]any, keys ...string) bool {
	return firstBoolDefault(data, false, keys...)
}

func firstBoolDefault(data map[string]any, fallback bool, keys ...string) bool {
	for _, key := range keys {
		value, ok := data[key]
		if !ok {
			continue
		}
		switch v := value.(type) {
		case bool:
			return v
		case string:
			b, _ := strconv.ParseBool(v)
			return b
		}
	}
	return fallback
}

func stringsFrom(data map[string]any, keys ...string) []string {
	for _, key := range keys {
		value, ok := data[key]
		if !ok {
			continue
		}
		switch v := value.(type) {
		case []any:
			result := make([]string, 0, len(v))
			for _, item := range v {
				if text, ok := item.(string); ok {
					result = append(result, text)
				}
			}
			return result
		case []string:
			return v
		case string:
			if v != "" {
				return []string{v}
			}
		}
	}
	return nil
}

func contains(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

func removeString(values []string, target string) []string {
	result := values[:0]
	for _, value := range values {
		if value != target {
			result = append(result, value)
		}
	}
	return result
}

func profileUUID(provider, externalID string) string {
	sum := sha256.Sum256([]byte(strings.ToLower(provider) + ":" + externalID))
	return fmt.Sprintf("%x-%x-%x-%x-%x", sum[0:4], sum[4:6], sum[6:8], sum[8:10], sum[10:16])
}

func randomHex(bytes int) string {
	buffer := make([]byte, bytes)
	if _, err := rand.Read(buffer); err != nil {
		panic(err)
	}
	return hex.EncodeToString(buffer)
}

func redactData(raw json.RawMessage) string {
	if len(raw) == 0 {
		return "{}"
	}
	var data map[string]any
	if err := json.Unmarshal(raw, &data); err != nil {
		return string(raw)
	}
	for _, key := range []string{"authenticationToken", "token", "authTicket", "serverSecret", "password"} {
		if _, ok := data[key]; ok {
			data[key] = "<redacted>"
		}
	}
	encoded, err := json.Marshal(data)
	if err != nil {
		return string(raw)
	}
	return string(encoded)
}

func env(key, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(key)); value != "" {
		return value
	}
	return fallback
}

func envInt(key string, fallback int) int {
	if val := os.Getenv(key); val != "" {
		if n, err := strconv.Atoi(strings.TrimSpace(val)); err == nil {
			return n
		}
	}
	return fallback
}

func envBool(key string, fallback bool) bool {
	if val := os.Getenv(key); val != "" {
		val = strings.ToLower(strings.TrimSpace(val))
		return val == "1" || val == "true" || val == "yes"
	}
	return fallback
}

func fileExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && !info.IsDir()
}

func (f *facade) handleStats(w http.ResponseWriter, _ *http.Request) {
	if f.nexServer != nil {
		writeJSON(w, http.StatusOK, f.nexServer.Stats())
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{
		"server":          "Nextendo-Crypt",
		"status":          "ok",
		"game_id":         f.gameID,
		"active_lobbies":  len(f.lobbies),
		"active_sessions": len(f.sessions),
		"profiles_count":  len(f.profiles),
	})
}

// handleLobbies is a read-only debugging endpoint. Run
// `curl -s http://127.0.0.1:9443/api/lobbies | jq` on the VPS to see exactly
// which metadata the facade is exposing to the lobby browser.
func (f *facade) handleLobbies(w http.ResponseWriter, _ *http.Request) {
	f.mu.Lock()
	lobbies := make([]map[string]any, 0, len(f.lobbies))
	for _, l := range f.lobbies {
		lobbies = append(lobbies, map[string]any{
			"id":         l.ID,
			"ownerId":    l.OwnerID,
			"ownerName":  l.OwnerName,
			"name":       l.Name,
			"type":       l.Type,
			"open":       l.Open,
			"players":    append([]string(nil), l.Players...),
			"maxPlayers": l.MaxPlayers,
			"hostIp":     l.HostIP,
			"createdAt":  l.CreatedAt,
			"data":       cloneMap(l.Data),
		})
	}
	entities := make(map[string]map[string]map[string]any, len(f.customEntities))
	for profileID, byType := range f.customEntities {
		entities[profileID] = make(map[string]map[string]any, len(byType))
		for entityType, data := range byType {
			entities[profileID][entityType] = cloneMap(data)
		}
	}
	f.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{
		"lobbies":         lobbies,
		"custom_entities": entities,
	})
}

func main() {
	addr := flag.String("addr", env("BC_ADDR", ":8080"), "listen address (BrainCloud + NEX Auth)")
	secureAddr := flag.String("secure-addr", env("NEXTENDO_SECURE_ADDR", ":60010"), "NEX secure server listen address")
	publicHost := flag.String("public-host", env("NEXTENDO_HOST", "127.0.0.1"), "public host for StationURL advertised to clients")
	publicPort := flag.Int("public-port", envInt("BC_PUBLIC_PORT", 0), "public HTTPS port advertised to clients (defaults to -addr port)")
	securePort := flag.Int("secure-port", envInt("NEXTENDO_SECURE_PORT", 0), "NEX secure port (defaults to port in secure-addr)")
	certFile := flag.String("cert", env("BC_TLS_CERT", os.Getenv("CERT_FILE")), "TLS certificate file")
	keyFile := flag.String("key", env("BC_TLS_KEY", os.Getenv("KEY_FILE")), "TLS private key file")
	altCertFile := flag.String("alt-cert", env("BC_ALT_CERT", ""), "extra certificate used when SNI matches -alt-host")
	altKeyFile := flag.String("alt-key", env("BC_ALT_KEY", ""), "private key for -alt-cert")
	altHost := flag.String("alt-host", env("BC_ALT_HOST", "api.braincloudservers.com"), "SNI name served by -alt-cert")
	gameID := flag.String("game-id", env("BC_GAME_ID", defaultGameID), "BrainCloud game id")
	playerName := flag.String("player-name", env("BC_DEFAULT_PLAYER", defaultPlayerName), "default player name")
	accessKey := flag.String("access-key", env("NEXTENDO_ACCESS_KEY", "3f8c5b2a"), "NEX access key")
	nexVersion := flag.Int("nex-version", envInt("NEXTENDO_NEX_VERSION", 40000), "NEX version (e.g. 40000 for 4.0.0)")
	securePassword := flag.String("secure-password", env("NEXTENDO_SECURE_PASSWORD", "nextendo-crypt-secure"), "NEX secure server password")
	accountURL := flag.String("account-url", env("NEXTENDO_ACCOUNT_URL", ""), "Nextendo account server URL")
	enableNEX := flag.Bool("enable-nex", envBool("NEXTENDO_ENABLE_NEX", true), "enable NEX server protocols alongside BrainCloud API")
	relayPort := flag.Int("relay-port", envInt("BC_RELAY_PORT", 10801), "UDP port for the BrainCloud relay server (0 disables)")
	relayHost := flag.String("relay-host", env("BC_RELAY_HOST", ""), "public relay host/IP advertised in connectData (defaults to -public-host; resolved to IPv4)")
	rttPlainAddr := flag.String("rtt-plain-addr", env("BC_RTT_PLAIN_ADDR", ""), "plain HTTP/WS listen address advertised to RTT clients (disables TLS for RTT; empty disables)")
	rttPlainHost := flag.String("rtt-plain-host", env("BC_RTT_PLAIN_HOST", ""), "public host advertised for plain RTT (defaults to -public-host)")
	rttPlainPort := flag.Int("rtt-plain-port", envInt("BC_RTT_PLAIN_PORT", 0), "public port advertised for plain RTT (defaults to -rtt-plain-addr port)")
	relayVerbose := flag.Bool("relay-verbose", envBool("BC_RELAY_VERBOSE", false), "log every relay data packet")
	logRequests := flag.Bool("log-requests", envBool("BC_LOG_REQUESTS", false), "log dispatcher and NEX requests")
	logResponses := flag.Bool("log-responses", envBool("BC_LOG_RESPONSES", false), "log dispatcher response payloads (verbose)")
	stateFile := flag.String("state", env("BC_STATE_FILE", "braincloud-facade-state.json"), "session/profile state file persisted across restarts (empty disables)")
	flag.Parse()

	if *certFile == "" && *keyFile == "" {
		if fileExists("certs/server.crt") && fileExists("certs/server.key") {
			*certFile = "certs/server.crt"
			*keyFile = "certs/server.key"
		}
	}

	f := newFacade(*gameID, *playerName, *logRequests)
	f.logResponses = *logResponses
	f.loadState(*stateFile)
	f.publicHost = *publicHost
	f.publicPort = *publicPort
	if f.publicPort == 0 {
		f.publicPort = parsePort(*addr, 443)
	}
	f.useTLS = *certFile != "" && *keyFile != ""

	f.relayPort = *relayPort
	f.relayHost = *relayHost
	advertisedHost := f.relayHost
	if advertisedHost == "" {
		advertisedHost = f.publicHost
	}
	f.relayIP = resolveRelayHost(advertisedHost)
	if f.relayIP == "" {
		f.relayIP = advertisedHost
	}
	if *relayPort > 0 {
		relay, err := NewRelayServer(*relayPort, *logRequests)
		if err != nil {
			log.Printf("WARNING: failed to start relay server on udp/%d: %v", *relayPort, err)
		} else {
			f.relay = relay
			relay.verbose = *relayVerbose
			relay.SetMemberLeftHandler(f.relayMemberLeft)
			relay.SetMemberJoinedHandler(f.relayMemberJoined)
			relay.SetRoomClosedHandler(f.relayRoomClosed)
			f.relayPort = relay.Port()
			log.Printf("brainCloud relay listening on udp/%d (advertised %s:%d)", f.relayPort, f.relayIP, f.relayPort)
		}
	}

	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			f.cleanupStaleLobbies(2 * time.Minute)
		}
	}()

	mux := http.NewServeMux()
	mux.HandleFunc("/dispatcherv2", f.handleDispatcher)
	mux.HandleFunc("/dispatcherv2/", f.handleDispatcher)
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	})
	mux.HandleFunc("/uploader", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"status": 200})
	})
	mux.HandleFunc("/downloader/", func(w http.ResponseWriter, r *http.Request) {
		if *logRequests {
			log.Printf("downloader request remote=%s method=%s path=%s", requestClientIP(r), r.Method, r.URL.RequestURI())
		}
		http.Error(w, "not found", http.StatusNotFound)
	})
	mux.HandleFunc("/api/stats", f.handleStats)
	mux.HandleFunc("/stats", f.handleStats)
	mux.HandleFunc("/api/lobbies", f.handleLobbies)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" {
			writeJSON(w, http.StatusOK, map[string]any{
				"service": "Nextendo Crypt BrainCloud & NEX Server",
				"status":  "running",
				"time":    time.Now().UnixMilli(),
			})
			return
		}
		if *logRequests {
			log.Printf("unknown request remote=%s method=%s host=%s path=%s", requestClientIP(r), r.Method, r.Host, r.URL.RequestURI())
		}
		http.NotFound(w, r)
	})

	if *enableNEX {
		nexCfg := &NexConfig{
			AccessKey:      *accessKey,
			NexVersion:     *nexVersion,
			AuthAddr:       *addr,
			SecureAddr:     *secureAddr,
			PublicHost:     *publicHost,
			SecurePort:     *securePort,
			SecurePassword: *securePassword,
			AccountURL:     *accountURL,
			CertFile:       *certFile,
			KeyFile:        *keyFile,
			RTTPlainAddr:   *rttPlainAddr,
			RTTPlainHost:   *rttPlainHost,
			RTTPlainPort:   *rttPlainPort,
			LogRequests:    *logRequests,
		}
		nexServer := NewNexFacadeServer(nexCfg, f, mux)
		f.nexServer = nexServer
		log.Printf("Starting Nextendo NEX + BrainCloud facade server...")
		log.Fatal(nexServer.Start())
	}

	server := &http.Server{
		Addr:              *addr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       90 * time.Second,
		ErrorLog:          log.Default(),
	}

	if *certFile != "" && *keyFile != "" {
		tlsConfig, err := buildTLSConfig(*certFile, *keyFile, *altCertFile, *altKeyFile, *altHost, *logRequests)
		if err != nil {
			log.Fatalf("load TLS certificates: %v", err)
		}
		server.TLSConfig = tlsConfig
		log.Printf("brainCloud facade listening on https://%s", *addr)
		if *altCertFile != "" {
			log.Printf("SNI %q served by extra certificate", *altHost)
		}
		log.Fatal(server.ListenAndServeTLS("", ""))
	}

	log.Printf("brainCloud facade listening on http://%s", *addr)
	log.Fatal(server.ListenAndServe())
}

func localIPv4() string {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return ""
	}
	for _, addr := range addrs {
		ipnet, ok := addr.(*net.IPNet)
		if !ok || ipnet.IP.IsLoopback() {
			continue
		}
		if v4 := ipnet.IP.To4(); v4 != nil {
			return v4.String()
		}
	}
	return ""
}

func buildTLSConfig(certFile, keyFile, altCertFile, altKeyFile, altHost string, logRequests bool) (*tls.Config, error) {
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, err
	}
	cfg := &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{cert},
	}
	if altCertFile != "" && altKeyFile != "" {
		alt, err := tls.LoadX509KeyPair(altCertFile, altKeyFile)
		if err != nil {
			return nil, err
		}
		cfg.GetCertificate = func(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
			if altHost != "" && strings.EqualFold(hello.ServerName, altHost) {
				return &alt, nil
			}
			return nil, nil
		}
	}
	if logRequests {
		cfg.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			log.Printf("tls client remote=%s serverName=%q", hello.Conn.RemoteAddr(), hello.ServerName)
			return nil, nil
		}
	}
	return cfg, nil
}
