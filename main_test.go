package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	nex "github.com/NextendoNetwork/nextendo-nex"
	"github.com/gorilla/websocket"
	"github.com/lxzan/gws"
)

func TestAuthenticateAndReadProperties(t *testing.T) {
	f := newFacade(defaultGameID, defaultPlayerName, false)
	auth := callDispatcher(t, f, "", "authenticationV2", "AUTHENTICATE", map[string]any{
		"authenticationType": "Nintendo",
		"externalId":         "nx-user-1",
	})
	if len(auth.Responses) != 1 {
		t.Fatalf("expected 1 response, got %d", len(auth.Responses))
	}
	authData := auth.Responses[0].Data.(map[string]any)
	sessionID, _ := authData["sessionId"].(string)
	if sessionID == "" {
		t.Fatal("expected sessionId")
	}
	if authData["profileId"] == "" {
		t.Fatal("expected profileId")
	}

	properties := callDispatcher(t, f, sessionID, "globalApp", "READ_PROPERTIES", map[string]any{})
	propertyData := properties.Responses[0].Data.(map[string]any)
	entry, ok := propertyData["CROSS_PLAY_VERSION"].(map[string]any)
	if !ok || entry["value"] == "" {
		t.Fatalf("expected CROSS_PLAY_VERSION, got %#v", propertyData)
	}

	script := callDispatcher(t, f, sessionID, "script", "RUN", map[string]any{"scriptName": "LobbyMetadata"})
	scriptData := script.Responses[0].Data.(map[string]any)
	if scriptData["success"] != true {
		t.Fatalf("expected LobbyMetadata success, got %#v", scriptData)
	}
}

func TestLobbyLifecycle(t *testing.T) {
	f := newFacade(defaultGameID, defaultPlayerName, false)
	hostSession := authenticate(t, f, "host-user")
	guestSession := authenticate(t, f, "guest-user")

	created := callDispatcher(t, f, hostSession, "lobby", "CREATE_LOBBY", map[string]any{
		"lobbyType":  "Default",
		"name":       "Dedicated",
		"maxPlayers": 4,
		"data": map[string]any{
			"net.host.udp.port": "10801",
		},
	})
	createdData := created.Responses[0].Data.(map[string]any)
	lobbyID, _ := createdData["lobbyId"].(string)
	if lobbyID == "" {
		t.Fatalf("expected lobbyId, got %#v", createdData)
	}

	found := callDispatcher(t, f, guestSession, "lobby", "FIND_LOBBY", map[string]any{"lobbyType": "Default"})
	foundData := found.Responses[0].Data.(map[string]any)
	lobbies := foundData["lobbies"].([]any)
	if len(lobbies) != 1 {
		t.Fatalf("expected 1 lobby, got %d", len(lobbies))
	}

	joined := callDispatcher(t, f, guestSession, "lobby", "JOIN_LOBBY", map[string]any{"lobbyId": lobbyID})
	joinedData := joined.Responses[0].Data.(map[string]any)
	joinedLobby := joinedData["lobby"].(map[string]any)
	players := joinedLobby["players"].([]any)
	if len(players) != 2 {
		t.Fatalf("expected 2 players, got %d", len(players))
	}

	get := callDispatcher(t, f, guestSession, "lobby", "GET_LOBBY_DATA", map[string]any{"lobbyId": lobbyID})
	getData := get.Responses[0].Data.(map[string]any)
	metadata := getData["data"].(map[string]any)
	if metadata["net.host.udp.port"] != "10801" {
		t.Fatalf("unexpected lobby metadata: %#v", metadata)
	}
}

func TestLobbyPlayerCountTracksJoinLeaveRejoin(t *testing.T) {
	f := newFacade(defaultGameID, defaultPlayerName, false)
	hostSession := authenticate(t, f, "host-user")
	guestSession := authenticate(t, f, "guest-user")

	created := callDispatcher(t, f, hostSession, "lobby", "CREATE_LOBBY", map[string]any{
		"lobbyType": "Default",
		"name":      "Dedicated",
	})
	lobbyID := created.Responses[0].Data.(map[string]any)["lobbyId"].(string)

	playerCount := func() string {
		got := callDispatcher(t, f, hostSession, "lobby", "GET_LOBBY_DATA", map[string]any{"lobbyId": lobbyID})
		return got.Responses[0].Data.(map[string]any)["data"].(map[string]any)["PLAYERS"].(string)
	}

	if got := playerCount(); got != "1" {
		t.Fatalf("expected PLAYERS 1 after create, got %q", got)
	}
	callDispatcher(t, f, guestSession, "lobby", "JOIN_LOBBY", map[string]any{"lobbyId": lobbyID})
	if got := playerCount(); got != "2" {
		t.Fatalf("expected PLAYERS 2 after join, got %q", got)
	}
	callDispatcher(t, f, guestSession, "lobby", "LEAVE_LOBBY", map[string]any{"lobbyId": lobbyID})
	if got := playerCount(); got != "1" {
		t.Fatalf("expected PLAYERS 1 after leave, got %q", got)
	}
	guestProfile, _ := f.profileForSession(guestSession)
	f.mu.Lock()
	if f.readySent[lobbyID+"|"+guestProfile] {
		f.mu.Unlock()
		t.Fatal("expected leaving player ROOM_READY state to be cleared")
	}
	f.mu.Unlock()
	callDispatcher(t, f, guestSession, "lobby", "JOIN_LOBBY", map[string]any{"lobbyId": lobbyID})
	if got := playerCount(); got != "2" {
		t.Fatalf("expected PLAYERS 2 after rejoin, got %q", got)
	}
}

func TestRelayMemberLeftRemovesLobbyMembership(t *testing.T) {
	f := newFacade(defaultGameID, defaultPlayerName, false)
	hostSession := authenticate(t, f, "host-user")
	guestSession := authenticate(t, f, "guest-user")

	created := callDispatcher(t, f, hostSession, "lobby", "CREATE_LOBBY", map[string]any{
		"lobbyType":  "Default",
		"name":       "Dedicated",
		"maxPlayers": 4,
	})
	lobbyID := created.Responses[0].Data.(map[string]any)["lobbyId"].(string)
	callDispatcher(t, f, guestSession, "lobby", "JOIN_LOBBY", map[string]any{
		"lobbyId": lobbyID,
	})
	guestProfile, _ := f.profileForSession(guestSession)
	f.mu.Lock()
	guestCX := "0:" + guestProfile + ":guest"
	f.rttCx[guestProfile] = guestCX
	f.mu.Unlock()

	f.relayMemberLeft(lobbyID, guestCX)

	f.mu.Lock()
	lobby := f.findLobbyByID(lobbyID)
	stillPresent := lobby != nil && contains(lobby.Players, guestProfile)
	f.mu.Unlock()
	if stillPresent {
		t.Fatal("relay disconnect must remove the guest from BrainCloud lobby membership")
	}

}

func TestRTTLobbyPayloadIncludesSessionMetadata(t *testing.T) {
	f := newFacade(defaultGameID, defaultPlayerName, false)
	l := &lobby{
		ID:        "lobby-1",
		OwnerID:   "host",
		Players:   []string{"host", "guest"},
		Data:      map[string]any{"MODE": "SingleZone", "SESSION_UNIQUE_ID": "session-1"},
		CreatedAt: 123,
		Open:      true,
	}

	payload := f.rttLobbyPayload(l)
	if payload["isOpen"] != true || payload["createdAt"] != int64(123) {
		t.Fatalf("expected lobby state in RTT payload, got %#v", payload)
	}
	data, ok := payload["data"].(map[string]any)
	if !ok || data["SESSION_UNIQUE_ID"] != "session-1" || data["MODE"] != "SingleZone" {
		t.Fatalf("expected session metadata in RTT payload, got %#v", payload["data"])
	}
	players, ok := payload["players"].([]string)
	if !ok || len(players) != 2 {
		t.Fatalf("expected players in RTT payload, got %#v", payload["players"])
	}
}

func TestStartedLobbyCanBeJoinedWithSessionMetadata(t *testing.T) {
	f := newFacade(defaultGameID, defaultPlayerName, false)
	hostSession := authenticate(t, f, "started-host")
	guestSession := authenticate(t, f, "started-guest")

	created := callDispatcher(t, f, hostSession, "lobby", "CREATE_LOBBY", map[string]any{
		"lobbyType": "Default",
		"name":      "Started",
	})
	lobbyID := created.Responses[0].Data.(map[string]any)["lobbyId"].(string)
	callDispatcher(t, f, hostSession, "customEntity", "UPDATE_SINGLETON", map[string]any{
		"entityType": "LobbyMeta",
		"dataJson": map[string]any{
			"LOBBY_VISIBILITY": "2",
			"MODE":             "Lobby",
			"LEVEL":            "lobby",
		},
	})
	callDispatcher(t, f, hostSession, "customEntity", "UPDATE_SINGLETON", map[string]any{
		"entityType": "LobbyMeta",
		"dataJson": map[string]any{
			"MODE":    "SingleZone",
			"LEVEL":   "1-1",
			"PLAYERS": "1",
		},
	})
	metaResponse := callDispatcher(t, f, hostSession, "customEntity", "UPDATE_SINGLETON", map[string]any{
		"entityType": "LobbyMeta",
		"dataJson": map[string]any{
			"MODE":    "SingleZone",
			"LEVEL":   "1-1",
			"PLAYERS": "1",
		},
	})
	metaData := metaResponse.Responses[0].Data.(map[string]any)["data"].(map[string]any)
	if metaData["SESSION_UNIQUE_ID"] != lobbyID {
		t.Fatalf("metadata update dropped session unique id: %#v", metaData)
	}

	guestProfile, _ := f.profileForSession(guestSession)
	joined, ok, added := f.joinLobby(guestProfile, lobbyID)
	if !ok {
		t.Fatal("expected joining started lobby to succeed")
	}
	if !added {
		t.Fatal("expected joining started lobby to add the guest")
	}
	if joined.Data["SESSION_UNIQUE_ID"] != lobbyID {
		t.Fatalf("expected session unique id %q, got %#v", lobbyID, joined.Data["SESSION_UNIQUE_ID"])
	}
	if joined.Data["MODE"] != "SingleZone" || joined.Data["LEVEL"] != "1-1" {
		t.Fatalf("expected active match metadata, got %#v", joined.Data)
	}
	response := f.handleLobby(guestSession, "JOIN_LOBBY", map[string]any{"lobbyId": "bc:" + lobbyID}, "127.0.0.1")
	responseData := response.Data.(map[string]any)
	responseLobby := responseData["lobby"].(*lobby)
	responseMetadata := responseLobby.Data
	if responseMetadata["SESSION_UNIQUE_ID"] != lobbyID {
		t.Fatalf("JOIN_LOBBY response omitted session unique id: %#v", responseMetadata)
	}

	callDispatcher(t, f, hostSession, "customEntity", "UPDATE_SINGLETON", map[string]any{
		"entityType": "LobbyMeta",
		"dataJson": map[string]any{
			"MODE":  "Lobby",
			"LEVEL": "lobby",
		},
	})
	rejoined := callDispatcher(t, f, guestSession, "lobby", "JOIN_LOBBY", map[string]any{"lobbyId": lobbyID})
	if rejoined.Responses[0].Status != 200 {
		t.Fatalf("expected reopened lobby to accept join, got %#v", rejoined.Responses[0])
	}
}

func TestFindLobbiesHidesPCHostedBCFromDesktop(t *testing.T) {
	f := newFacade(defaultGameID, defaultPlayerName, false)
	steamHost := authenticateProvider(t, f, "Steam", "steam-host")
	steamViewer := authenticateProvider(t, f, "Steam", "steam-viewer")
	nxViewer := authenticateProvider(t, f, "Nintendo", "nx-viewer")

	created := callDispatcher(t, f, steamHost, "lobby", "CREATE_LOBBY", map[string]any{
		"lobbyType":  "Default",
		"name":       "Crossplay",
		"maxPlayers": 8,
		"data": map[string]any{
			"NAME":             "Crossplay",
			"MAX_PLAYERS":      "8",
			"PLATFORM_LOCK":    "0",
			"LOBBY_VISIBILITY": "2",
		},
	})
	if created.Responses[0].Status != 200 {
		t.Fatalf("create lobby failed: %+v", created)
	}

	steamFound := callDispatcher(t, f, steamViewer, "lobby", "FIND_LOBBIES", map[string]any{"lobbyType": "Default"})
	steamLobbies := steamFound.Responses[0].Data.(map[string]any)["lobbies"].([]any)
	if len(steamLobbies) != 0 {
		t.Fatalf("expected PC-hosted BC lobby to be hidden from Steam viewer, got %d", len(steamLobbies))
	}

	nxFound := callDispatcher(t, f, nxViewer, "lobby", "FIND_LOBBIES", map[string]any{"lobbyType": "Default"})
	nxLobbies := nxFound.Responses[0].Data.(map[string]any)["lobbies"].([]any)
	if len(nxLobbies) != 1 {
		t.Fatalf("expected BC lobby for Nintendo viewer, got %d", len(nxLobbies))
	}
	data := nxLobbies[0].(map[string]any)["data"].(map[string]any)
	if data["MODE"] != "Lobby" || data["LEVEL"] != "lobby" {
		t.Fatalf("expected browser defaults, got %#v", data)
	}
	if data["SESSION_UNIQUE_ID"] == "" || data["SESSION_UNIQUE_ID"] == nil {
		t.Fatalf("expected session unique id, got %#v", data)
	}
	if data["PLAYERS"] != "1" || data["PLATFORM"] != "1" || data["VERSION"] != "4.2.1" {
		t.Fatalf("expected filled metadata, got %#v", data)
	}
}

func TestFindLobbiesKeepsSwitchHostVisibleToDesktop(t *testing.T) {
	f := newFacade(defaultGameID, defaultPlayerName, false)
	nxHost := authenticateProvider(t, f, "Nintendo", "nx-host")
	steamViewer := authenticateProvider(t, f, "Steam", "steam-viewer")

	callDispatcher(t, f, nxHost, "lobby", "CREATE_LOBBY", map[string]any{
		"lobbyType":  "Default",
		"name":       "Switch",
		"maxPlayers": 8,
		"data": map[string]any{
			"NAME":             "Switch",
			"MAX_PLAYERS":      "8",
			"PLATFORM_LOCK":    "0",
			"LOBBY_VISIBILITY": "2",
		},
	})

	found := callDispatcher(t, f, steamViewer, "lobby", "FIND_LOBBIES", map[string]any{"lobbyType": "Default"})
	lobbies := found.Responses[0].Data.(map[string]any)["lobbies"].([]any)
	if len(lobbies) != 1 {
		t.Fatalf("expected Switch-hosted BC lobby, got %d", len(lobbies))
	}
	data := lobbies[0].(map[string]any)["data"].(map[string]any)
	if data["PLATFORM"] != "5" {
		t.Fatalf("expected Nintendo platform id, got %#v", data)
	}
}

func authenticate(t *testing.T, f *facade, externalID string) string {
	t.Helper()
	return authenticateProvider(t, f, "Nintendo", externalID)
}

func authenticateProvider(t *testing.T, f *facade, provider, externalID string) string {
	t.Helper()
	auth := callDispatcher(t, f, "", "authenticationV2", "AUTHENTICATE", map[string]any{
		"authenticationType": provider,
		"externalId":         externalID,
	})
	data := auth.Responses[0].Data.(map[string]any)
	sessionID, _ := data["sessionId"].(string)
	if sessionID == "" {
		t.Fatal("expected sessionId")
	}
	return sessionID
}

func callDispatcher(t *testing.T, f *facade, sessionID, service, operation string, data map[string]any) dispatcherResponse {
	t.Helper()
	rawData, err := json.Marshal(data)
	if err != nil {
		t.Fatal(err)
	}
	payload := map[string]any{
		"packetId":  1,
		"sessionId": sessionID,
		"gameId":    defaultGameID,
		"messages": []any{
			map[string]any{
				"service":   service,
				"operation": operation,
				"data":      json.RawMessage(rawData),
			},
		},
	}
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/dispatcherv2", bytes.NewReader(body))
	recorder := httptest.NewRecorder()
	f.handleDispatcher(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("unexpected status %d: %s", recorder.Code, recorder.Body.String())
	}
	var response dispatcherResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if len(response.Responses) == 0 {
		t.Fatal("expected responses")
	}
	if response.Responses[0].Status != 200 {
		t.Fatalf("unexpected response status %d: %s", response.Responses[0].Status, recorder.Body.String())
	}
	return response
}

func TestNextendoJWTAuthentication(t *testing.T) {
	f := newFacade(defaultGameID, defaultPlayerName, false)

	header := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"RS256","typ":"JWT"}`))
	payload := base64.RawURLEncoding.EncodeToString([]byte(`{"sub":"0100123456789abc","username":"NextendoHero","nnex":"nx2.testtoken123"}`))
	jwt := header + "." + payload + ".fakesig"

	auth := callDispatcher(t, f, "", "authenticationV2", "AUTHENTICATE", map[string]any{
		"authenticationType":  "Nintendo",
		"authenticationToken": jwt,
	})
	if len(auth.Responses) != 1 {
		t.Fatalf("expected 1 response, got %d", len(auth.Responses))
	}
	authData := auth.Responses[0].Data.(map[string]any)
	if authData["playerName"] != "NextendoHero" {
		t.Fatalf("expected playerName NextendoHero, got %v", authData["playerName"])
	}
	if authData["externalId"] != "0100123456789abc" {
		t.Fatalf("expected externalId 0100123456789abc, got %v", authData["externalId"])
	}
}

func TestNEXServerWebSocketSmoke(t *testing.T) {
	f := newFacade(defaultGameID, defaultPlayerName, false)
	mux := http.NewServeMux()
	mux.HandleFunc("/dispatcherv2", f.handleDispatcher)

	cfg := &NexConfig{
		AccessKey:  "3f8c5b2a",
		NexVersion: 40000,
		PublicHost: "127.0.0.1",
		SecurePort: 60010,
	}
	nexSrv := NewNexFacadeServer(cfg, f, mux)

	ts := httptest.NewServer(nexSrv.authServer.Handler())
	defer ts.Close()

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http")
	client, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer client.Close()

	synPacket := &nex.Packet{
		Type:         nex.PacketSYN,
		Flags:        nex.FlagNeedACK,
		SourceType:   1,
		DestType:     2,
		MinorVersion: 5,
	}
	if err := client.WriteMessage(websocket.BinaryMessage, nex.EncodePacket(synPacket)); err != nil {
		t.Fatalf("write SYN: %v", err)
	}

	_, data, err := client.ReadMessage()
	if err != nil {
		t.Fatalf("read SYN+ACK: %v", err)
	}
	packets, _, err := nex.DecodePackets(data)
	if err != nil || len(packets) == 0 {
		t.Fatalf("decode packet: %v (packets=%d)", err, len(packets))
	}
	resp := packets[0]
	if resp.Type != nex.PacketSYN || !resp.HasFlag(nex.FlagACK) || len(resp.ConnectionSig) != 16 {
		t.Fatalf("expected SYN+ACK with signature, got %+v", resp)
	}
}

func TestNEXAuthAndSecureStation(t *testing.T) {
	f := newFacade(defaultGameID, defaultPlayerName, false)
	cfg := &NexConfig{
		AccessKey:      "3f8c5b2a",
		NexVersion:     40000,
		PublicHost:     "192.168.1.50",
		SecurePort:     60015,
		SecurePID:      2,
		SecurePassword: "testpassword",
		ServerName:     "Nextendo-Crypt",
	}
	nexSrv := NewNexFacadeServer(cfg, f, nil)

	handler, ok := nexSrv.authEndpoint.Handler(nex.ProtocolTicketGranting)
	if !ok {
		t.Fatal("TicketGranting handler not registered")
	}

	s := nexSrv.authEndpoint.Settings
	reqBody := nex.NewStreamOut(s)
	reqBody.String("PlayerNextendo")
	req := nex.NewRMCRequest(s, nex.ProtocolTicketGranting, nex.MethodLoginEx, 1, reqBody.Bytes())

	resp := handler(nil, req)
	if resp == nil || resp.IsError {
		t.Fatalf("LoginEx failed: %+v", resp)
	}

	in := nex.NewStreamIn(resp.Body, s)
	retval := in.U32()
	pid := in.PID()
	ticket := in.Buffer()
	var rvcd nex.RVConnectionData
	in.Extract(&rvcd)
	serverName := in.String()

	if retval != nex.ResultCoreUnknown {
		t.Fatalf("expected success retval %#x, got %#x", nex.ResultCoreUnknown, retval)
	}
	if pid == 0 || len(ticket) == 0 {
		t.Fatalf("invalid ticket response: pid=%d ticketLen=%d", pid, len(ticket))
	}
	if serverName != "Nextendo-Crypt" {
		t.Fatalf("expected server name Nextendo-Crypt, got %q", serverName)
	}
	if rvcd.MainStation.GetInt("port") != 60015 || rvcd.MainStation.Get("address") != "192.168.1.50" {
		t.Fatalf("unexpected station: %s", rvcd.MainStation)
	}
}

func TestNEXCustomHTTPDispatch(t *testing.T) {
	f := newFacade(defaultGameID, defaultPlayerName, false)
	mux := http.NewServeMux()
	mux.HandleFunc("/dispatcherv2", f.handleDispatcher)
	mux.HandleFunc("/api/stats", f.handleStats)

	cfg := &NexConfig{
		AccessKey:  "3f8c5b2a",
		NexVersion: 40000,
		PublicHost: "127.0.0.1",
		SecurePort: 60010,
	}
	nexSrv := NewNexFacadeServer(cfg, f, mux)
	f.nexServer = nexSrv

	ts := httptest.NewServer(nexSrv.authServer.Handler())
	defer ts.Close()

	// Call BrainCloud dispatcher through NEX CustomHTTPHandler
	payload := map[string]any{
		"packetId":  1,
		"sessionId": "",
		"gameId":    defaultGameID,
		"messages": []any{
			map[string]any{
				"service":   "authenticationV2",
				"operation": "AUTHENTICATE",
				"data": map[string]any{
					"authenticationType": "Nintendo",
					"externalId":         "nx-custom-1",
				},
			},
		},
	}
	body, _ := json.Marshal(payload)
	resp, err := http.Post(ts.URL+"/dispatcherv2", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("POST /dispatcherv2: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected status 200, got %d", resp.StatusCode)
	}
	var dispResp dispatcherResponse
	if err := json.NewDecoder(resp.Body).Decode(&dispResp); err != nil {
		t.Fatalf("decode dispatcher response: %v", err)
	}
	if len(dispResp.Responses) != 1 || dispResp.Responses[0].Status != 200 {
		t.Fatalf("unexpected dispatcher response: %+v", dispResp)
	}

	// Call /api/stats through NEX CustomHTTPHandler
	statsResp, err := http.Get(ts.URL + "/api/stats")
	if err != nil {
		t.Fatalf("GET /api/stats: %v", err)
	}
	defer statsResp.Body.Close()

	if statsResp.StatusCode != http.StatusOK {
		t.Fatalf("expected status 200, got %d", statsResp.StatusCode)
	}
	var stats map[string]any
	if err := json.NewDecoder(statsResp.Body).Decode(&stats); err != nil {
		t.Fatalf("decode stats: %v", err)
	}
	if stats["server"] != "Nextendo-Crypt" || stats["status"] != "ok" {
		t.Fatalf("unexpected stats: %+v", stats)
	}
}

func TestStatsEndpoint(t *testing.T) {
	f := newFacade(defaultGameID, defaultPlayerName, false)
	cfg := &NexConfig{
		AccessKey:  "3f8c5b2a",
		NexVersion: 40000,
		PublicHost: "127.0.0.1",
		SecurePort: 60010,
		ServerName: "Nextendo-Crypt",
	}
	nexSrv := NewNexFacadeServer(cfg, f, nil)
	f.nexServer = nexSrv

	req := httptest.NewRequest(http.MethodGet, "/api/stats", nil)
	rec := httptest.NewRecorder()
	f.handleStats(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}

	var stats map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &stats); err != nil {
		t.Fatalf("decode stats: %v", err)
	}
	if stats["status"] != "ok" || stats["server"] != "Nextendo-Crypt" {
		t.Fatalf("unexpected stats: %+v", stats)
	}
}

func TestRTTRegistrationPlainEndpoint(t *testing.T) {
	f := newFacade(defaultGameID, defaultPlayerName, false)
	f.publicHost = "crypt.mario638.es"
	f.publicPort = 443
	f.rttPlainPort = 10802

	session := authenticate(t, f, "44be080c7cdedc07")
	f.mu.Lock()
	f.sessions[session].Provider = "Steam"
	f.mu.Unlock()

	resp := callDispatcher(t, f, session, "rttRegistration", "REQUEST_CLIENT_CONNECTION", nil)
	data := resp.Responses[0].Data.(map[string]any)
	ep := data["endpoints"].([]any)[0].(map[string]any)

	if ep["protocol"] != "ws" || ep["host"] != "crypt.mario638.es" {
		t.Fatalf("unexpected endpoint: %+v", ep)
	}
	if ep["ssl"] != false {
		t.Fatalf("expected ssl=false, got %+v", ep["ssl"])
	}
	port, ok := ep["port"].(float64)
	if !ok || int(port) != 10802 {
		t.Fatalf("expected port 10802, got %+v", ep["port"])
	}
}

func TestRTTRegistrationNintendoKeepsTLS(t *testing.T) {
	f := newFacade(defaultGameID, defaultPlayerName, false)
	f.publicHost = "crypt.mario638.es"
	f.publicPort = 443
	f.rttPlainPort = 10802

	session := authenticate(t, f, "44be080c7cdedc07")
	resp := callDispatcher(t, f, session, "rttRegistration", "REQUEST_CLIENT_CONNECTION", nil)
	data := resp.Responses[0].Data.(map[string]any)
	ep := data["endpoints"].([]any)[0].(map[string]any)

	if ep["ssl"] != true {
		t.Fatalf("expected ssl=true for Nintendo, got %+v", ep)
	}
	port, ok := ep["port"].(float64)
	if !ok || int(port) != 443 {
		t.Fatalf("expected port 443, got %+v", ep["port"])
	}
}

func TestRTTRegistrationNintendoVariantKeepsTLS(t *testing.T) {
	f := newFacade(defaultGameID, defaultPlayerName, false)
	f.publicHost = "crypt.mario638.es"
	f.publicPort = 443
	f.rttPlainPort = 10802

	session := authenticate(t, f, "44be080c7cdedc07")
	f.mu.Lock()
	f.sessions[session].Provider = "NintendoAccount"
	f.mu.Unlock()

	resp := callDispatcher(t, f, session, "rttRegistration", "REQUEST_CLIENT_CONNECTION", nil)
	data := resp.Responses[0].Data.(map[string]any)
	ep := data["endpoints"].([]any)[0].(map[string]any)

	if ep["ssl"] != true {
		t.Fatalf("expected ssl=true for NintendoAccount, got %+v", ep)
	}
	port, ok := ep["port"].(float64)
	if !ok || int(port) != 443 {
		t.Fatalf("expected port 443, got %+v", ep["port"])
	}
}

func rttEndpointFor(t *testing.T, provider string) map[string]any {
	t.Helper()
	f := newFacade(defaultGameID, defaultPlayerName, false)
	f.publicHost = "crypt.mario638.es"
	f.publicPort = 443
	f.rttPlainPort = 10802

	session := authenticate(t, f, "44be080c7cdedc07")
	if provider != "" {
		f.mu.Lock()
		f.sessions[session].Provider = provider
		f.mu.Unlock()
	}
	resp := callDispatcher(t, f, session, "rttRegistration", "REQUEST_CLIENT_CONNECTION", nil)
	data := resp.Responses[0].Data.(map[string]any)
	return data["endpoints"].([]any)[0].(map[string]any)
}

func TestRTTRegistrationPlainAllGivesNintendoThePlainEndpoint(t *testing.T) {
	t.Setenv("BC_RTT_PLAIN_ALL", "1")
	ep := rttEndpointFor(t, "NintendoAccount")
	port, ok := ep["port"].(float64)
	if ep["ssl"] != false || !ok || int(port) != 10802 {
		t.Fatalf("expected plain endpoint on 10802 for Nintendo with BC_RTT_PLAIN_ALL=1, got %+v", ep)
	}
}

func TestRTTRegistrationSSLPortOnlyAffectsNintendo(t *testing.T) {
	t.Setenv("BC_RTT_SSL_PORT", "10803")

	nintendo := rttEndpointFor(t, "NintendoAccount")
	port, ok := nintendo["port"].(float64)
	if nintendo["ssl"] != true || !ok || int(port) != 10803 {
		t.Fatalf("expected wss on 10803 for Nintendo, got %+v", nintendo)
	}

	steam := rttEndpointFor(t, "Steam")
	port, ok = steam["port"].(float64)
	if steam["ssl"] != false || !ok || int(port) != 10802 {
		t.Fatalf("Steam must keep the plain endpoint on 10802, got %+v", steam)
	}
}

func TestRTTRegistrationSSLPortIgnoresInvalidValues(t *testing.T) {
	for _, bad := range []string{"abc", "0", "70000", "-1"} {
		t.Setenv("BC_RTT_SSL_PORT", bad)
		ep := rttEndpointFor(t, "NintendoAccount")
		port, ok := ep["port"].(float64)
		if ep["ssl"] != true || !ok || int(port) != 443 {
			t.Fatalf("BC_RTT_SSL_PORT=%q must be ignored (expected the default 443/ssl), got %+v", bad, ep)
		}
	}
}

func TestCustomEntityAndLobbyDiscovery(t *testing.T) {
	f := newFacade(defaultGameID, defaultPlayerName, false)
	f.publicHost = "192.168.1.102"
	f.publicPort = 443

	hostSession := authenticate(t, f, "44be080c7cdedc07")

	// Host updates name to mario638
	callDispatcher(t, f, hostSession, "playerState", "UPDATE_NAME", map[string]any{
		"playerName": "mario638",
	})

	// Host calls rttRegistration REQUEST_CLIENT_CONNECTION
	rttResp := callDispatcher(t, f, hostSession, "rttRegistration", "REQUEST_CLIENT_CONNECTION", nil)
	rttData := rttResp.Responses[0].Data.(map[string]any)
	endpoints := rttData["endpoints"].([]any)
	if len(endpoints) == 0 {
		t.Fatal("expected RTT endpoints")
	}
	ep0 := endpoints[0].(map[string]any)
	if ep0["protocol"] != "ws" || ep0["host"] != "192.168.1.102" {
		t.Fatalf("unexpected endpoint: %+v", ep0)
	}

	// Host calls customEntity UPDATE_SINGLETON with LobbyMeta
	upResp := callDispatcher(t, f, hostSession, "customEntity", "UPDATE_SINGLETON", map[string]any{
		"entityType": "LobbyMeta",
		"dataJson": map[string]any{
			"LOBBY_VISIBILITY": "2",
			"NAME":             "Principante",
			"PASSWORD":         "0",
			"PLATFORM_LOCK":    "0",
		},
		"timeToLive": 3600000,
		"version":    -1,
	})
	if upResp.Responses[0].Status != 200 {
		t.Fatalf("UPDATE_SINGLETON failed: %+v", upResp)
	}

	// Joiner authenticates and queries LobbyMetadata
	joinerSession := authenticate(t, f, "joiner-971fbe")
	metaResp := callDispatcher(t, f, joinerSession, "script", "RUN", map[string]any{
		"scriptName": "LobbyMetadata",
		"scriptData": map[string]any{},
	})
	if metaResp.Responses[0].Status != 200 {
		t.Fatalf("LobbyMetadata failed: %+v", metaResp)
	}

	data := metaResp.Responses[0].Data.(map[string]any)
	respMap := data["response"].(map[string]any)
	lobbiesByRating := respMap["lobbiesByRating"].(map[string]any)
	rating0 := lobbiesByRating["0"].([]any)
	if len(rating0) != 1 {
		t.Fatalf("expected 1 lobby found, got %d", len(rating0))
	}

	foundLobby := rating0[0].(map[string]any)
	if foundLobby["name"] != "Principante" {
		t.Fatalf("expected lobby name Principante, got %v", foundLobby["name"])
	}
	owner := foundLobby["owner"].(map[string]any)
	if owner["name"] != "mario638" {
		t.Fatalf("expected owner name mario638, got %v", owner["name"])
	}
	metadata := foundLobby["metadata"].(map[string]any)
	if metadata["LOBBY_VISIBILITY"] != "2" {
		t.Fatalf("expected visibility 2, got %v", metadata["LOBBY_VISIBILITY"])
	}
	if metadata["MODE"] != "Lobby" || metadata["LEVEL"] != "lobby" {
		t.Fatalf("expected browser defaults, got %#v", metadata)
	}
	if metadata["connectString"] == "" {
		t.Fatal("expected connectString to be set")
	}
}

func TestLobbyMetadataMergeAndRelayRegion(t *testing.T) {
	f := newFacade(defaultGameID, defaultPlayerName, false)
	f.publicHost = "crypt.mario638.es"
	f.relayIP = "213.165.70.91"

	hostSession := authenticate(t, f, "44be080c7cdedc07")
	callDispatcher(t, f, hostSession, "customEntity", "UPDATE_SINGLETON", map[string]any{
		"entityType": "LobbyMeta",
		"dataJson": map[string]any{
			"LOBBY_VISIBILITY": "2",
			"NAME":             "Principante",
			"MODE":             "1",
			"LEVEL":            "2",
			"PLAYERS":          "1",
		},
	})
	callDispatcher(t, f, hostSession, "customEntity", "UPDATE_SINGLETON", map[string]any{
		"entityType": "LobbyMeta",
		"dataJson": map[string]any{
			"NAME":    "Principante",
			"PLAYERS": "2",
		},
	})

	f.mu.Lock()
	for _, l := range f.lobbies {
		l.HostIP = "83.56.229.185"
	}
	f.mu.Unlock()

	joinerSession := authenticate(t, f, "joiner-971fbe")
	metaResp := callDispatcher(t, f, joinerSession, "script", "RUN", map[string]any{"scriptName": "LobbyMetadata"})
	metaData := metaResp.Responses[0].Data.(map[string]any)
	response := metaData["response"].(map[string]any)
	lobbies := response["lobbiesByRating"].(map[string]any)["0"].([]any)
	metadata := lobbies[0].(map[string]any)["metadata"].(map[string]any)

	if metadata["MODE"] != "1" || metadata["LEVEL"] != "2" || metadata["PLAYERS"] != "1" {
		t.Fatalf("metadata was not merged: %#v", metadata)
	}
	if metadata["REGION_ID"] != fallbackRegionID {
		t.Fatalf("expected relay region, got %#v", metadata["REGION_ID"])
	}
	if metadata["connectString"] != "213.165.70.91:10801" {
		t.Fatalf("expected relay connectString, got %#v", metadata["connectString"])
	}
	if metadata["net.host.udp.ip"] != "213.165.70.91" {
		t.Fatalf("expected relay UDP host, got %#v", metadata["net.host.udp.ip"])
	}

	regionsResp := callDispatcher(t, f, joinerSession, "lobby", "GET_REGIONS_FOR_LOBBIES", map[string]any{
		"lobbyTypes": []any{"Default"},
	})
	regionsData := regionsResp.Responses[0].Data.(map[string]any)
	pingData := regionsData["regionPingData"].(map[string]any)
	fallback, ok := pingData[fallbackRegionID].(map[string]any)
	if !ok || fallback["target"] == "" || fallback["type"] != "PING" {
		t.Fatalf("expected relay ping target: %#v", pingData)
	}
}

func TestLobbyMetaUpdatePreservesCreateLobbyData(t *testing.T) {
	f := newFacade(defaultGameID, defaultPlayerName, false)
	hostSession := authenticate(t, f, "host-user")

	const mods = "Amplified:4.0.0;Synchrony:4.0.0"
	created := callDispatcher(t, f, hostSession, "lobby", "CREATE_LOBBY", map[string]any{
		"lobbyType": "Default",
		"name":      "Switch",
		"data": map[string]any{
			"MODS":              mods,
			"MAX_PLAYERS":       "8",
			"SESSION_UNIQUE_ID": "relay-room-1",
		},
	})
	lobbyID := created.Responses[0].Data.(map[string]any)["lobbyId"].(string)

	callDispatcher(t, f, hostSession, "customEntity", "UPDATE_SINGLETON", map[string]any{
		"entityType": "LobbyMeta",
		"dataJson": map[string]any{
			"NAME":             "Switch",
			"LOBBY_VISIBILITY": "2",
			"PLATFORM_LOCK":    "0",
		},
	})

	got := callDispatcher(t, f, hostSession, "lobby", "GET_LOBBY_DATA", map[string]any{"lobbyId": lobbyID})
	lobbyData := got.Responses[0].Data.(map[string]any)["data"].(map[string]any)
	if lobbyData["MODS"] != mods {
		t.Fatalf("CREATE_LOBBY MODS was lost after LobbyMeta update: %#v", lobbyData)
	}
	if lobbyData["SESSION_UNIQUE_ID"] != "relay-room-1" {
		t.Fatalf("CREATE_LOBBY session id was lost after LobbyMeta update: %#v", lobbyData)
	}

	metaResp := callDispatcher(t, f, hostSession, "script", "RUN", map[string]any{"scriptName": "LobbyMetadata"})
	metaData := metaResp.Responses[0].Data.(map[string]any)
	lobbies := metaData["response"].(map[string]any)["lobbiesByRating"].(map[string]any)["0"].([]any)
	metadata := lobbies[0].(map[string]any)["metadata"].(map[string]any)
	if metadata["MODS"] != mods {
		t.Fatalf("browser metadata is missing MODS: %#v", metadata)
	}
}

func TestCreateLobbyDefaultsToGameMaxPlayers(t *testing.T) {
	f := newFacade(defaultGameID, defaultPlayerName, false)
	hostSession := authenticate(t, f, "host-user")

	created := callDispatcher(t, f, hostSession, "lobby", "CREATE_LOBBY", map[string]any{
		"lobbyType": "Default",
		"name":      "Switch",
	})
	lobbyData := created.Responses[0].Data.(map[string]any)["lobby"].(map[string]any)
	if got := lobbyData["maxPlayers"].(float64); got != defaultMaxPlayers {
		t.Fatalf("expected default maxPlayers %d, got %v", defaultMaxPlayers, got)
	}

	metaResp := callDispatcher(t, f, hostSession, "script", "RUN", map[string]any{"scriptName": "LobbyMetadata"})
	metaData := metaResp.Responses[0].Data.(map[string]any)
	metadata := metaData["response"].(map[string]any)["lobbiesByRating"].(map[string]any)["0"].([]any)[0].(map[string]any)["metadata"].(map[string]any)
	if metadata["MAX_PLAYERS"] != "4" {
		t.Fatalf("expected browser MAX_PLAYERS 4, got %#v", metadata)
	}
}

func TestCreateLobbyPreservesLobbyMetaMaxPlayers(t *testing.T) {
	f := newFacade(defaultGameID, defaultPlayerName, false)
	hostSession := authenticate(t, f, "host-user")

	callDispatcher(t, f, hostSession, "customEntity", "UPDATE_SINGLETON", map[string]any{
		"entityType": "LobbyMeta",
		"dataJson": map[string]any{
			"NAME":             "Switch",
			"LOBBY_VISIBILITY": "2",
			"MAX_PLAYERS":      "4",
		},
	})

	created := callDispatcher(t, f, hostSession, "lobby", "CREATE_LOBBY", map[string]any{
		"lobbyType": "Default",
		"name":      "Switch",
	})
	lobbyData := created.Responses[0].Data.(map[string]any)["lobby"].(map[string]any)
	if got := lobbyData["maxPlayers"].(float64); got != 4 {
		t.Fatalf("CREATE_LOBBY without maxPlayers overwrote LobbyMeta limit: %v", got)
	}
}

func TestCreateLobbyExplicitMaxOverridesLobbyMeta(t *testing.T) {
	f := newFacade(defaultGameID, defaultPlayerName, false)
	hostSession := authenticate(t, f, "host-user")

	callDispatcher(t, f, hostSession, "customEntity", "UPDATE_SINGLETON", map[string]any{
		"entityType": "LobbyMeta",
		"dataJson": map[string]any{
			"NAME":             "Switch",
			"LOBBY_VISIBILITY": "2",
			"MAX_PLAYERS":      "4",
		},
	})

	created := callDispatcher(t, f, hostSession, "lobby", "CREATE_LOBBY", map[string]any{
		"lobbyType":  "Default",
		"name":       "Switch",
		"maxPlayers": 6,
	})
	lobbyData := created.Responses[0].Data.(map[string]any)["lobby"].(map[string]any)
	if got := lobbyData["maxPlayers"].(float64); got != 6 {
		t.Fatalf("explicit maxPlayers did not override LobbyMeta: %v", got)
	}
	data := lobbyData["data"].(map[string]any)
	if data["MAX_PLAYERS"] != "6" {
		t.Fatalf("lobby metadata kept stale MAX_PLAYERS: %#v", data)
	}
}

func TestLobbyMetaUpdateDoesNotResetConfiguredMaxPlayers(t *testing.T) {
	f := newFacade(defaultGameID, defaultPlayerName, false)
	hostSession := authenticate(t, f, "host-user")

	created := callDispatcher(t, f, hostSession, "lobby", "CREATE_LOBBY", map[string]any{
		"lobbyType":  "Default",
		"name":       "Switch",
		"maxPlayers": 6,
	})
	lobbyID := created.Responses[0].Data.(map[string]any)["lobbyId"].(string)

	callDispatcher(t, f, hostSession, "customEntity", "UPDATE_SINGLETON", map[string]any{
		"entityType": "LobbyMeta",
		"dataJson": map[string]any{
			"NAME":             "Switch",
			"LOBBY_VISIBILITY": "2",
			"PLAYERS":          "1",
		},
	})

	got := callDispatcher(t, f, hostSession, "lobby", "GET_LOBBY", map[string]any{"lobbyId": lobbyID})
	lobbyData := got.Responses[0].Data.(map[string]any)["lobby"].(map[string]any)
	if got := lobbyData["maxPlayers"].(float64); got != 6 {
		t.Fatalf("LobbyMeta refresh reset maxPlayers to %v", got)
	}
}

func TestCreateLobbyReadsNestedMaxPlayers(t *testing.T) {
	f := newFacade(defaultGameID, defaultPlayerName, false)
	hostSession := authenticate(t, f, "host-user")

	created := callDispatcher(t, f, hostSession, "lobby", "CREATE_LOBBY", map[string]any{
		"lobbyType": "Default",
		"name":      "Switch",
		"settings": map[string]any{
			"MAX_PLAYERS": "5",
		},
	})
	lobbyData := created.Responses[0].Data.(map[string]any)["lobby"].(map[string]any)
	if got := lobbyData["maxPlayers"].(float64); got != 5 {
		t.Fatalf("expected nested maxPlayers 5, got %v", got)
	}
}

func TestLeaveLobbyMigratesOwner(t *testing.T) {
	f := newFacade(defaultGameID, defaultPlayerName, false)
	hostSession := authenticate(t, f, "host-user")
	guestSession := authenticate(t, f, "guest-user")

	created := callDispatcher(t, f, hostSession, "lobby", "CREATE_LOBBY", map[string]any{
		"lobbyType": "Default",
		"name":      "Dedicated",
	})
	lobbyID := created.Responses[0].Data.(map[string]any)["lobbyId"].(string)
	callDispatcher(t, f, guestSession, "lobby", "JOIN_LOBBY", map[string]any{"lobbyId": lobbyID})

	callDispatcher(t, f, hostSession, "lobby", "LEAVE_LOBBY", map[string]any{"lobbyId": lobbyID})

	got := callDispatcher(t, f, guestSession, "lobby", "GET_LOBBY", map[string]any{"lobbyId": lobbyID})
	lobbyData := got.Responses[0].Data.(map[string]any)["lobby"].(map[string]any)
	players := lobbyData["players"].([]any)
	if len(players) != 1 {
		t.Fatalf("expected one remaining player, got %#v", players)
	}
	if lobbyData["ownerId"] != players[0] {
		t.Fatalf("expected owner to migrate to %v, got %v", players[0], lobbyData["ownerId"])
	}
}

func TestDeleteSingletonRemovesLobbyCreatedByLobbyAPI(t *testing.T) {
	f := newFacade(defaultGameID, defaultPlayerName, false)
	hostSession := authenticateProvider(t, f, "Nintendo", "nx-host")

	created := callDispatcher(t, f, hostSession, "lobby", "CREATE_LOBBY", map[string]any{
		"lobbyType": "Default",
		"name":      "Switch",
	})
	lobbyID := created.Responses[0].Data.(map[string]any)["lobbyId"].(string)

	callDispatcher(t, f, hostSession, "customEntity", "UPDATE_SINGLETON", map[string]any{
		"entityType": "LobbyMeta",
		"dataJson": map[string]any{
			"NAME":             "Switch",
			"LOBBY_VISIBILITY": "2",
			"PLATFORM_LOCK":    "0",
		},
	})

	callDispatcher(t, f, hostSession, "customEntity", "DELETE_SINGLETON", map[string]any{
		"entityType": "LobbyMeta",
	})

	metaResp := callDispatcher(t, f, hostSession, "script", "RUN", map[string]any{"scriptName": "LobbyMetadata"})
	metaData := metaResp.Responses[0].Data.(map[string]any)
	lobbies := metaData["response"].(map[string]any)["lobbiesByRating"].(map[string]any)["0"].([]any)
	if len(lobbies) != 0 {
		t.Fatalf("expected deleted lobby to disappear, got %#v", lobbies)
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	if l := f.findLobbyByID(lobbyID); l != nil {
		t.Fatalf("expected lobby id %s to be gone, got %#v", lobbyID, l)
	}
	for key, target := range f.lobbyAliases {
		if target == lobbyID || key == lobbyID {
			t.Fatalf("expected alias %q to be removed", key)
		}
	}
}

func TestFindLobbiesHidesClosedLobby(t *testing.T) {
	f := newFacade(defaultGameID, defaultPlayerName, false)
	hostSession := authenticateProvider(t, f, "Nintendo", "nx-host")
	viewerSession := authenticateProvider(t, f, "Nintendo", "nx-viewer")

	created := callDispatcher(t, f, hostSession, "lobby", "CREATE_LOBBY", map[string]any{
		"lobbyType": "Default",
		"name":      "Switch",
	})
	lobbyID := created.Responses[0].Data.(map[string]any)["lobbyId"].(string)

	callDispatcher(t, f, hostSession, "lobby", "SET_LOBBY_METADATA", map[string]any{
		"lobbyId": lobbyID,
		"data":    map[string]any{"LOBBY_VISIBILITY": "0"},
	})

	found := callDispatcher(t, f, viewerSession, "lobby", "FIND_LOBBIES", map[string]any{"lobbyType": "Default"})
	lobbies := found.Responses[0].Data.(map[string]any)["lobbies"].([]any)
	if len(lobbies) != 0 {
		t.Fatalf("expected closed lobby to be hidden, got %#v", lobbies)
	}
}

func TestRelayRoomClosedRemovesLobby(t *testing.T) {
	f := newFacade(defaultGameID, defaultPlayerName, false)
	hostSession := authenticateProvider(t, f, "Nintendo", "nx-host")

	const sessionUniqueID = "416cbedc-20f0-89ac-5ded-7e8728ee77ec"
	created := callDispatcher(t, f, hostSession, "lobby", "CREATE_LOBBY", map[string]any{
		"lobbyType": "Default",
		"name":      "Switch",
	})
	lobbyID := created.Responses[0].Data.(map[string]any)["lobbyId"].(string)
	callDispatcher(t, f, hostSession, "customEntity", "UPDATE_SINGLETON", map[string]any{
		"entityType": "LobbyMeta",
		"dataJson": map[string]any{
			"NAME":              "Switch",
			"LOBBY_VISIBILITY":  "2",
			"SESSION_UNIQUE_ID": sessionUniqueID,
		},
	})

	f.relayRoomClosed(sessionUniqueID)

	metaResp := callDispatcher(t, f, hostSession, "script", "RUN", map[string]any{"scriptName": "LobbyMetadata"})
	metaData := metaResp.Responses[0].Data.(map[string]any)
	lobbies := metaData["response"].(map[string]any)["lobbiesByRating"].(map[string]any)["0"].([]any)
	if len(lobbies) != 0 {
		t.Fatalf("expected closed relay lobby to disappear, got %#v", lobbies)
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	if l := f.findLobbyByID(lobbyID); l != nil {
		t.Fatalf("expected lobby %s to be gone, got %#v", lobbyID, l)
	}
}

func TestNumericIPv4(t *testing.T) {
	if got := numericIPv4("203.0.113.7"); got != "203.0.113.7" {
		t.Fatalf("expected literal IPv4, got %q", got)
	}
	if got := numericIPv4("::1"); got != "" {
		t.Fatalf("expected empty for IPv6, got %q", got)
	}
	if got := numericIPv4("not a host"); got != "" {
		t.Fatalf("expected empty for invalid host, got %q", got)
	}
}

func TestLobbyConnectDataUsesNumericRelayAddress(t *testing.T) {
	f := newFacade(defaultGameID, defaultPlayerName, false)
	f.publicHost = "crypt.mario638.es"
	f.relayIP = "213.165.70.91"
	f.relayPort = 10801
	cdata := f.lobbyConnectData(nil)
	if got := cdata["address"]; got != "213.165.70.91" {
		t.Fatalf("expected numeric relay address, got %v", got)
	}
	ports, ok := cdata["ports"].(map[string]any)
	if !ok || ports["udp"] != 10801 {
		t.Fatalf("unexpected ports: %#v", cdata["ports"])
	}
}

func TestStaleRTTSocketCloseKeepsLobbyMembership(t *testing.T) {
	f := newFacade(defaultGameID, defaultPlayerName, false)

	// Create a lobby as host
	hostSession := authenticate(t, f, "host-user")
	created := callDispatcher(t, f, hostSession, "lobby", "CREATE_LOBBY", map[string]any{
		"lobbyType": "Default",
		"name":      "Test Lobby",
		"maxPlayers": 4,
	})
	lobbyID := created.Responses[0].Data.(map[string]any)["lobbyId"].(string)

	// Get guest profile
	guestSession := authenticate(t, f, "guest-user")
	guestProfile, _ := f.profileForSession(guestSession)

	// Join as guest
	joinResp := callDispatcher(t, f, guestSession, "lobby", "JOIN_LOBBY", map[string]any{
		"lobbyId": lobbyID,
	})
	if len(joinResp.Responses) != 1 {
		t.Fatalf("expected 1 response, got %d", len(joinResp.Responses))
	}

	// Manually set up RTT socket mappings to simulate a connected socket
	// We do this instead of calling registerRTTSocket to avoid pushRoomReady
	// trying to write to a zero-value gws.Conn{} (which panics)
	socketA := &gws.Conn{} // zero-value, but we won't call WriteMessage on it
	f.mu.Lock()
	f.rttSockets[guestProfile] = socketA
	f.rttBySocket[socketA] = guestProfile
	f.rttCx[guestProfile] = "0:" + guestProfile + ":cx1"
	f.mu.Unlock()

	// Close the socket - should NOT trigger leaveLobby
	f.unregisterRTTSocket(socketA)

	// Verify lobby still exists and guest is still a member
	lobby := f.findLobbyByID(lobbyID)
	if lobby == nil {
		t.Fatalf("lobby %s should still exist after stale socket close", lobbyID)
	}

	found := false
	for _, p := range lobby.Players {
		if p == guestProfile {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("guest profile %s should still be in lobby after stale socket close", guestProfile)
	}

	// The core behavior being tested: unregisterRTTSocket does not
	// evict the player from the lobby, which is verified above.
}
