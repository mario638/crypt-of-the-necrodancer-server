package main

// BrainCloud Relay server compatible with the client implemented in
// braincloud-cpp (RelayComms.cpp). The Switch build of Crypt of the
// NecroDancer connects with eRelayConnectionType::UDP (0), so this
// implementation only speaks the UDP flavour of the protocol.
//
// Wire format (both directions):
//   [u16 BE totalSize][u8 control][payload...]
//
// Client -> Server
//   CL2RS_CONNECT(0):    JSON {lobbyId, cxId, passcode, version}
//   CL2RS_DISCONNECT(1): empty
//   CL2RS_RELAY(2):      [u16 rh][u16 mask0][u16 mask1][u16 mask2][data...]
//   CL2RS_ACK(3):        8 byte ack id (rh + 6 byte mask)
//   CL2RS_PING(4):       [u16 ping]
//   CL2RS_RSMG_ACK(5):   [u16 rsmg id]
//   CL2RS_ENDMATCH(6):   JSON payload
//
// Server -> Client
//   RS2CL_RSMG(0):       [u16 rsmg id][JSON]
//   RS2CL_DISCONNECT(1): empty
//   RS2CL_RELAY(2):      same as CL2RS_RELAY
//   RS2CL_ACK(3):        8 byte ack id
//   RS2CL_PONG(4):       empty

import (
	"encoding/binary"
	"encoding/json"
	"log"
	"net"
	"strings"
	"sync"
	"time"
)

const (
	cl2rsConnect    = 0
	cl2rsDisconnect = 1
	cl2rsRelay      = 2
	cl2rsAck        = 3
	cl2rsPing       = 4
	cl2rsRsmgAck    = 5
	cl2rsEndMatch   = 6

	rs2clRsmg       = 0
	rs2clDisconnect = 1
	rs2clRelay      = 2
	rs2clAck        = 3
	rs2clPong       = 4

	relayMaxPlayers = 40
	relayReliable   = 0x8000
	relayMemberTTL  = 60 * time.Second
	relayHistoryMax = 256
)

type relayHistoryPacket struct {
	senderNetID int
	payload     []byte
}

type relayMember struct {
	netID            int
	cxID             string
	identity         string
	addr             *net.UDPAddr
	lastSeen         time.Time
	ping             int
	orderedPacketIDs [4]uint16
}

type relayRoom struct {
	lobbyID          string
	passcode         string
	members          map[int]*relayMember
	ownerNet         int
	relayCount       int
	fwdCount         int
	history          []relayHistoryPacket
	departed         map[string]int            // identity -> previous netId
	nextNetID        int                       // next unused netId to assign (never reuses netIds to avoid stale ZSTD dictionaries on host)
}

func relayIdentity(cxID string) string {
	parts := strings.SplitN(cxID, ":", 3)
	if len(parts) == 3 && parts[1] != "" {
		return parts[1]
	}
	return cxID
}

// RelayServer implements the brainCloud relay protocol for LAN play.
type RelayServer struct {
	conn           *net.UDPConn
	log            bool
	verbose        bool
	mu             sync.Mutex
	rooms          map[string]*relayRoom
	addrMap        map[string]*relayMember // addr.String() -> member
	rsmgSeq        uint16
	stop           chan struct{}
	onMemberLeft   func(lobbyID, cxID string)
	onMemberJoined func(lobbyID, cxID string)
	onRoomClosed   func(lobbyID string)
}

// NewRelayServer binds a UDP socket on port and starts serving.
func NewRelayServer(port int, logRequests bool) (*RelayServer, error) {
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4zero, Port: port})
	if err != nil {
		return nil, err
	}
	// Large transfers (session/mod state) arrive in bursts; a bigger receive
	// buffer keeps the kernel from dropping datagrams before we forward them.
	_ = conn.SetReadBuffer(4 << 20)
	_ = conn.SetWriteBuffer(4 << 20)
	s := &RelayServer{
		conn:    conn,
		log:     logRequests,
		rooms:   make(map[string]*relayRoom),
		addrMap: make(map[string]*relayMember),
		stop:    make(chan struct{}),
	}
	go s.readLoop()
	go s.reapLoop()
	return s, nil
}

// SetMemberLeftHandler installs the callback used to mirror relay
// disconnects into BrainCloud lobby MEMBER_LEFT notifications.
func (s *RelayServer) SetMemberLeftHandler(fn func(lobbyID, cxID string)) {
	if s == nil {
		return
	}

	s.mu.Lock()
	s.onMemberLeft = fn
	s.mu.Unlock()
}

// SetMemberJoinedHandler installs the callback fired after a UDP CONNECT is
// accepted, allowing the facade to announce the member only then.
func (s *RelayServer) SetMemberJoinedHandler(fn func(lobbyID, cxID string)) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.onMemberJoined = fn
	s.mu.Unlock()
}

// SetRoomClosedHandler installs the callback fired when a relay room loses its
// last member. The facade uses it to delete the corresponding lobby instead of
// waiting for the stale-lobby TTL.
func (s *RelayServer) SetRoomClosedHandler(fn func(lobbyID string)) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.onRoomClosed = fn
	s.mu.Unlock()
}

// Port returns the actual bound UDP port.
func (s *RelayServer) Port() int {
	if s == nil || s.conn == nil {
		return 0
	}
	if addr, ok := s.conn.LocalAddr().(*net.UDPAddr); ok {
		return addr.Port
	}
	return 0
}

func (s *RelayServer) Close() {
	if s == nil {
		return
	}
	close(s.stop)
	_ = s.conn.Close()
}

func relayFrame(control byte, payload []byte) []byte {
	buf := make([]byte, 3+len(payload))
	binary.BigEndian.PutUint16(buf, uint16(len(buf)))
	buf[2] = control
	copy(buf[3:], payload)
	return buf
}

func (s *RelayServer) readLoop() {
	// Resource and mod-sync packets can be a few KB, so use the maximum UDP
	// payload size. A smaller buffer silently truncates datagrams and makes
	// the game wait for a transfer that can never complete.
	buf := make([]byte, 65535)
	for {
		select {
		case <-s.stop:
			return
		default:
		}
		n, addr, err := s.conn.ReadFromUDP(buf)
		if err != nil {
			select {
			case <-s.stop:
				return
			default:
			}
			continue
		}
		if n < 3 {
			if s.log && s.verbose {
				log.Printf("[Relay] short packet from %s size=%d", addr, n)
			}
			continue
		}
		size := int(binary.BigEndian.Uint16(buf[:2]))
		if size > n {
			size = n
		}
		packet := make([]byte, size)
		copy(packet, buf[:size])
		s.handle(addr, packet)
	}
}

func (s *RelayServer) handle(addr *net.UDPAddr, packet []byte) {
	control := packet[2]
	payload := packet[3:]
	if s.log && s.verbose {
		log.Printf("[Relay] packet from %s size=%d control=%d", addr, len(packet), control)
	}

	switch control {
	case cl2rsConnect:
		s.handleConnect(addr, payload)
	case cl2rsRelay:
		s.handleRelay(addr, payload)
	case cl2rsDisconnect:
		s.removeMember(addr, true)
	case cl2rsPing:
		s.recordPing(addr, payload)
		s.write(addr, relayFrame(rs2clPong, nil))
	case cl2rsEndMatch:
		s.mu.Lock()
		m := s.addrMap[addr.String()]
		if m == nil {
			s.mu.Unlock()
			return
		}
		room := s.roomOfLocked(m)
		owner := room != nil && room.ownerNet == m.netID
		s.mu.Unlock()
		if owner {
			s.broadcastRsmg(m, map[string]any{"op": "END_MATCH"}, true)
		} else if s.log && s.verbose {
			log.Printf("[Relay] ignored END_MATCH from non-owner room member netId=%d", m.netID)
		}
	case cl2rsAck:
		s.handleAck(addr, payload)
	case cl2rsRsmgAck:
		// RSMG delivery is already tracked by the client.
	}
}

// recordPing stores the round-trip time the client measured to this relay.
// The facade uses it as the host-side half of the lobby ping estimate.
func (s *RelayServer) recordPing(addr *net.UDPAddr, payload []byte) {
	if len(payload) < 2 {
		return
	}
	ping := int(binary.BigEndian.Uint16(payload[:2]))
	s.mu.Lock()
	if member := s.addrMap[addr.String()]; member != nil {
		member.ping = ping
		member.lastSeen = time.Now()
	}
	s.mu.Unlock()
}

// PingForCx returns the last relay RTT reported by cxID, or zero when the
// member has not sent a CL2RS_PING yet.
func (s *RelayServer) PingForCx(cxID string) int {
	if s == nil || cxID == "" {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, room := range s.rooms {
		for _, member := range room.members {
			if member.cxID == cxID {
				return member.ping
			}
		}
	}
	return 0
}

// HasCx reports whether a member with cxID is still connected to any room.
func (s *RelayServer) HasCx(cxID string) bool {
	if s == nil || cxID == "" {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, room := range s.rooms {
		if s.memberByCxLocked(room, cxID) != nil {
			return true
		}
	}
	return false
}

func (s *RelayServer) memberByCxLocked(room *relayRoom, cxID string) *relayMember {
	if room == nil || cxID == "" {
		return nil
	}
	for _, member := range room.members {
		if member.cxID == cxID || member.identity == relayIdentity(cxID) {
			return member
		}
	}
	return nil
}

// handleAck forwards a recipient's reliable ACK back to the member that sent
// the original packet. The sender net id lives in the low byte of the mask
// that the relay stamped on the forwarded packet. The client that sent the
// original packet stores it with that byte cleared, so restore it before
// forwarding or the sender never matches the ACK and retransmits forever.
func (s *RelayServer) handleAck(addr *net.UDPAddr, payload []byte) {
	if len(payload) < 8 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	member := s.addrMap[addr.String()]
	if member == nil {
		return
	}
	room := s.roomOfLocked(member)
	if room == nil {
		return
	}
	senderNetID := int(payload[7])
	target := room.members[senderNetID]
	if target == nil || target == member {
		return
	}
	var ack [8]byte
	copy(ack[:], payload[:8])
	ack[7] = 0
	s.write(target.addr, relayFrame(rs2clAck, ack[:]))
	if s.log && s.verbose {
		log.Printf("[Relay] ACK room=%q from=%d -> %d id=%x", room.lobbyID,
			member.netID, target.netID, ack)
	}
}

func (s *RelayServer) handleConnect(addr *net.UDPAddr, payload []byte) {
	var req struct {
		LobbyID  string `json:"lobbyId"`
		CxID     string `json:"cxId"`
		Passcode string `json:"passcode"`
		Version  string `json:"version"`
	}
	if err := json.Unmarshal(payload, &req); err != nil {
		if s.log {
			log.Printf("[Relay] bad CONNECT from %s: %v", addr, err)
		}
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	key := addr.String()
	if existing := s.addrMap[key]; existing != nil {
		if existing.cxID == req.CxID {
			// Already connected; resend CONNECT for this member.
			if r := s.roomOfLocked(existing); r != nil {
				owner := r.members[r.ownerNet]
				ownerCx := ""
				if owner != nil {
					ownerCx = owner.cxID
				}
				s.sendRsmgLocked(existing, map[string]any{
					"op":        "CONNECT",
					"netId":     existing.netID,
					"cxId":      existing.cxID,
					"ownerCxId": ownerCx,
				})
			}
			return
		}
		if r := s.roomOfLocked(existing); r != nil && r.lobbyID == req.LobbyID {
			oldCxID := existing.cxID
			oldIdentity := existing.identity
			oldNetID := existing.netID
			existing.cxID = req.CxID
			existing.identity = relayIdentity(req.CxID)
			existing.lastSeen = time.Now()
			delete(r.departed, oldIdentity)
			ownerCx := ""
			if owner := r.members[r.ownerNet]; owner != nil {
				ownerCx = owner.cxID
			}
			s.sendRsmgLocked(existing, map[string]any{
				"op":        "CONNECT",
				"netId":     existing.netID,
				"cxId":      existing.cxID,
				"ownerCxId": ownerCx,
			})
			for netID, other := range r.members {
				if netID == existing.netID {
					continue
				}
				s.sendRsmgLocked(other, map[string]any{
					"op":    "CONNECT",
					"netId": existing.netID,
					"cxId":  existing.cxID,
				})
			}
			if s.log {
				log.Printf("[Relay] %s refreshed identity room %q netId=%d cxId=%s -> %s", addr, r.lobbyID, oldNetID, oldCxID, req.CxID)
			}
			return
		}
		// A different identity is reusing this source address. Drop the stale
		// member silently; peers should only see the new identity connect.
		s.removeMemberLocked(addr, false)
	}

	room := s.rooms[req.LobbyID]
	if room == nil {
		room = &relayRoom{
			lobbyID:  req.LobbyID,
			passcode: req.Passcode,
			members:  make(map[int]*relayMember),
			ownerNet: -1,
			departed: make(map[string]int),
		}
		s.rooms[req.LobbyID] = room
		if s.log {
			log.Printf("[Relay] created room lobbyId=%q passcode=%q", req.LobbyID, req.Passcode)
		}
	}

	identity := relayIdentity(req.CxID)
	replayNetID := room.departed[identity]
	replay := replayNetID > 0
	var previousNetID = -1
	var isRefreshedIdentity = false
	if previous := s.memberByCxLocked(room, req.CxID); previous != nil {
		previousNetID = previous.netID
		isRefreshedIdentity = true
		if previous.addr != nil {
			oldKey := previous.addr.String()
			delete(s.addrMap, oldKey)
		}
		delete(room.members, previous.netID)
		delete(room.departed, previous.identity)
	} else if replay {
		// Member not in room.members (already cleaned up on leave), but we know
		// they departed. previousNetID is the netId they had when they left.
		previousNetID = replayNetID
		// Note: we do NOT delete room.departed here - we'll update it below
		// with the new netId assigned on this rejoin.
	}

	netID := -1
	identityKey := identity
	if isRefreshedIdentity {
		// Refreshed identity (same cxId, new UDP socket): REUSE the previous netId
		// to maintain continuity. This is NOT a rejoin after disconnect.
		netID = previousNetID
		if s.log {
			log.Printf("[Relay] refreshed identity for %s: reusing netId=%d", identityKey, netID)
		}
	} else if replay {
		// On EVERY rejoin, assign a NEW netId that has NEVER been used in this
		// room's lifetime. The host's ZSTD dictionary for a netId persists across
		// disconnections. If we reuse a netId, the host uses the stale dictionary
		// while the client has a fresh one, causing "unknown dictionary ID" errors.
		// We use room.nextNetID which only increments, never reuses.
		if room.nextNetID < relayMaxPlayers {
			netID = room.nextNetID
			room.nextNetID++
		} else {
			// Fallback: find any free slot (should rarely happen)
			for i := 0; i < relayMaxPlayers; i++ {
				if room.members[i] == nil {
					netID = i
					break
				}
			}
		}
		// Update departed to the new rejoin netId for future rejoins
		room.departed[identityKey] = netID
		if s.log {
			log.Printf("[Relay] rejoin for %s: assigned new netId=%d (was %d)", identityKey, netID, previousNetID)
		}
	} else {
		// First join: assign next unused netId
		if room.nextNetID < relayMaxPlayers {
			netID = room.nextNetID
			room.nextNetID++
		} else {
			// Fallback: find any free slot
			for i := 0; i < relayMaxPlayers; i++ {
				if room.members[i] == nil {
					netID = i
					break
				}
			}
		}
	}
	if netID < 0 {
		s.write(addr, relayFrame(rs2clDisconnect, nil))
		return
	}

	member := &relayMember{
		netID:    netID,
		cxID:     req.CxID,
		identity: relayIdentity(req.CxID),
		addr:     addr,
		lastSeen: time.Now(),
	}
	room.members[netID] = member
	s.addrMap[key] = member

	if room.ownerNet < 0 || room.members[room.ownerNet] == nil {
		room.ownerNet = netID
	}
	owner := room.members[room.ownerNet]
	ownerCx := ""
	if owner != nil {
		ownerCx = owner.cxID
	}

	// Tell the newcomer who it is.
	s.sendRsmgLocked(member, map[string]any{
		"op":        "CONNECT",
		"netId":     netID,
		"cxId":      req.CxID,
		"ownerCxId": ownerCx,
	})

	// Share existing members with the newcomer and announce the newcomer.
	for id, other := range room.members {
		if other == member {
			continue
		}
		s.sendRsmgLocked(member, map[string]any{
			"op":               "NET_ID",
			"netId":            id,
			"cxId":             other.cxID,
			"orderedPacketIds": reconnectBaseline(false, other),
		})
		s.sendRsmgLocked(other, map[string]any{
			"op":        "CONNECT",
			"netId":     netID,
			"cxId":      req.CxID,
			"ownerCxId": ownerCx,
		})
	}
	if s.log {
		if replay {
			log.Printf("[Relay] %s reconnected to room %q as netId=%d cxId=%s (members=%d)", addr, req.LobbyID, netID, req.CxID, len(room.members))
		} else {
			log.Printf("[Relay] %s joined room %q as netId=%d cxId=%s (members=%d)", addr, req.LobbyID, netID, req.CxID, len(room.members))
		}
	}
	if s.onMemberJoined != nil {
		go s.onMemberJoined(req.LobbyID, req.CxID)
	}
	if replay {
		// Replay history so the rejoining client receives the current game state
		// (player positions, etc.) that it missed while disconnected.
		// Skip ZSTD-compressed packets (magic 0x28B52FFD) to avoid dictionary
		// mismatch when the client has a new netId with a different ZSTD dictionary.
		if s.log {
			log.Printf("[Relay] replaying history for netId=%d room=%q (rejoin)", member.netID, room.lobbyID)
		}
		go s.replayHistory(room, member)
	} else if previousNetID >= 0 && previousNetID == netID {
		// Reusing same netId without departed entry (edge case): safe to replay.
		if s.log {
			log.Printf("[Relay] reconnect baseline restored for netId=%d room=%q", member.netID, room.lobbyID)
		}
		go s.replayHistory(room, member)
	}
}

func (s *RelayServer) roomOfLocked(m *relayMember) *relayRoom {
	for _, r := range s.rooms {
		if r.members[m.netID] == m {
			return r
		}
	}
	return nil
}

func orderedPacketIDs(member *relayMember) []int {
	if member == nil {
		return []int{}
	}

	last := -1
	for channel, packetID := range member.orderedPacketIDs {
		if packetID != 0 {
			last = channel
		}
	}
	if last < 0 {
		return []int{}
	}
	ids := make([]int, last+1)
	for channel := 0; channel <= last; channel++ {
		ids[channel] = int(member.orderedPacketIDs[channel])
	}
	return ids
}

func reconnectBaseline(reconnect bool, member *relayMember) []int {
	// Always return the current ordered packet ID baseline so the client can
	// properly synchronize its reliable stream state. The history replay
	// (replayHistory) is separately controlled and not sent here.
	return orderedPacketIDs(member)
}

func (s *RelayServer) handleRelay(addr *net.UDPAddr, payload []byte) {
	if len(payload) < 8 {
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	member := s.addrMap[addr.String()]
	if member == nil {
		return
	}
	room := s.roomOfLocked(member)
	if room == nil {
		return
	}
	room.members[member.netID].lastSeen = time.Now()

	rh := binary.BigEndian.Uint16(payload[0:2])
	mask0 := uint64(binary.BigEndian.Uint16(payload[2:4]))
	mask1 := uint64(binary.BigEndian.Uint16(payload[4:6]))
	mask2 := uint64(binary.BigEndian.Uint16(payload[6:8]))

	// Reliable packets are acknowledged by the receiving clients, not by the
	// relay; those ACKs are forwarded back to this sender in handleAck.

	// The low byte of the mask carries the sender net id for receivers.
	mask2 = (mask2 & 0xFF00) | uint64(member.netID)
	payload[7] = byte(member.netID)
	value := (mask0 << 32) | (mask1 << 16) | mask2
	if rh&0x4000 != 0 {
		channel := int((rh >> 12) & 0x3)
		member.orderedPacketIDs[channel] = rh & 0x0FFF
	}
	if rh&relayReliable != 0 && rh&0x4000 != 0 {
		historyPayload := append([]byte(nil), payload...)
		room.history = append(room.history, relayHistoryPacket{
			senderNetID: member.netID,
			payload:     historyPayload,
		})
		if len(room.history) > relayHistoryMax {
			room.history = room.history[len(room.history)-relayHistoryMax:]
		}
	}

	room.relayCount++
	verbose := s.log && (s.verbose || room.relayCount <= 20 || room.relayCount%120 == 0)
	if verbose {
		preview := payload[8:]
		if len(preview) > 24 {
			preview = preview[:24]
		}

		log.Printf("[Relay] RELAY room=%q from=%d size=%d rh=0x%04x ch=%d rel=%t ord=%t pid=%d mask=%012x data=%x",
			room.lobbyID, member.netID, len(payload), rh, (rh>>12)&3,
			rh&relayReliable != 0, rh&0x4000 != 0, rh&0xFFF, value, preview)
	}

	for id, other := range room.members {
		if (value>>(47-uint(id)))&1 == 0 {
			continue
		}
		if other.addr == nil {
			continue
		}
		room.fwdCount++
		s.write(other.addr, relayFrame(rs2clRelay, payload))
	}
	if verbose {
		log.Printf("[Relay] room=%q forwarded=%d total=%d", room.lobbyID, room.fwdCount, room.relayCount)
	}
}

func (s *RelayServer) replayHistory(room *relayRoom, member *relayMember) {
	if room == nil || member == nil || member.addr == nil {
		return
	}
	s.mu.Lock()
	if s.rooms[room.lobbyID] != room ||
		room.members[member.netID] != member ||
		member.addr == nil {
		s.mu.Unlock()
		return
	}
	addr := *member.addr
	packets := make([][]byte, 0, len(room.history))
	skippedZstd := 0
	for _, history := range room.history {
		if history.senderNetID == member.netID || len(history.payload) < 2 {
			continue
		}
		// Check if the packet uses ZSTD compression via the relay header flag (0xE000).
		// ZSTD-compressed packets use a per-connection dictionary that won't match
		// the rejoining client's new netId. Skip them to avoid "unknown dictionary ID"
		// decompression errors. The host will send fresh packets with the correct dictionary.
		rh := binary.BigEndian.Uint16(history.payload[0:2])
		// ZSTD flag is when all 3 top bits are set (0xE000 = 1110 0000 0000 0000)
		if (rh & 0xE000) == 0xE000 {
			skippedZstd++
			continue
		}
		payload := append([]byte(nil), history.payload...)
		mask0 := binary.BigEndian.Uint16(payload[2:4])
		mask1 := binary.BigEndian.Uint16(payload[4:6])
		mask2 := binary.BigEndian.Uint16(payload[6:8])
		mask := (uint64(mask0) << 32) | (uint64(mask1) << 16) | uint64(mask2)
		mask &^= uint64(1) << uint(47-member.netID)
		mask |= uint64(1) << uint(47-member.netID)
		binary.BigEndian.PutUint16(payload[2:4], uint16(mask>>32))
		binary.BigEndian.PutUint16(payload[4:6], uint16(mask>>16))
		binary.BigEndian.PutUint16(payload[6:8], uint16(mask))
		packets = append(packets, relayFrame(rs2clRelay, payload))
	}
	s.mu.Unlock()

	replayed := 0
	for _, packet := range packets {
		if replayed > 0 {
			time.Sleep(2 * time.Millisecond)
		}
		s.mu.Lock()
		active := s.rooms[room.lobbyID] == room &&
			room.members[member.netID] == member &&
			member.addr != nil &&
			member.addr.String() == addr.String()
		s.mu.Unlock()
		if !active {
			break
		}
		s.write(&addr, packet)
		replayed++
	}
	if s.log {
		log.Printf("[Relay] replayed %d reliable ordered packets to netId=%d room=%q (skipped %d ZSTD-compressed)",
			replayed, member.netID, room.lobbyID, skippedZstd)
	}
}

func (s *RelayServer) removeMember(addr *net.UDPAddr, notify bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	member := s.addrMap[addr.String()]
	if member != nil {
		s.removeMemberObjectLocked(member, notify)
	}
}

func (s *RelayServer) removeMemberLocked(addr *net.UDPAddr, notify bool) {
	member := s.addrMap[addr.String()]
	if member == nil {
		return
	}
	s.removeMemberObjectLocked(member, notify)
}

func (s *RelayServer) removeMemberObjectLocked(member *relayMember, notify bool) {
	if member == nil {
		return
	}
	if notify && member.addr != nil {
		// Complete the relay-side shutdown for the departing client before
		// removing its address. This prevents the client from retaining a
		// half-open UDP session that interferes with a later rejoin.
		s.write(member.addr, relayFrame(rs2clDisconnect, nil))
	}
	if member.addr != nil {
		delete(s.addrMap, member.addr.String())
	}
	member.addr = nil

	room := s.roomOfLocked(member)
	if room == nil {
		return
	}
	if notify && member.cxID != "" {
		room.departed[member.identity] = member.netID
	}
	activeMembers := 0
	for _, other := range room.members {
		if other != member && other.addr != nil {
			activeMembers++
		}
	}
	delete(room.members, member.netID)

	if notify {
		for _, other := range room.members {
			if other.addr == nil {
				continue
			}
			s.sendRsmgLocked(other, map[string]any{"op": "DISCONNECT", "cxId": member.cxID, "netId": member.netID})
		}
		if s.onMemberLeft != nil && member.cxID != "" {
			// Run outside the relay lock: the facade may call back into the
			// relay while updating the lobby.
			go s.onMemberLeft(room.lobbyID, member.cxID)
		}
	}

	if activeMembers == 0 {
		delete(s.rooms, room.lobbyID)
		if s.log {
			log.Printf("[Relay] room %q closed", room.lobbyID)
		}
		if s.onRoomClosed != nil {
			// Run outside the relay lock, same as onMemberLeft.
			go s.onRoomClosed(room.lobbyID)
		}
		return
	}

	if room.ownerNet == member.netID {
		newOwner := -1
		for id, other := range room.members {
			if other.addr != nil && (newOwner < 0 || id < newOwner) {
				newOwner = id
			}
		}
		room.ownerNet = newOwner
		if newOwner >= 0 {
			owner := room.members[newOwner]
			for _, other := range room.members {
				if other.addr == nil {
					continue
				}
				s.sendRsmgLocked(other, map[string]any{"op": "MIGRATE_OWNER", "cxId": owner.cxID})
			}
			if s.log {
				log.Printf("[Relay] room %q migrated owner to netId=%d", room.lobbyID, newOwner)
			}
		}
	}
}

func (s *RelayServer) reapLoop() {
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-ticker.C:
			s.mu.Lock()
			var stale []*relayMember
			now := time.Now()
			for _, room := range s.rooms {
				for _, m := range room.members {
					if now.Sub(m.lastSeen) > relayMemberTTL {
						stale = append(stale, m)
					}
				}
			}
			for _, member := range stale {
				s.removeMemberObjectLocked(member, true)
			}
			s.mu.Unlock()
		}
	}
}

func (s *RelayServer) sendRsmgLocked(m *relayMember, msg map[string]any) {
	if m == nil || m.addr == nil {
		return
	}
	body, err := json.Marshal(msg)
	if err != nil {
		return
	}
	s.rsmgSeq++
	payload := make([]byte, 2+len(body))
	binary.BigEndian.PutUint16(payload[:2], s.rsmgSeq)
	copy(payload[2:], body)
	s.write(m.addr, relayFrame(rs2clRsmg, payload))
	if s.log {
		log.Printf("[Relay] -> %s %s", m.addr, string(body))
	}
}

func (s *RelayServer) broadcastRsmg(from *relayMember, msg map[string]any, excludeSelf bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	room := s.roomOfLocked(from)
	if room == nil {
		return
	}
	for _, other := range room.members {
		if excludeSelf && other == from {
			continue
		}
		s.sendRsmgLocked(other, msg)
	}
}

func (s *RelayServer) write(addr *net.UDPAddr, data []byte) {
	if addr == nil {
		return
	}
	_, _ = s.conn.WriteToUDP(data, addr)
}

// RoomCount reports the number of live relay rooms (for /api/stats).
func (s *RelayServer) RoomCount() int {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.rooms)
}
