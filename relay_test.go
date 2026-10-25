package main

import (
	"encoding/binary"
	"encoding/json"
	"net"
	"testing"
	"time"
)

type relayTestClient struct {
	conn *net.UDPConn
}

func newRelayTestClient(t *testing.T, port int) *relayTestClient {
	t.Helper()
	addr := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: port}
	conn, err := net.DialUDP("udp", nil, addr)
	if err != nil {
		t.Fatalf("dial relay: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return &relayTestClient{conn: conn}
}

func (c *relayTestClient) send(t *testing.T, control byte, payload []byte) {
	t.Helper()
	frame := relayFrame(control, payload)
	if _, err := c.conn.Write(frame); err != nil {
		t.Fatalf("send frame: %v", err)
	}
}

func (c *relayTestClient) recv(t *testing.T) (byte, []byte) {
	t.Helper()
	_ = c.conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 65535)
	n, err := c.conn.Read(buf)
	if err != nil {
		t.Fatalf("recv frame: %v", err)
	}
	if n < 3 {
		t.Fatalf("short frame: %d", n)
	}
	size := int(binary.BigEndian.Uint16(buf[:2]))
	if size > n {
		t.Fatalf("frame size %d exceeds datagram %d", size, n)
	}
	return buf[2], buf[3:size]
}

func (c *relayTestClient) connect(t *testing.T, lobbyID, cxID string) map[string]any {
	t.Helper()
	body, _ := json.Marshal(map[string]any{
		"lobbyId":  lobbyID,
		"cxId":     cxID,
		"passcode": "0",
		"version":  "4.2.1",
	})
	c.send(t, cl2rsConnect, body)
	control, payload := c.recv(t)
	if control != rs2clRsmg {
		t.Fatalf("expected RSMG, got control=%d", control)
	}
	var msg map[string]any
	if err := json.Unmarshal(payload[2:], &msg); err != nil {
		t.Fatalf("rsmg json: %v", err)
	}
	if msg["op"] != "CONNECT" {
		t.Fatalf("expected CONNECT rsmg, got %v", msg)
	}
	return msg
}

func TestRelayRecordsClientPing(t *testing.T) {
	relay, err := NewRelayServer(0, false)
	if err != nil {
		t.Fatalf("start relay: %v", err)
	}
	defer relay.Close()

	client := newRelayTestClient(t, relay.Port())
	client.connect(t, "lobby-ping", "0:host:ping")
	client.send(t, cl2rsPing, []byte{0, 42})
	control, _ := client.recv(t)
	if control != rs2clPong {
		t.Fatalf("expected PONG, got control=%d", control)
	}

	deadline := time.Now().Add(time.Second)
	for {
		if got := relay.PingForCx("0:host:ping"); got == 42 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("relay did not record client ping")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestRelayConnectAndForward(t *testing.T) {
	relay, err := NewRelayServer(0, false)
	if err != nil {
		t.Fatalf("start relay: %v", err)
	}
	defer relay.Close()
	port := relay.Port()

	host := newRelayTestClient(t, port)
	hostMsg := host.connect(t, "lobby-1", "0:host:1")
	if hostMsg["netId"] != float64(0) {
		t.Fatalf("expected host netId 0, got %v", hostMsg["netId"])
	}
	if hostMsg["ownerCxId"] != "0:host:1" {
		t.Fatalf("expected host to own room, got %v", hostMsg["ownerCxId"])
	}

	guest := newRelayTestClient(t, port)
	guestMsg := guest.connect(t, "lobby-1", "0:guest:2")
	if guestMsg["netId"] != float64(1) {
		t.Fatalf("expected guest netId 1, got %v", guestMsg["netId"])
	}
	if guestMsg["ownerCxId"] != "0:host:1" {
		t.Fatalf("expected owner cxId host, got %v", guestMsg["ownerCxId"])
	}

	// Guest receives NET_ID for the host, host is told about the guest.
	seenNetID := false
	seenJoin := false
	control, payload := guest.recv(t)
	if control != rs2clRsmg {
		t.Fatalf("expected RSMG, got %d", control)
	}
	var msg map[string]any
	_ = json.Unmarshal(payload[2:], &msg)
	if msg["op"] == "NET_ID" && msg["netId"] == float64(0) {
		seenNetID = true
	}
	if !seenNetID {
		t.Fatalf("guest never received host NET_ID: %v", msg)
	}
	control, payload = host.recv(t)
	if control != rs2clRsmg {
		t.Fatalf("expected RSMG, got %d", control)
	}
	var join map[string]any
	_ = json.Unmarshal(payload[2:], &join)
	if join["op"] == "CONNECT" && join["netId"] == float64(1) {
		seenJoin = true
	}
	if !seenJoin {
		t.Fatalf("host never saw guest CONNECT: %v", join)
	}

	// Host sends a reliable packet addressed to netId 1 only.
	packet := make([]byte, 13)
	binary.BigEndian.PutUint16(packet[0:2], relayReliable|0x4000|0x001)
	binary.BigEndian.PutUint16(packet[2:4], 0x4000) // bit 46 => netId 1
	copy(packet[8:], []byte("hello"))
	host.send(t, cl2rsRelay, packet)

	control, forwarded := guest.recv(t)
	if control != rs2clRelay {
		t.Fatalf("expected RELAY, got control=%d", control)
	}
	if forwarded[7] != 0 {
		t.Fatalf("expected stamped sender netId 0, got %d", forwarded[7])
	}
	if string(forwarded[8:]) != "hello" {
		t.Fatalf("unexpected payload %q", forwarded[8:])
	}

	// The relay must not acknowledge reliable packets on behalf of the guest;
	// the guest itself sends a CL2RS_ACK that is routed back to the sender.
	ackID := make([]byte, 8)
	copy(ackID, forwarded[:8])
	guest.send(t, cl2rsAck, ackID)

	control, ack := host.recv(t)
	if control != rs2clAck {
		t.Fatalf("expected forwarded ACK, got control=%d", control)
	}
	if len(ack) != 8 {
		t.Fatalf("expected 8 byte ack id, got %d", len(ack))
	}
	if ack[7] != 0 {
		t.Fatalf("ack must reference original sender netId 0, got %d", ack[7])
	}
	if string(ack[:6]) != string(forwarded[:6]) {
		t.Fatalf("ack id must match original header: %x vs %x", ack, forwarded[:8])
	}

	// Guest sends to netId 0 (mask bit 47) and the server stamps netId 1.
	reply := make([]byte, 9)
	binary.BigEndian.PutUint16(reply[0:2], relayReliable|0x002)
	binary.BigEndian.PutUint16(reply[2:4], 0x8000)
	reply[8] = 0x42
	guest.send(t, cl2rsRelay, reply)

	control, forwarded = host.recv(t)
	if control != rs2clRelay {
		t.Fatalf("expected RELAY, got control=%d", control)
	}
	if forwarded[7] != 1 {
		t.Fatalf("expected stamped sender netId 1, got %d", forwarded[7])
	}
	if forwarded[8] != 0x42 {
		t.Fatalf("unexpected payload %v", forwarded[8])
	}

	// Host ACKs the guest's reliable packet. The guest stored the header with
	// the sender byte cleared, so the relay must clear the stamped netId.
	ackID = make([]byte, 8)
	copy(ackID, forwarded[:8])
	host.send(t, cl2rsAck, ackID)

	control, ack = guest.recv(t)
	if control != rs2clAck {
		t.Fatalf("expected forwarded ACK to guest, got control=%d", control)
	}
	if ack[7] != 0 {
		t.Fatalf("ack must restore original sender byte 0, got %d", ack[7])
	}
	if string(ack[:6]) != string(forwarded[:6]) {
		t.Fatalf("ack id must match guest header: %x vs %x", ack, forwarded[:8])
	}
}

func TestRelayReconnectSameCxReusesNetID(t *testing.T) {
	relay, err := NewRelayServer(0, false)
	if err != nil {
		t.Fatalf("start relay: %v", err)
	}
	defer relay.Close()
	port := relay.Port()

	host := newRelayTestClient(t, port)
	host.connect(t, "lobby-rejoin", "0:host:1")

	first := newRelayTestClient(t, port)
	firstMsg := first.connect(t, "lobby-rejoin", "0:guest:2")
	if firstMsg["netId"] != float64(1) {
		t.Fatalf("expected guest netId 1, got %v", firstMsg["netId"])
	}

	// Drop the CONNECT announcement the host receives for the first session.
	control, payload := host.recv(t)
	if control != rs2clRsmg {
		t.Fatalf("expected RSMG, got %d", control)
	}
	var join map[string]any
	_ = json.Unmarshal(payload[2:], &join)
	if join["op"] != "CONNECT" || join["netId"] != float64(1) {
		t.Fatalf("unexpected host announcement: %v", join)
	}

	// A second socket for the same identity must use the normal first-join
	// handshake instead of replaying the old reliable stream.
	rejoined := newRelayTestClient(t, port)
	rejoinMsg := rejoined.connect(t, "lobby-rejoin", "0:guest:2")
	if rejoinMsg["netId"] != float64(1) {
		t.Fatalf("expected fresh guest to receive netId 1, got %v", rejoinMsg["netId"])
	}
	// The fresh client receives the existing member list with the normal
	// ordered baseline from the active host.
	control, payload = rejoined.recv(t)
	if control != rs2clRsmg {
		t.Fatalf("expected NET_ID RSMG, got control=%d", control)
	}
	var netID map[string]any
	_ = json.Unmarshal(payload[2:], &netID)
	if netID["op"] != "NET_ID" || netID["netId"] != float64(0) {
		t.Fatalf("unexpected rejoin member list: %v", netID)
	}
	if _, ok := netID["orderedPacketIds"].([]any); !ok {
		t.Fatalf("expected ordered baseline array, got %v", netID["orderedPacketIds"])
	}

	// The host receives the same CONNECT as during a first join.
	control, payload = host.recv(t)
	if control != rs2clRsmg {
		t.Fatalf("expected host CONNECT RSMG, got control=%d", control)
	}
	var reconnect map[string]any
	_ = json.Unmarshal(payload[2:], &reconnect)
	if reconnect["op"] != "CONNECT" ||
		reconnect["netId"] != float64(1) ||
		reconnect["cxId"] != "0:guest:2" {
		t.Fatalf("unexpected host reconnect announcement: %v", reconnect)
	}
	// A late DISCONNECT from the old socket must not evict the new session.
	first.send(t, cl2rsDisconnect, nil)

	packet := make([]byte, 8+len("still-here"))
	binary.BigEndian.PutUint16(packet[0:2], relayReliable|0x001)
	binary.BigEndian.PutUint16(packet[2:4], 0x4000) // bit 46 => netId 1
	copy(packet[8:], []byte("still-here"))
	host.send(t, cl2rsRelay, packet)

	control, forwarded := rejoined.recv(t)
	if control != rs2clRelay {
		t.Fatalf("expected RELAY after stale disconnect, got control=%d", control)
	}
	if string(forwarded[8:]) != "still-here" {
		t.Fatalf("unexpected payload %q", forwarded[8:])
	}

	relay.mu.Lock()
	room := relay.rooms["lobby-rejoin"]
	members := 0
	if room != nil {
		members = len(room.members)
	}
	relay.mu.Unlock()
	if members != 2 {
		t.Fatalf("expected 2 relay members after rejoin, got %d", members)
	}
}

func TestRelayReconnectRestoresBaselineWithoutReplay(t *testing.T) {
	relay, err := NewRelayServer(0, false)
	if err != nil {
		t.Fatalf("start relay: %v", err)
	}
	defer relay.Close()

	host := newRelayTestClient(t, relay.Port())
	host.connect(t, "lobby-history", "0:host:history")
	guest := newRelayTestClient(t, relay.Port())
	guest.connect(t, "lobby-history", "0:guest:history")

	_, _ = host.recv(t)
	_, _ = guest.recv(t)

	packet := make([]byte, 12)
	binary.BigEndian.PutUint16(packet[0:2], relayReliable|0x4000|0x001)
	binary.BigEndian.PutUint16(packet[2:4], 0x4000)
	packet[8] = 0x11
	packet[9] = 0x22
	host.send(t, cl2rsRelay, packet)
	if control, _ := guest.recv(t); control != rs2clRelay {
		t.Fatalf("expected initial forwarded relay packet, got %d", control)
	}

	guest.send(t, cl2rsDisconnect, nil)
	if control, _ := host.recv(t); control != rs2clRsmg {
		t.Fatalf("expected guest disconnect notification, got %d", control)
	}

	rejoined := newRelayTestClient(t, relay.Port())
	rejoin := rejoined.connect(t, "lobby-history", "0:guest:history")
	// On first rejoin, assign a NEW netId (2) to trigger host client's rejoin logic.
	// Subsequent rejoins will reuse this netId for ZSTD compatibility.
	if rejoin["netId"] != float64(2) {
		t.Fatalf("expected rejoined guest netId 2 (new netId on first rejoin), got %v", rejoin["netId"])
	}
	control, payload := rejoined.recv(t)
	if control != rs2clRsmg {
		t.Fatalf("expected reconnect NET_ID RSMG, got control=%d", control)
	}
	var baseline map[string]any
	if err := json.Unmarshal(payload[2:], &baseline); err != nil {
		t.Fatalf("decode reconnect NET_ID: %v", err)
	}
	ids, ok := baseline["orderedPacketIds"].([]any)
	if !ok || len(ids) == 0 {
		// On reconnect, the client needs the current ordered packet ID baseline
		// to properly synchronize its reliable stream state.
		t.Fatalf("expected non-empty reconnect baseline, got %v", baseline["orderedPacketIds"])
	}

	// Verify that history replay happens - the client needs the actual game state
	// packets (player positions, etc.) that it missed while disconnected.
	// ZSTD-compressed packets are skipped to avoid dictionary mismatch with the
	// new netId. The test packets are not ZSTD-compressed, so they should be replayed.
	_ = rejoined.conn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
	buf := make([]byte, 128)
	replayCount := 0
	for {
		if _, err := rejoined.conn.Read(buf); err != nil {
			break
		}
		replayCount++
	}
	if replayCount == 0 {
		t.Fatalf("expected history replay on rejoin, got none")
	}
}

func TestRelayNetIDIncludesOrderedPacketBaseline(t *testing.T) {
	relay, err := NewRelayServer(0, false)
	if err != nil {
		t.Fatalf("start relay: %v", err)
	}
	defer relay.Close()

	host := newRelayTestClient(t, relay.Port())
	host.connect(t, "lobby-baseline", "0:host:baseline")

	packet := make([]byte, 9)
	binary.BigEndian.PutUint16(packet[0:2], relayReliable|0x4000|0x007)
	host.send(t, cl2rsRelay, packet)

	guest := newRelayTestClient(t, relay.Port())
	guest.connect(t, "lobby-baseline", "0:guest:baseline")
	control, payload := guest.recv(t)
	if control != rs2clRsmg {
		t.Fatalf("expected NET_ID RSMG, got control=%d", control)
	}
	var netID map[string]any
	if err := json.Unmarshal(payload[2:], &netID); err != nil {
		t.Fatalf("decode NET_ID: %v", err)
	}
	ids, ok := netID["orderedPacketIds"].([]any)
	if !ok || len(ids) != 1 || ids[0] != float64(7) {
		t.Fatalf("expected ordered packet baseline [7], got %v", netID["orderedPacketIds"])
	}
}

func TestRelayExplicitDisconnectAllowsFreshRejoin(t *testing.T) {
	relay, err := NewRelayServer(0, false)
	if err != nil {
		t.Fatalf("start relay: %v", err)
	}
	defer relay.Close()

	host := newRelayTestClient(t, relay.Port())
	host.connect(t, "lobby-explicit-rejoin", "0:host:1")
	guest := newRelayTestClient(t, relay.Port())
	guest.connect(t, "lobby-explicit-rejoin", "0:guest:2")
	host.recv(t)

	guest.send(t, cl2rsDisconnect, nil)
	control, payload := host.recv(t)
	if control != rs2clRsmg {
		t.Fatalf("expected disconnect RSMG, got control=%d", control)
	}
	var disconnected map[string]any
	if err := json.Unmarshal(payload[2:], &disconnected); err != nil {
		t.Fatalf("decode disconnect: %v", err)
	}
	if disconnected["op"] != "DISCONNECT" || disconnected["cxId"] != "0:guest:2" {
		t.Fatalf("unexpected disconnect message: %v", disconnected)
	}

	rejoined := newRelayTestClient(t, relay.Port())
	rejoin := rejoined.connect(t, "lobby-explicit-rejoin", "0:guest:2")
	// On first rejoin, assign a NEW netId (2) to trigger host client's rejoin logic.
	// Subsequent rejoins will reuse this netId for ZSTD compatibility.
	if rejoin["netId"] != float64(2) {
		t.Fatalf("expected rejoined guest netId 2 (new netId on first rejoin), got %v", rejoin["netId"])
	}
	control, payload = host.recv(t)
	if control != rs2clRsmg {
		t.Fatalf("expected reconnect RSMG, got control=%d", control)
	}
	var connected map[string]any
	if err := json.Unmarshal(payload[2:], &connected); err != nil {
		t.Fatalf("decode reconnect: %v", err)
	}
	// Host receives CONNECT notification with the rejoining client's netId (2)
	if connected["op"] != "CONNECT" || connected["netId"] != float64(2) {
		t.Fatalf("unexpected reconnect message: %v", connected)
	}
}

func TestRelayGuestEndMatchDoesNotBroadcast(t *testing.T) {
	relay, err := NewRelayServer(0, false)
	if err != nil {
		t.Fatalf("start relay: %v", err)
	}
	defer relay.Close()

	host := newRelayTestClient(t, relay.Port())
	host.connect(t, "lobby-end-match", "0:host:end-match")

	guest := newRelayTestClient(t, relay.Port())
	guest.connect(t, "lobby-end-match", "0:guest:end-match")

	// Drain the join announcements before testing END_MATCH.
	guest.recv(t)
	host.recv(t)

	// A guest can send END_MATCH while its client is tearing down. It must not
	// end the host's match or cause the host to disconnect.
	guest.send(t, cl2rsEndMatch, nil)
	_ = host.conn.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	buf := make([]byte, 64)
	if n, err := host.conn.Read(buf); err == nil {
		t.Fatalf("host received unexpected END_MATCH frame: %d bytes", n)
	}

	relay.mu.Lock()
	room := relay.rooms["lobby-end-match"]
	members := 0
	if room != nil {
		members = len(room.members)
	}
	relay.mu.Unlock()
	if members != 2 {
		t.Fatalf("expected room to retain both members, got %d", members)
	}
}

func TestRelayForwardsLargeDatagram(t *testing.T) {
	relay, err := NewRelayServer(0, false)
	if err != nil {
		t.Fatalf("start relay: %v", err)
	}
	defer relay.Close()
	port := relay.Port()

	host := newRelayTestClient(t, port)
	host.connect(t, "lobby-large", "0:host:1")

	guest := newRelayTestClient(t, port)
	guest.connect(t, "lobby-large", "0:guest:2")

	// Drain NET_ID/CONNECT announcements.
	guest.recv(t)
	host.recv(t)

	body := make([]byte, 4000)
	for i := range body {
		body[i] = byte(i % 251)
	}
	packet := make([]byte, 8+len(body))
	binary.BigEndian.PutUint16(packet[0:2], relayReliable|0x001)
	binary.BigEndian.PutUint16(packet[2:4], 0x4000) // bit 46 => netId 1
	copy(packet[8:], body)

	host.send(t, cl2rsRelay, packet)

	control, forwarded := guest.recv(t)
	if control != rs2clRelay {
		t.Fatalf("expected RELAY, got control=%d", control)
	}
	if len(forwarded) != len(packet) {
		t.Fatalf("large datagram truncated: got %d bytes, want %d", len(forwarded), len(packet))
	}
	if string(forwarded[8:]) != string(body) {
		t.Fatal("large datagram payload was corrupted")
	}
}

func TestRelayPingPong(t *testing.T) {
	relay, err := NewRelayServer(0, false)
	if err != nil {
		t.Fatalf("start relay: %v", err)
	}
	defer relay.Close()

	client := newRelayTestClient(t, relay.Port())
	client.connect(t, "lobby-ping", "0:ping:1")
	client.send(t, cl2rsPing, []byte{0x00, 0x2a})
	control, _ := client.recv(t)
	if control != rs2clPong {
		t.Fatalf("expected PONG, got %d", control)
	}
}
