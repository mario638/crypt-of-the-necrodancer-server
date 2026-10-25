package main

import "testing"

func TestAdoptRTTProfileMigratesLobby(t *testing.T) {
	f := newFacade(defaultGameID, defaultPlayerName, false)
	token := "0123456789abcdef0123456789abcdef"
	oldID, _ := f.profileForSession(token)
	if oldID == "" || oldID == "416cbedc-20f0-89ac-5ded-7e8728ee77ec" {
		t.Fatalf("unexpected recovered profile %q", oldID)
	}

	f.mu.Lock()
	f.lobbies[oldID] = &lobby{
		ID:         oldID,
		OwnerID:    oldID,
		OwnerName:  "Player",
		Name:       "Principante",
		MaxPlayers: 8,
		Players:    []string{oldID},
		Data:       map[string]any{"NAME": "Principante"},
		Open:       true,
	}
	f.customEntities[oldID] = map[string]map[string]any{"LobbyMeta": {"NAME": "Principante"}}
	f.mu.Unlock()

	realID := "416cbedc-20f0-89ac-5ded-7e8728ee77ec"
	f.adoptRTTProfile(realID, token)

	f.mu.Lock()
	session := f.sessions[token]
	migrated := f.lobbies[realID]
	entities := f.customEntities[realID]
	f.mu.Unlock()

	if session == nil || session.ProfileID != realID {
		t.Fatalf("session not remapped: %#v", session)
	}
	if migrated == nil {
		t.Fatal("lobby was not migrated to the real profile id")
	}
	if migrated.OwnerID != realID || len(migrated.Players) != 1 || migrated.Players[0] != realID {
		t.Fatalf("lobby owner/members not migrated: owner=%s players=%v", migrated.OwnerID, migrated.Players)
	}
	if entities == nil || entities["LobbyMeta"] == nil {
		t.Fatal("custom entity not migrated")
	}
	if f.findLobbyByID(oldID) == nil {
		t.Fatal("old lobby id alias is not resolvable")
	}
	if f.findLobbyByID("bc:"+oldID) == nil {
		t.Fatal("bc: alias is not resolvable")
	}
	if f.findLobbyByID("bc:"+realID) == nil {
		t.Fatal("real lobby id is not resolvable")
	}
}
