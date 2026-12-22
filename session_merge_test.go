package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-resty/resty/v2"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waSyncAction"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

// The kill channel and the session registry must stay one reservation: a stop
// through either one cancels the owner and frees both.
func TestClientStartReservationIsShared(t *testing.T) {
	resetSessionRegistryForTest(t)
	s := makeTestServer(t)
	const userID = "shared-reservation"
	insertDeviceTestUser(t, s, userID, "", "")

	kill, _, err := s.prepareClientStart(userID, false)
	if err != nil {
		t.Fatal(err)
	}
	if sc := currentSession(userID); sc == nil || sc.kill != kill {
		t.Fatal("prepareClientStart did not register the session control")
	}
	if _, _, err := s.prepareClientStart(userID, false); !errors.Is(err, errSessionActive) {
		t.Fatalf("second start err=%v, want errSessionActive", err)
	}
	ctx, cancel := sessionContext(kill)
	defer cancel()
	go func() {
		<-ctx.Done()
		deleteKillChannel(userID, kill)
	}()
	if err := stopAndWaitForSession(userID, 2*time.Second); err != nil {
		t.Fatal(err)
	}
	if sessionActive(userID) {
		t.Fatal("session still active after stop")
	}
	next, _, err := s.prepareClientStart(userID, false)
	if err != nil {
		t.Fatalf("restart after stop: %v", err)
	}
	deleteKillChannel(userID, next)
}

func TestStartClientRequiresReservation(t *testing.T) {
	resetSessionRegistryForTest(t)
	(&server{}).startClient("unreserved", "", "", make(chan bool, 1)) // must not touch the nil db
	if clientManager.GetWhatsmeowClient("unreserved") != nil {
		t.Fatal("client created without a reservation")
	}
}

func TestReplacementKeepsStartupReconnect(t *testing.T) {
	s := makeTestServer(t)
	const userID = "replacement-connected"
	insertDeviceTestUser(t, s, userID, "", "")
	if _, err := s.db.Exec(`UPDATE users SET connected=1 WHERE id=$1`, userID); err != nil {
		t.Fatal(err)
	}
	(&MyClient{userID: userID, db: s.db, session: newSessionControl(userID, 1)}).scheduleSessionReplacement("stream_error")
	var connected int
	if err := s.db.Get(&connected, `SELECT connected FROM users WHERE id=$1`, userID); err != nil || connected != 1 {
		t.Fatalf("connected=%d err=%v, want 1", connected, err)
	}
}

func captureWebhookEvents(t *testing.T, userID, token, subscriptions string) <-chan string {
	t.Helper()
	t.Setenv("WEBHOOK_FORMAT", "json")
	received := make(chan string, 4)
	hook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload struct {
			Type string `json:"type"`
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Error(err)
		}
		received <- payload.Type
	}))
	userinfocache.SetDefault(token, Values{m: map[string]string{"Id": userID, "Events": subscriptions, "Webhook": hook.URL}})
	clientManager.SetHTTPClient(userID, resty.New())
	t.Cleanup(func() {
		hook.Close()
		deleteCachedUserInfo(token)
		clientManager.DeleteHTTPClient(userID)
	})
	return received
}

func TestArchiveSendsNativeAndWatchdogEvents(t *testing.T) {
	s := makeTestServer(t)
	const userID, token = "archive-events", "archive-events-token"
	insertDeviceTestUser(t, s, userID, "", "")
	received := captureWebhookEvents(t, userID, token, "Archive,ChatArchive")
	client := whatsmeow.NewClient(&store.Device{}, nil)
	mycli := &MyClient{WAClient: client, userID: userID, token: token, db: s.db, s: s}
	archived := true
	evt := &events.Archive{
		JID:       types.NewJID("5511999999999", types.DefaultUserServer),
		Timestamp: time.Now(),
		Action:    &waSyncAction.ArchiveChatAction{Archived: &archived},
	}
	mycli.myEventHandler(evt)

	got := map[string]bool{}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for len(got) < 2 {
		select {
		case name := <-received:
			got[name] = true
		case <-ctx.Done():
			t.Fatalf("events=%v, want Archive and ChatArchive", got)
		}
	}
	if !got["Archive"] || !got["ChatArchive"] {
		t.Fatalf("events=%v, want Archive and ChatArchive", got)
	}
}
