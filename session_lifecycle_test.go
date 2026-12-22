package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/go-resty/resty/v2"
	"github.com/gorilla/mux"
	"github.com/jmoiron/sqlx"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
)

func resetSessionRegistryForTest(t *testing.T) {
	t.Helper()
	sessionRegistry.Lock()
	sessionRegistry.current = make(map[string]*sessionControl)
	sessionRegistry.nextGeneration = 0
	sessionRegistry.Unlock()
}

func TestReserveSessionPreventsDuplicateClients(t *testing.T) {
	resetSessionRegistryForTest(t)

	first, ok := reserveSession("session-owner")
	if !ok {
		t.Fatal("first session reservation failed")
	}
	defer releaseSession(first)

	if second, ok := reserveSession("session-owner"); ok || second != nil {
		t.Fatal("second session reservation succeeded while the first session was active")
	}
	if got := currentSession("session-owner"); got != first {
		t.Fatal("currentSession returned a different session control")
	}
}

func TestConcurrentReserveSessionHasSingleOwner(t *testing.T) {
	resetSessionRegistryForTest(t)

	const attempts = 32
	var wg sync.WaitGroup
	owners := make(chan *sessionControl, attempts)
	wg.Add(attempts)
	for i := 0; i < attempts; i++ {
		go func() {
			defer wg.Done()
			if session, ok := reserveSession("concurrent-session"); ok {
				owners <- session
			}
		}()
	}
	wg.Wait()
	close(owners)

	var owner *sessionControl
	for session := range owners {
		if owner != nil {
			t.Fatal("more than one concurrent session reservation succeeded")
		}
		owner = session
	}
	if owner == nil {
		t.Fatal("no concurrent session reservation succeeded")
	}
	releaseSession(owner)
}

func TestRestartDoesNotAllowConcurrentReservation(t *testing.T) {
	resetSessionRegistryForTest(t)

	session, ok := reserveSession("autoreconnect-session")
	if !ok {
		t.Fatal("session reservation failed")
	}
	session.requestRestart("stream_replaced")
	if replacement, ok := reserveSession("autoreconnect-session"); ok || replacement != nil {
		t.Fatal("a replacement session was reserved before the old session stopped")
	}
	releaseSession(session)
}

func TestScheduleSessionReplacementRequestsRestart(t *testing.T) {
	resetSessionRegistryForTest(t)

	session, ok := reserveSession("stream-error-session")
	if !ok {
		t.Fatal("session reservation failed")
	}
	defer releaseSession(session)

	mycli := &MyClient{userID: "stream-error-session", session: session}
	mycli.scheduleSessionReplacement("stream_error")

	select {
	case reason := <-session.restart:
		if reason != "stream_error" {
			t.Fatalf("restart reason = %q, want stream_error", reason)
		}
	default:
		t.Fatal("session replacement was not requested")
	}
}

func TestStopAndWaitForSessionWaitsForOwner(t *testing.T) {
	resetSessionRegistryForTest(t)

	sc, ok := reserveSession("session-stop")
	if !ok {
		t.Fatal("session reservation failed")
	}
	go func() {
		<-sc.stop
		releaseSession(sc)
	}()

	if err := stopAndWaitForSession("session-stop", time.Second); err != nil {
		t.Fatalf("stopAndWaitForSession returned error: %v", err)
	}
	if got := currentSession("session-stop"); got != nil {
		t.Fatal("session remained registered after the owner stopped")
	}
}

func TestSessionGenerationChangesAfterRelease(t *testing.T) {
	resetSessionRegistryForTest(t)

	first, ok := reserveSession("session-generation")
	if !ok {
		t.Fatal("first session reservation failed")
	}
	releaseSession(first)

	second, ok := reserveSession("session-generation")
	if !ok {
		t.Fatal("second session reservation failed")
	}
	defer releaseSession(second)
	if second.generation <= first.generation {
		t.Fatalf("second generation = %d, first generation = %d", second.generation, first.generation)
	}
}

func TestClientManagerConditionalCleanupPreservesNewSession(t *testing.T) {
	manager := NewClientManager()
	userID := "conditional-cleanup"

	oldClient := &whatsmeow.Client{}
	newClient := &whatsmeow.Client{}
	manager.SetWhatsmeowClient(userID, newClient)
	if manager.DeleteWhatsmeowClientIf(userID, oldClient) {
		t.Fatal("stale client cleanup removed the current WhatsApp client")
	}
	if manager.GetWhatsmeowClient(userID) != newClient {
		t.Fatal("current WhatsApp client was not preserved")
	}

	oldHTTP := resty.New()
	newHTTP := resty.New()
	manager.SetHTTPClient(userID, newHTTP)
	if manager.DeleteHTTPClientIf(userID, oldHTTP) {
		t.Fatal("stale client cleanup removed the current HTTP client")
	}
	if manager.GetHTTPClient(userID) != newHTTP {
		t.Fatal("current HTTP client was not preserved")
	}

	oldMyClient := &MyClient{}
	newMyClient := &MyClient{}
	manager.SetMyClient(userID, newMyClient)
	if manager.DeleteMyClientIf(userID, oldMyClient) {
		t.Fatal("stale client cleanup removed the current MyClient")
	}
	if manager.GetMyClient(userID) != newMyClient {
		t.Fatal("current MyClient was not preserved")
	}
}

func TestSessionQRNormalClosure(t *testing.T) {
	qr := make(chan whatsmeow.QRChannelItem, 2)
	qr <- whatsmeow.QRChannelItem{Event: "code", Code: "test-code"}
	qr <- whatsmeow.QRChannelSuccess
	close(qr)
	for _, want := range []string{"code", "success"} {
		evt, ok := receiveSessionQR(context.Background(), qr)
		if !ok || evt.Event != want {
			t.Fatalf("event=%q ok=%v, want %q", evt.Event, ok, want)
		}
	}
	if _, ok := receiveSessionQR(context.Background(), qr); ok {
		t.Fatal("closed QR channel reported an event")
	}
}

func TestQRPairingFailed(t *testing.T) {
	client := whatsmeow.NewClient(&store.Device{}, nil)
	if !qrPairingFailed(false, client) {
		t.Fatal("a QR channel that closed without success or login was not reported as failed")
	}
	if qrPairingFailed(true, client) {
		t.Fatal("a QR channel that reported success was reported as failed")
	}

	// A pairing error can come after whatsmeow stored the device ID.
	id := types.NewJID("123456789", types.DefaultUserServer)
	client.Store.ID = &id
	if !qrPairingFailed(false, client) {
		t.Fatal("a pairing error after the device ID was stored was not reported as failed")
	}
}

func TestSessionQRCanceledBeforeReceive(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	qr := make(chan whatsmeow.QRChannelItem, 1)
	qr <- whatsmeow.QRChannelSuccess
	if _, ok := receiveSessionQR(ctx, qr); ok {
		t.Fatal("processed a buffered QR event after cancellation")
	}
}

func TestFullDeletionCancelsOpenQRChannel(t *testing.T) {
	s := makeTestServer(t)
	const userID = "delete-open-qr"
	insertDeviceTestUser(t, s, userID, "", "")
	kill := make(chan bool, 1)
	setKillChannel(userID, kill)
	t.Cleanup(func() { deleteKillChannel(userID, kill) })
	otherKill := make(chan bool, 1)
	setKillChannel("qr-other-session", otherKill)
	t.Cleanup(func() { deleteKillChannel("qr-other-session", otherKill) })
	ctx, cancel := sessionContext(kill)
	defer cancel()
	qr := make(chan whatsmeow.QRChannelItem)
	ownerDone := make(chan struct{})
	go func() {
		defer close(ownerDone)
		defer deleteKillChannel(userID, kill)
		for {
			if _, ok := receiveSessionQR(ctx, qr); !ok {
				return
			}
		}
	}()
	// Synchronize with the owner consuming QR events before requesting deletion.
	select {
	case qr <- whatsmeow.QRChannelItem{Event: "code", Code: "test-code"}:
	case <-time.After(2 * time.Second):
		t.Fatal("session owner did not start consuming QR events")
	}
	// Leave qr open, as Whatsmeow can do after an expected disconnect.
	response := httptest.NewRecorder()
	req := mux.SetURLVars(httptest.NewRequest(http.MethodDelete, "/", nil), map[string]string{"id": userID})
	s.DeleteUserComplete()(response, req)
	if response.Code != http.StatusOK {
		t.Fatalf("%d %s", response.Code, response.Body.String())
	}
	select {
	case <-ownerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("QR session owner did not exit")
	}
	if _, running := getKillChannel(userID); running {
		t.Fatal("deleted session still registered")
	}
	var count int
	if err := s.db.Get(&count, `SELECT COUNT(*) FROM users WHERE id=$1`, userID); err != nil || count != 0 {
		t.Fatalf("user retained: count=%d err=%v", count, err)
	}
	if ch, running := getKillChannel("qr-other-session"); !running || ch != otherKill {
		t.Fatal("another session's registration changed")
	}
	select {
	case <-otherKill:
		t.Fatal("another session was signaled")
	default:
	}
}

func TestSessionConnectRetry(t *testing.T) {
	failure := errors.New("temporary connection failure")
	for _, successAt := range []int{1, 2, 3, 0} {
		t.Run(map[int]string{1: "first attempt", 2: "second attempt", 3: "last attempt", 0: "exhausted"}[successAt], func(t *testing.T) {
			calls := 0
			err := connectSessionWithRetry(context.Background(), func(context.Context) error {
				calls++
				if calls == successAt {
					return nil
				}
				return failure
			}, 3, 0)
			if successAt == 0 {
				if !errors.Is(err, failure) || calls != 3 {
					t.Fatalf("calls=%d err=%v", calls, err)
				}
			} else if err != nil || calls != successAt {
				t.Fatalf("successful retry treated as failure: calls=%d err=%v", calls, err)
			}
		})
	}
}

func TestSessionConnectRetryCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	calls := 0
	err := connectSessionWithRetry(ctx, func(context.Context) error {
		calls++
		cancel()
		return errors.New("dial interrupted")
	}, 3, time.Hour)
	if !errors.Is(err, context.Canceled) || calls != 1 {
		t.Fatalf("calls=%d err=%v", calls, err)
	}
}

func TestSessionCleanupPreservesReconnectState(t *testing.T) {
	db, err := sqlx.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(`CREATE TABLE users (id TEXT PRIMARY KEY, connected INTEGER, qrcode TEXT, events TEXT);
 INSERT INTO users VALUES ('session', 1, 'old QR', 'Message')`); err != nil {
		t.Fatal(err)
	}
	s := &server{db: db}
	check := func(want int) {
		t.Helper()
		var connected int
		var qr, events string
		if err := db.QueryRow(`SELECT connected,qrcode,events FROM users WHERE id='session'`).Scan(&connected, &qr, &events); err != nil {
			t.Fatal(err)
		}
		if connected != want || qr != "" || events != "Message" {
			t.Fatalf("connected=%d qr=%q events=%q", connected, qr, events)
		}
	}
	// Failed startup connection must remain eligible for the next restart.
	if err := s.clearSessionQRCode("session"); err != nil {
		t.Fatal(err)
	}
	check(1)
	// Explicit disconnect/logout disables reconnect, and cleanup must preserve it.
	if err := s.setDisconnectedState("session", false); err != nil {
		t.Fatal(err)
	}
	if err := s.clearSessionQRCode("session"); err != nil {
		t.Fatal(err)
	}
	check(0)
}
