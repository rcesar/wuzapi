package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/rs/zerolog/log"
	"go.mau.fi/whatsmeow"
)

const (
	sessionStopTimeout           = 15 * time.Second
	streamReplacementMaxRetries  = 5
	streamReplacementBaseBackoff = 2 * time.Second
	livenessCheckInterval        = 30 * time.Second
	livenessFailureThreshold     = 2 * time.Minute
	streamReplacementResetAfter  = 10 * time.Minute
)

var errSessionAlreadyOwned = errors.New("session is owned by another wuzapi process")

type sessionControl struct {
	userID     string
	generation uint64

	stop    chan struct{}
	restart chan string
	done    chan struct{}
	kill    chan bool

	stopOnce sync.Once
	doneOnce sync.Once
}

func newSessionControl(userID string, generation uint64) *sessionControl {
	return &sessionControl{
		userID:     userID,
		generation: generation,
		stop:       make(chan struct{}),
		restart:    make(chan string, 1),
		done:       make(chan struct{}),
		kill:       make(chan bool, 1),
	}
}

func (sc *sessionControl) requestStop() {
	if sc == nil {
		return
	}
	sc.stopOnce.Do(func() {
		close(sc.stop)
		select {
		case sc.kill <- true:
		default:
		}
	})
}

func (sc *sessionControl) requestRestart(reason string) {
	if sc == nil {
		return
	}
	select {
	case <-sc.stop:
		return
	default:
	}
	select {
	case sc.restart <- reason:
	default:
	}
}

func (sc *sessionControl) closeDone() {
	if sc == nil {
		return
	}
	sc.doneOnce.Do(func() { close(sc.done) })
}

var sessionRegistry = struct {
	sync.Mutex
	current        map[string]*sessionControl
	nextGeneration uint64
}{
	current: make(map[string]*sessionControl),
}

func currentSession(userID string) *sessionControl {
	sessionRegistry.Lock()
	sc := sessionRegistry.current[userID]
	sessionRegistry.Unlock()
	return sc
}

func sessionGeneration(sc *sessionControl) uint64 {
	if sc == nil {
		return 0
	}
	return sc.generation
}

func reserveSession(userID string) (*sessionControl, bool) {
	sessionRegistry.Lock()
	defer sessionRegistry.Unlock()
	if _, exists := sessionRegistry.current[userID]; exists {
		return nil, false
	}
	sessionRegistry.nextGeneration++
	sc := newSessionControl(userID, sessionRegistry.nextGeneration)
	sessionRegistry.current[userID] = sc
	return sc, true
}

func releaseSession(sc *sessionControl) {
	if sc == nil {
		return
	}
	sessionRegistry.Lock()
	if current := sessionRegistry.current[sc.userID]; current == sc {
		delete(sessionRegistry.current, sc.userID)
	}
	sessionRegistry.Unlock()
	sc.closeDone()
}

func stopAndWaitForSession(userID string, timeout time.Duration) error {
	sc := currentSession(userID)
	if sc == nil {
		return nil
	}

	log.Info().Str("userID", userID).Uint64("generation", sc.generation).Msg("Stopping previous session before creating a new client")
	sc.requestStop()

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-sc.done:
		return nil
	case <-timer.C:
		return fmt.Errorf("timed out waiting for session generation %d to stop", sc.generation)
	}
}

func (mycli *MyClient) startLivenessWatchdog(ctx context.Context) {
	ticker := time.NewTicker(livenessCheckInterval)
	defer ticker.Stop()

	var disconnectedSince time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		if mycli.WAClient.IsConnected() || !mycli.WAClient.IsLoggedIn() {
			disconnectedSince = time.Time{}
			continue
		}

		if disconnectedSince.IsZero() {
			disconnectedSince = time.Now()
			continue
		}
		if time.Since(disconnectedSince) < livenessFailureThreshold {
			continue
		}

		lastConnected := time.Unix(0, mycli.lastConnected.Load())
		lastKeepAlive := time.Unix(0, mycli.lastKeepAlive.Load())
		log.Warn().
			Str("userID", mycli.userID).
			Uint64("generation", sessionGeneration(mycli.session)).
			Time("lastConnected", lastConnected).
			Time("lastKeepAlive", lastKeepAlive).
			Dur("disconnectedFor", time.Since(disconnectedSince)).
			Msg("Session liveness check failed; scheduling client replacement")
		mycli.scheduleSessionReplacement("liveness")
		return
	}
}

type sessionLease struct {
	conn *sql.Conn
	key  string
}

// acquireSessionLease prevents two WuzAPI processes sharing the same
// WhatsApp device store when the application is backed by PostgreSQL. SQLite
// deployments must run a single WuzAPI replica because it has no equivalent
// per-session advisory lock.
func acquireSessionLease(ctx context.Context, db *sqlx.DB, userID string) (*sessionLease, error) {
	if db == nil || db.DriverName() != "postgres" {
		return nil, nil
	}

	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("open session lease connection: %w", err)
	}

	key := "wuzapi:whatsapp-session:" + userID
	var acquired bool
	if err := conn.QueryRowContext(ctx, "SELECT pg_try_advisory_lock(hashtext($1))", key).Scan(&acquired); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("acquire session advisory lock: %w", err)
	}
	if !acquired {
		_ = conn.Close()
		return nil, errSessionAlreadyOwned
	}

	return &sessionLease{conn: conn, key: key}, nil
}

func (lease *sessionLease) release(ctx context.Context) {
	if lease == nil || lease.conn == nil {
		return
	}
	var released bool
	if err := lease.conn.QueryRowContext(ctx, "SELECT pg_advisory_unlock(hashtext($1))", lease.key).Scan(&released); err != nil {
		log.Warn().Err(err).Msg("Failed to release session advisory lock")
	} else if !released {
		log.Warn().Str("key", lease.key).Msg("Session advisory lock was not held during release")
	}
	if err := lease.conn.Close(); err != nil {
		log.Warn().Err(err).Msg("Failed to close session lease connection")
	}
}

// nextReplacementCount returns the restart counter after an attempt that ran for
// uptime. An attempt that stayed up long enough is not part of a rapid loop, so
// the lifetime cap only applies to restarts in quick succession.
func nextReplacementCount(count int, uptime time.Duration) int {
	if uptime >= streamReplacementResetAfter {
		count = 0
	}
	return count + 1
}

// Guarded by proxyPoolMu, like session start reservations.
var deletingSessions = make(map[string]bool)

func reserveSessionDeletion(userID string) error {
	proxyPoolMu.Lock()
	defer proxyPoolMu.Unlock()
	if deletingSessions[userID] {
		return errors.New("user deletion is already in progress")
	}
	deletingSessions[userID] = true
	return nil
}

func releaseSessionDeletion(userID string) {
	proxyPoolMu.Lock()
	delete(deletingSessions, userID)
	proxyPoolMu.Unlock()
}

var errSessionActive = errors.New("session is active; disconnect and wait for shutdown first")

// Cancel both initial connection work and retry/QR waits on disconnect. The
// caller also cancels on early return so the watcher never outlives the session.
func sessionContext(kill <-chan bool) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		select {
		case <-kill:
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}

// qrPairingFailed reports whether a closed QR channel ended without a login:
// no success event, and the client isn't logged in (whatsmeow reports an
// unexpected-state event when pairing already happened before the channel
// was set up). A pairing error can come after whatsmeow already set
// Store.ID (e.g. the device store failed to save), so Store.ID alone can't
// tell. Passkey errors leave the channel open and never reach this check.
func qrPairingFailed(paired bool, client *whatsmeow.Client) bool {
	return !paired && !client.IsLoggedIn()
}

// A manual disconnect can stop Whatsmeow's QR emitter without closing its
// output channel. Session shutdown must not depend on that channel closing.
func receiveSessionQR(ctx context.Context, qrChan <-chan whatsmeow.QRChannelItem) (whatsmeow.QRChannelItem, bool) {
	if ctx.Err() != nil {
		return whatsmeow.QRChannelItem{}, false
	}
	select {
	case <-ctx.Done():
		return whatsmeow.QRChannelItem{}, false
	case evt, ok := <-qrChan:
		return evt, ok
	}
}

// A registered goroutine owns its proxy until it has finished shutting down,
// including QR pairing, connection retries and WhatsApp automatic reconnects.
func sessionActive(userID string) bool {
	if _, registered := getKillChannel(userID); registered {
		return true
	}
	client := clientManager.GetWhatsmeowClient(userID)
	return currentSession(userID) != nil || (client != nil && client.IsConnected())
}

// prepareClientStart reserves the session before the caller starts a goroutine.
// Pool assignment and reservation share the lock used by release and explicit
// proxy updates, so release cannot slip between assignment and startup.
// Startup reconnects preserve the existing proxy without assigning a new one.
func (s *server) prepareClientStart(userID string, usePool bool) (chan bool, string, error) {
	proxyPoolMu.Lock()
	defer proxyPoolMu.Unlock()
	if deletingSessions[userID] {
		return nil, "", errors.New("user deletion is in progress")
	}
	if sessionActive(userID) {
		return nil, "", errSessionActive
	}
	var exists bool
	if err := s.db.QueryRow(s.db.Rebind(`SELECT EXISTS(SELECT 1 FROM users WHERE id=?)`), userID).Scan(&exists); err != nil {
		return nil, "", err
	}
	if !exists {
		return nil, "", errors.New("user no longer exists")
	}

	var proxyURL string
	if usePool {
		var err error
		proxyURL, err = s.proxyForConnectLocked(userID)
		if err != nil {
			return nil, "", err
		}
	}
	session, reserved := reserveSession(userID)
	if !reserved {
		return nil, "", errSessionActive
	}
	setKillChannel(userID, session.kill)
	return session.kill, proxyURL, nil
}

// clearSessionQRCode cleans up transient state without changing whether the
// user should reconnect on the next server startup.
func (s *server) clearSessionQRCode(userID string) error {
	_, err := s.db.Exec(`UPDATE users SET qrcode='' WHERE id=$1`, userID)
	return err
}

// connectSessionWithRetry returns success as soon as any attempt succeeds.
func connectSessionWithRetry(ctx context.Context, connect func(context.Context) error, attempts int, baseWait time.Duration) error {
	var lastErr error

	for attempt := 0; attempt < attempts; attempt++ {
		if attempt > 0 {
			waitTime := time.Duration(attempt) * baseWait
			log.Warn().
				Int("attempt", attempt+1).
				Int("max_retries", attempts).
				Dur("wait_time", waitTime).
				Msg("Retrying connection after delay")
			timer := time.NewTimer(waitTime)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}

		err := connect(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err == nil {
			log.Info().
				Int("attempt", attempt+1).
				Msg("Successfully connected to WhatsApp")
			return nil
		}

		lastErr = err
		log.Warn().
			Err(err).
			Int("attempt", attempt+1).
			Int("max_retries", attempts).
			Msg("Failed to connect to WhatsApp")
	}

	return lastErr
}

// Wait for the owner to finish its deferred cleanup before removing its store.
func waitForSessionStop(ctx context.Context, userID string) error {
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		if _, running := getKillChannel(userID); !running {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// sessionDeletionClient allows the local-only recovery contract to be tested
// without opening a live WhatsApp connection.
type sessionDeletionClient interface {
	IsConnected() bool
	Logout(context.Context) error
	Disconnect()
}

func disconnectSessionForDeletion(ctx context.Context, client sessionDeletionClient, preserveDevices bool) error {
	var err error
	if !preserveDevices && client.IsConnected() {
		err = client.Logout(ctx)
	}
	// A failed remote logout must not prevent local session shutdown.
	client.Disconnect()
	return err
}
