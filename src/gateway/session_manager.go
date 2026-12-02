package main

import (
	"bufio"
	"log"
	"net"
	"path/filepath"
	"sync"
	"time"

	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/state"
)

const reservationTTL = 30 * time.Second

type clientReservation struct {
	estimatedBytes uint64
	expiresAt      time.Time
}

// SessionManager manages active client sessions, local disk snapshots, pending
// router load reservations, and cross-gateway state replication via gateway_control.
type SessionManager struct {
	mu           sync.RWMutex
	sessions     map[string]*ClientSession
	reservations map[string]clientReservation
	history      map[string]PersistedSession
	store        *state.ClientStore[PersistedSession]
	aborted      *state.ExpiringSet
	finished     *state.ExpiringSet
	controlSync  middleware.Middleware
}

// NewSessionManager creates a new SessionManager instance.
func NewSessionManager() *SessionManager {
	aborted, _ := state.NewExpiringSet("", state.DefaultEntryTTL)
	finished, _ := state.NewExpiringSet("", state.DefaultEntryTTL)
	return &SessionManager{
		sessions:     make(map[string]*ClientSession),
		reservations: make(map[string]clientReservation),
		history:      make(map[string]PersistedSession),
		aborted:      aborted,
		finished:     finished,
	}
}

// EnablePersistence attaches disk persistence at dir and optional control broadcast middleware.
func (m *SessionManager) EnablePersistence(dir string, controlSync middleware.Middleware) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	aborted, err := state.NewExpiringSet(filepath.Join(dir, "aborted_clients.bin"), state.DefaultEntryTTL)
	if err != nil {
		return err
	}
	finished, err := state.NewExpiringSet(filepath.Join(dir, "finished_clients.bin"), state.DefaultEntryTTL)
	if err != nil {
		return err
	}
	m.aborted = aborted
	m.finished = finished
	m.controlSync = controlSync
	m.store = state.NewClientStore[PersistedSession](filepath.Join(dir, "sessions"), encodePersistedSession, decodePersistedSession)
	loaded, err := m.store.LoadAll()
	if err != nil {
		return err
	}
	for cid, snap := range loaded {
		if snap.Aborted {
			m.aborted.Add(cid)
			_ = m.store.Drop(cid)
			continue
		}
		if snap.Finished {
			m.finished.Add(cid)
			_ = m.store.Drop(cid)
			continue
		}
		m.history[cid] = snap
	}
	if len(loaded) > 0 {
		log.Printf("[Gateway] Recovered %d client session states from disk", len(loaded))
	}
	return nil
}

// ReserveClient records a committed load reservation from a Router before the client
// opens its TCP session to this Gateway, preventing concurrent Routers from seeing stale load.
func (m *SessionManager) ReserveClient(clientID string, estimatedBytes uint64) {
	if clientID == "" {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	m.reservations[clientID] = clientReservation{
		estimatedBytes: estimatedBytes,
		expiresAt:      time.Now().Add(reservationTTL),
	}
	if active, ok := m.sessions[clientID]; ok {
		active.queriesMu.Lock()
		if estimatedBytes > active.state.EstimatedBytes {
			active.state.EstimatedBytes = estimatedBytes
		}
		active.queriesMu.Unlock()
	}
	prior, ok := m.history[clientID]
	if !ok {
		prior = newPersistedSession(clientID)
	}
	if estimatedBytes > prior.EstimatedBytes {
		prior.EstimatedBytes = estimatedBytes
	}
	m.history[clientID] = prior
}

// RemainingLoad computes the total remaining bytes to ingest across all active sessions
// and non-expired router reservations, plus the number of active/reserved clients.
func (m *SessionManager) RemainingLoad() (remainingBytes uint64, activeClients uint32) {
	now := time.Now()
	m.mu.Lock()
	defer m.mu.Unlock()

	for cid, s := range m.sessions {
		delete(m.reservations, cid)
		remainingBytes += s.RemainingBytes()
		activeClients++
	}
	for cid, res := range m.reservations {
		if now.After(res.expiresAt) {
			delete(m.reservations, cid)
			continue
		}
		if prior, ok := m.history[cid]; ok && prior.IngestionDone {
			// Client already completed ingestion before failing over for results
			activeClients++
			continue
		}
		remainingBytes += res.estimatedBytes
		activeClients++
	}
	return remainingBytes, activeClients
}

// Register adds a new client session to the manager, restoring any prior progress
// recorded on disk, reserved by a Router, or replicated from another gateway.
func (m *SessionManager) Register(clientID string, conn net.Conn, r ...*bufio.Reader) *ClientSession {
	m.mu.Lock()
	defer m.mu.Unlock()

	if prev, exists := m.sessions[clientID]; exists {
		_ = prev.Close()
	}

	session := NewClientSession(clientID, conn, r...)
	if res, ok := m.reservations[clientID]; ok {
		session.state.EstimatedBytes = res.estimatedBytes
		delete(m.reservations, clientID)
	}
	if prior, ok := m.history[clientID]; ok {
		session.queriesMu.Lock()
		session.state.Merge(prior)
		session.queriesMu.Unlock()
	}
	if m.IsFinished(clientID) {
		session.queriesMu.Lock()
		session.state.Finished = true
		session.state.IngestionDone = true
		session.queriesMu.Unlock()
	}
	m.sessions[clientID] = session
	return session
}

// SyncSession persists the current state of session to disk and broadcasts it to peer gateways.
func (m *SessionManager) SyncSession(session *ClientSession) {
	snap := session.Snapshot()
	m.persistAndBroadcast(snap, true)
}

// ApplyRemoteSync merges a session state update received from a peer gateway via gateway_control.
func (m *SessionManager) ApplyRemoteSync(snap PersistedSession) {
	if snap.ClientID == "" {
		return
	}
	if snap.Aborted {
		if !m.IsAborted(snap.ClientID) {
			log.Printf("[Gateway] event=CLIENT_ABORT_APPLIED client=%s source=peer_sync", snap.ClientID)
		}
		m.dropAbortedLocal(snap.ClientID)
		return
	}
	if m.IsAborted(snap.ClientID) {
		return
	}
	if !snap.Finished && m.IsFinished(snap.ClientID) {
		return
	}
	m.persistAndBroadcast(snap, false)
}

// IsFinished reports whether clientID recently completed all queries.
func (m *SessionManager) IsFinished(clientID string) bool {
	return m.finished != nil && m.finished.Has(clientID)
}

// IsAborted reports whether clientID was recently aborted.
func (m *SessionManager) IsAborted(clientID string) bool {
	return m.aborted != nil && m.aborted.Has(clientID)
}

// MarkAborted marks clientID as aborted, cleans up local state and queues, and
// notifies peer gateways. Returns false if clientID was already aborted.
func (m *SessionManager) MarkAborted(clientID string) bool {
	if clientID == "" {
		return false
	}
	if m.aborted != nil && !m.aborted.Add(clientID) {
		return false
	}

	ctrl := m.dropAbortedLocal(clientID)
	if ctrl != nil {
		_ = ctrl.Send(SerializeSessionSync(PersistedSession{
			ClientID: clientID,
			Aborted:  true,
		}))
	}
	return true
}

func (m *SessionManager) dropAbortedLocal(clientID string) middleware.Middleware {
	if m.aborted != nil {
		m.aborted.Add(clientID)
	}
	m.mu.Lock()
	session := m.sessions[clientID]
	delete(m.sessions, clientID)
	delete(m.reservations, clientID)
	delete(m.history, clientID)
	store := m.store
	ctrl := m.controlSync
	m.mu.Unlock()

	if session != nil {
		session.DeleteResultsQueue()
		_ = session.Close()
	}
	if store != nil {
		_ = store.Drop(clientID)
	}
	return ctrl
}

func (m *SessionManager) persistAndBroadcast(snap PersistedSession, broadcast bool) {
	m.mu.Lock()
	merged := m.history[snap.ClientID].Clone()
	merged.Merge(snap)
	if merged.Finished && m.finished != nil {
		m.finished.Add(snap.ClientID)
	}
	if merged.Finished || merged.Aborted {
		delete(m.reservations, snap.ClientID)
		delete(m.history, snap.ClientID)
	} else {
		m.history[snap.ClientID] = merged
	}
	var notifyFinished *ClientSession
	if active, ok := m.sessions[snap.ClientID]; ok && !broadcast {
		active.queriesMu.Lock()
		active.state.Merge(merged)
		if active.state.Finished {
			notifyFinished = active
		}
		active.queriesMu.Unlock()
	}
	store := m.store
	ctrl := m.controlSync
	m.mu.Unlock()

	if notifyFinished != nil {
		notifyFinished.NotifyRemoteFinished()
	}

	if store != nil {
		if merged.Finished || merged.Aborted {
			_ = store.Drop(snap.ClientID)
		} else {
			_ = store.Save(snap.ClientID, merged)
		}
	}
	if broadcast && ctrl != nil {
		_ = ctrl.Send(SerializeSessionSync(merged))
	}
}

// Flush persists all active sessions to disk on clean shutdown.
func (m *SessionManager) Flush() {
	m.mu.RLock()
	active := make([]*ClientSession, 0, len(m.sessions))
	for _, s := range m.sessions {
		active = append(active, s)
	}
	m.mu.RUnlock()

	for _, s := range active {
		m.SyncSession(s)
	}
}

// Get retrieves an active client session by clientID.
func (m *SessionManager) Get(clientID string) (*ClientSession, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	session, exists := m.sessions[clientID]
	return session, exists
}

// Remove syncs, closes, and unregisters a client session.
func (m *SessionManager) Remove(clientID string) {
	m.mu.Lock()
	session, exists := m.sessions[clientID]
	if exists {
		delete(m.sessions, clientID)
	}
	m.mu.Unlock()

	if exists {
		m.SyncSession(session)
		_ = session.Close()
	}
}

// Count returns the number of currently active sessions.
func (m *SessionManager) Count() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.sessions)
}

// DrainAll signals all active sessions to finish their current in-flight batch and stop.
func (m *SessionManager) DrainAll() {
	m.mu.RLock()
	sessions := make([]*ClientSession, 0, len(m.sessions))
	for _, s := range m.sessions {
		sessions = append(sessions, s)
	}
	m.mu.RUnlock()

	for _, s := range sessions {
		s.StartDrain()
	}
}

// CloseAll closes and cleans up all active client sessions.
func (m *SessionManager) CloseAll() {
	m.mu.Lock()
	sessions := make([]*ClientSession, 0, len(m.sessions))
	for id, session := range m.sessions {
		sessions = append(sessions, session)
		delete(m.sessions, id)
	}
	m.mu.Unlock()

	for _, session := range sessions {
		_ = session.Close()
	}
}
