package main

import (
	"bufio"
	"io"
	"log"
	"net"
	"path/filepath"
	"sync"
	"time"

	"tp-wikimedia/common/binio"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/model"
	"tp-wikimedia/common/stagesync"
	"tp-wikimedia/common/state"
)

// PersistedSession holds the serializable progress of a client session across
// gateway restarts and cross-gateway failovers.
type PersistedSession struct {
	ClientID         string
	SentBatches      uint32
	EstimatedBytes   uint64
	ProcessedBytes   uint64
	IngestionDone    bool
	Finished         bool
	CompletedQueries map[model.QueryID]bool
	EndedReplicas    map[model.QueryID]map[int]bool
}

func encodePersistedSession(w *state.Writer, p PersistedSession) {
	w.WriteString(p.ClientID)
	w.WriteUint32(p.SentBatches)
	w.WriteUint64(p.EstimatedBytes)
	w.WriteUint64(p.ProcessedBytes)
	w.WriteBool(p.IngestionDone)
	w.WriteBool(p.Finished)

	w.WriteUint32(uint32(len(p.CompletedQueries)))
	for qid, done := range p.CompletedQueries {
		w.WriteUint32(uint32(qid))
		w.WriteBool(done)
	}

	w.WriteUint32(uint32(len(p.EndedReplicas)))
	for qid, reps := range p.EndedReplicas {
		w.WriteUint32(uint32(qid))
		w.WriteMapIntBool(reps)
	}
}

func decodePersistedSession(r *state.Reader) PersistedSession {
	p := PersistedSession{
		ClientID:         r.ReadString(),
		SentBatches:      r.ReadUint32(),
		EstimatedBytes:   r.ReadUint64(),
		ProcessedBytes:   r.ReadUint64(),
		IngestionDone:    r.ReadBool(),
		Finished:         r.ReadBool(),
		CompletedQueries: make(map[model.QueryID]bool),
		EndedReplicas:    make(map[model.QueryID]map[int]bool),
	}

	nCompleted := r.ReadCount()
	for range nCompleted {
		qid := model.QueryID(r.ReadUint32())
		p.CompletedQueries[qid] = r.ReadBool()
	}

	nEnded := r.ReadCount()
	for range nEnded {
		qid := model.QueryID(r.ReadUint32())
		p.EndedReplicas[qid] = r.ReadMapIntBool()
	}
	return p
}

// SerializeSessionSync encodes a PersistedSession into a RabbitMQ control message.
func SerializeSessionSync(p PersistedSession) middleware.Message {
	w := binio.NewWriter()
	encodePersistedSession(w, p)
	return middleware.Message{Body: string(w.Bytes())}
}

// DeserializeSessionSync decodes a PersistedSession from a RabbitMQ control message.
func DeserializeSessionSync(msg middleware.Message) (PersistedSession, error) {
	r := binio.NewReader([]byte(msg.Body))
	p := decodePersistedSession(r)
	return p, r.Err()
}

// ClientSession manages the state and concurrent socket access for a connected client.
type ClientSession struct {
	ID               string
	Conn             net.Conn
	Reader           *bufio.Reader
	resultsConsumer  middleware.Middleware
	writeMu          sync.Mutex
	queriesMu        sync.Mutex
	sentBatches      uint32
	dirtyBatches     uint32
	estimatedBytes   uint64
	processedBytes   uint64
	ingestionDone    bool
	finished         bool
	completedQueries map[model.QueryID]bool
	endedReplicas    map[model.QueryID]map[int]bool
	done             chan struct{}
	draining         bool
	inBatch          bool
	closed           bool
}

// NewClientSession creates a new session for a connected client socket.
func NewClientSession(clientID string, conn net.Conn, r ...*bufio.Reader) *ClientSession {
	var reader *bufio.Reader
	if len(r) > 0 && r[0] != nil {
		reader = r[0]
	} else if conn != nil {
		reader = bufio.NewReaderSize(conn, 128*1024)
	}
	return &ClientSession{
		ID:               clientID,
		Conn:             conn,
		Reader:           reader,
		completedQueries: make(map[model.QueryID]bool),
		endedReplicas:    make(map[model.QueryID]map[int]bool),
		done:             make(chan struct{}),
	}
}

// WriteSafe executes a thread-safe write to the client's TCP socket.
func (s *ClientSession) WriteSafe(writeFn func(w io.Writer) error) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	return writeFn(s.Conn)
}

// SentBatches returns the number of article batches published for this client so far.
func (s *ClientSession) SentBatches() uint32 {
	s.queriesMu.Lock()
	defer s.queriesMu.Unlock()
	return s.sentBatches
}

// RecordBatchSent increments the count of published article batches, adds batchBytes
// to processedBytes, and reports whether a periodic state sync should be flushed.
func (s *ClientSession) RecordBatchSent(batchBytes ...uint64) (total uint32, shouldSync bool) {
	s.queriesMu.Lock()
	defer s.queriesMu.Unlock()
	s.sentBatches++
	if len(batchBytes) > 0 {
		s.processedBytes += batchBytes[0]
	}
	s.dirtyBatches++
	if s.dirtyBatches >= stagesync.DefaultFlushEvery {
		s.dirtyBatches = 0
		return s.sentBatches, true
	}
	return s.sentBatches, false
}

// RemainingBytes returns the estimated remaining ingestion volume in bytes for this session.
func (s *ClientSession) RemainingBytes() uint64 {
	s.queriesMu.Lock()
	defer s.queriesMu.Unlock()
	if s.ingestionDone || s.finished {
		return 0
	}
	if s.estimatedBytes > s.processedBytes {
		return s.estimatedBytes - s.processedBytes
	}
	if s.estimatedBytes > 0 {
		return 1
	}
	return 0
}

// MarkIngestionDone marks that all article batches and the pipeline EOF were sent.
func (s *ClientSession) MarkIngestionDone() {
	s.queriesMu.Lock()
	defer s.queriesMu.Unlock()
	s.ingestionDone = true
	s.dirtyBatches = 0
}

// IsIngestionDone reports whether the client already completed ingestion.
func (s *ClientSession) IsIngestionDone() bool {
	s.queriesMu.Lock()
	defer s.queriesMu.Unlock()
	return s.ingestionDone
}

// BeginBatch marks that an ingestion message is actively being read/processed so
// a graceful shutdown waits for its ACK before interrupting the connection.
func (s *ClientSession) BeginBatch() bool {
	s.queriesMu.Lock()
	defer s.queriesMu.Unlock()
	if s.draining || s.closed {
		return false
	}
	s.inBatch = true
	return true
}

// EndBatch marks the completion of the current ingestion message and, if a graceful
// drain was requested while the batch was in flight, unblocks the next read.
func (s *ClientSession) EndBatch() {
	s.queriesMu.Lock()
	s.inBatch = false
	draining := s.draining
	conn := s.Conn
	s.queriesMu.Unlock()

	if draining && conn != nil {
		_ = conn.SetReadDeadline(time.Now())
	}
}

// IsDraining reports whether graceful shutdown has been initiated for this session.
func (s *ClientSession) IsDraining() bool {
	s.queriesMu.Lock()
	defer s.queriesMu.Unlock()
	return s.draining
}

// StartDrain initiates a clean exit at the next batch boundary: if no batch is
// currently in flight, it immediately unblocks any pending socket read and stops
// the results consumer without deleting the client's results queue.
func (s *ClientSession) StartDrain() {
	s.queriesMu.Lock()
	s.draining = true
	inBatch := s.inBatch
	conn := s.Conn
	s.queriesMu.Unlock()

	if !inBatch && conn != nil {
		_ = conn.SetReadDeadline(time.Now())
	}
	s.writeMu.Lock()
	c := s.resultsConsumer
	s.writeMu.Unlock()
	if c != nil {
		_ = c.StopConsuming()
	}
}

// CheckReplicaEnd evaluates the effect of replicaID ending for qid without mutating
// state yet, so the caller can first deliver EndOfQuery/EndOfClient over the socket
// and only commit if the socket write succeeds.
func (s *ClientSession) CheckReplicaEnd(qid model.QueryID, replicaID, total int) (alreadyCompleted, queryDone, allDone bool) {
	s.queriesMu.Lock()
	defer s.queriesMu.Unlock()

	if s.completedQueries[qid] {
		return true, false, len(s.completedQueries) >= 5
	}
	endedCount := len(s.endedReplicas[qid])
	if s.endedReplicas[qid] == nil || !s.endedReplicas[qid][replicaID] {
		endedCount++
	}
	if endedCount < total {
		return false, false, false
	}
	return false, true, len(s.completedQueries)+1 >= 5
}

// MarkReplicaEnded registers that one of the total replicas producing a query
// finished it. The query completes once every replica ended; queryDone is true
// only on that call. allDone reports if all 5 queries are done.
func (s *ClientSession) MarkReplicaEnded(qid model.QueryID, replicaID, total int) (queryDone, allDone bool) {
	s.queriesMu.Lock()
	defer s.queriesMu.Unlock()

	if s.completedQueries[qid] {
		return false, len(s.completedQueries) >= 5
	}
	if s.endedReplicas[qid] == nil {
		s.endedReplicas[qid] = make(map[int]bool)
	}
	s.endedReplicas[qid][replicaID] = true
	if len(s.endedReplicas[qid]) < total {
		return false, false
	}

	s.completedQueries[qid] = true
	if len(s.completedQueries) >= 5 {
		s.finished = true
	}
	return true, s.finished
}

// Snapshot returns a deep copy of the session's persistent state.
func (s *ClientSession) Snapshot() PersistedSession {
	s.queriesMu.Lock()
	defer s.queriesMu.Unlock()

	completed := make(map[model.QueryID]bool, len(s.completedQueries))
	for k, v := range s.completedQueries {
		completed[k] = v
	}
	ended := make(map[model.QueryID]map[int]bool, len(s.endedReplicas))
	for qid, reps := range s.endedReplicas {
		cp := make(map[int]bool, len(reps))
		for r, v := range reps {
			cp[r] = v
		}
		ended[qid] = cp
	}
	return PersistedSession{
		ClientID:         s.ID,
		SentBatches:      s.sentBatches,
		EstimatedBytes:   s.estimatedBytes,
		ProcessedBytes:   s.processedBytes,
		IngestionDone:    s.ingestionDone,
		Finished:         s.finished,
		CompletedQueries: completed,
		EndedReplicas:    ended,
	}
}

// applyPersistedLocked merges snap into s (caller must hold s.queriesMu).
func (s *ClientSession) applyPersistedLocked(snap PersistedSession) {
	if snap.SentBatches > s.sentBatches {
		s.sentBatches = snap.SentBatches
	}
	if snap.EstimatedBytes > s.estimatedBytes {
		s.estimatedBytes = snap.EstimatedBytes
	}
	if snap.ProcessedBytes > s.processedBytes {
		s.processedBytes = snap.ProcessedBytes
	}
	if snap.IngestionDone {
		s.ingestionDone = true
	}
	if snap.Finished {
		s.finished = true
	}
	for qid, done := range snap.CompletedQueries {
		if done {
			s.completedQueries[qid] = true
		}
	}
	for qid, reps := range snap.EndedReplicas {
		if s.endedReplicas[qid] == nil {
			s.endedReplicas[qid] = make(map[int]bool, len(reps))
		}
		for r, v := range reps {
			if v {
				s.endedReplicas[qid][r] = true
			}
		}
	}
}

// CompletedCount returns the number of queries that have completed for this client.
func (s *ClientSession) CompletedCount() int {
	s.queriesMu.Lock()
	defer s.queriesMu.Unlock()
	return len(s.completedQueries)
}

// SetResultsConsumer attaches the per-client RabbitMQ results consumer to this session.
func (s *ClientSession) SetResultsConsumer(c middleware.Middleware) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	s.resultsConsumer = c
}

// DeleteResultsQueue stops consuming and deletes the per-client results queue in RabbitMQ
// once all 5 queries have been delivered to the client.
func (s *ClientSession) DeleteResultsQueue() {
	s.writeMu.Lock()
	c := s.resultsConsumer
	s.resultsConsumer = nil
	s.writeMu.Unlock()

	if c != nil {
		_ = c.StopConsuming()
		_ = c.Delete()
		_ = c.Close()
	}
}

// Close closes the client's TCP socket and stops (without deleting) its results consumer
// so any unconsumed results remain in RabbitMQ if the client reconnects or fails over.
func (s *ClientSession) Close() error {
	s.writeMu.Lock()
	if s.closed {
		s.writeMu.Unlock()
		return nil
	}
	s.closed = true
	c := s.resultsConsumer
	s.resultsConsumer = nil
	conn := s.Conn
	close(s.done)
	s.writeMu.Unlock()

	if c != nil {
		_ = c.StopConsuming()
		_ = c.Close()
	}
	if conn != nil {
		return conn.Close()
	}
	return nil
}

// Done returns a channel that is closed when the session is closed.
func (s *ClientSession) Done() <-chan struct{} {
	return s.done
}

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
	controlSync  middleware.Middleware
}

// NewSessionManager creates a new SessionManager instance.
func NewSessionManager() *SessionManager {
	return &SessionManager{
		sessions:     make(map[string]*ClientSession),
		reservations: make(map[string]clientReservation),
		history:      make(map[string]PersistedSession),
	}
}

// EnablePersistence attaches disk persistence at dir and optional control broadcast middleware.
func (m *SessionManager) EnablePersistence(dir string, controlSync middleware.Middleware) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.controlSync = controlSync
	m.store = state.NewClientStore[PersistedSession](filepath.Join(dir, "sessions"), encodePersistedSession, decodePersistedSession)
	loaded, err := m.store.LoadAll()
	if err != nil {
		return err
	}
	for cid, snap := range loaded {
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
		if estimatedBytes > active.estimatedBytes {
			active.estimatedBytes = estimatedBytes
		}
		active.queriesMu.Unlock()
	}
	prior := m.history[clientID]
	prior.ClientID = clientID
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
		rem := s.RemainingBytes()
		remainingBytes += rem
		activeClients++
	}
	for cid, res := range m.reservations {
		if now.After(res.expiresAt) {
			delete(m.reservations, cid)
			continue
		}
		if prior, ok := m.history[cid]; ok && prior.ProcessedBytes > 0 {
			if res.estimatedBytes > prior.ProcessedBytes {
				remainingBytes += res.estimatedBytes - prior.ProcessedBytes
			}
		} else {
			remainingBytes += res.estimatedBytes
		}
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
		session.estimatedBytes = res.estimatedBytes
		delete(m.reservations, clientID)
	}
	if prior, ok := m.history[clientID]; ok {
		session.queriesMu.Lock()
		session.applyPersistedLocked(prior)
		session.queriesMu.Unlock()
	}
	m.sessions[clientID] = session
	return session
}

// SyncSession persists the current state of session to disk and broadcasts it to peer gateways.
func (m *SessionManager) SyncSession(session *ClientSession) {
	snap := session.Snapshot()
	m.mu.Lock()
	merged := mergePersistedSessions(m.history[snap.ClientID], snap)
	m.history[snap.ClientID] = merged
	store := m.store
	ctrl := m.controlSync
	m.mu.Unlock()

	if store != nil {
		if merged.Finished {
			_ = store.Drop(snap.ClientID)
		} else {
			_ = store.Save(snap.ClientID, merged)
		}
	}
	if ctrl != nil {
		_ = ctrl.Send(SerializeSessionSync(merged))
	}
}

// ApplyRemoteSync merges a session state update received from a peer gateway via gateway_control.
func (m *SessionManager) ApplyRemoteSync(snap PersistedSession) {
	if snap.ClientID == "" {
		return
	}
	m.mu.Lock()
	merged := mergePersistedSessions(m.history[snap.ClientID], snap)
	m.history[snap.ClientID] = merged
	if active, ok := m.sessions[snap.ClientID]; ok {
		active.queriesMu.Lock()
		active.applyPersistedLocked(merged)
		active.queriesMu.Unlock()
	}
	store := m.store
	m.mu.Unlock()

	if store != nil {
		if merged.Finished {
			_ = store.Drop(snap.ClientID)
		} else {
			_ = store.Save(snap.ClientID, merged)
		}
	}
}

// Flush persists all active sessions to disk on clean shutdown.
func (m *SessionManager) Flush() {
	m.mu.Lock()
	active := make([]*ClientSession, 0, len(m.sessions))
	for _, s := range m.sessions {
		active = append(active, s)
	}
	m.mu.Unlock()

	for _, s := range active {
		m.SyncSession(s)
	}
}

func mergePersistedSessions(a, b PersistedSession) PersistedSession {
	out := PersistedSession{
		ClientID:         b.ClientID,
		SentBatches:      a.SentBatches,
		EstimatedBytes:   a.EstimatedBytes,
		ProcessedBytes:   a.ProcessedBytes,
		IngestionDone:    a.IngestionDone || b.IngestionDone,
		Finished:         a.Finished || b.Finished,
		CompletedQueries: make(map[model.QueryID]bool),
		EndedReplicas:    make(map[model.QueryID]map[int]bool),
	}
	if out.ClientID == "" {
		out.ClientID = a.ClientID
	}
	if b.SentBatches > out.SentBatches {
		out.SentBatches = b.SentBatches
	}
	if b.EstimatedBytes > out.EstimatedBytes {
		out.EstimatedBytes = b.EstimatedBytes
	}
	if b.ProcessedBytes > out.ProcessedBytes {
		out.ProcessedBytes = b.ProcessedBytes
	}
	for qid, done := range a.CompletedQueries {
		if done {
			out.CompletedQueries[qid] = true
		}
	}
	for qid, done := range b.CompletedQueries {
		if done {
			out.CompletedQueries[qid] = true
		}
	}
	for qid, reps := range a.EndedReplicas {
		out.EndedReplicas[qid] = make(map[int]bool, len(reps))
		for r, v := range reps {
			if v {
				out.EndedReplicas[qid][r] = true
			}
		}
	}
	for qid, reps := range b.EndedReplicas {
		if out.EndedReplicas[qid] == nil {
			out.EndedReplicas[qid] = make(map[int]bool, len(reps))
		}
		for r, v := range reps {
			if v {
				out.EndedReplicas[qid][r] = true
			}
		}
	}
	return out
}

// Get retrieves an active client session by clientID.
func (m *SessionManager) Get(clientID string) (*ClientSession, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	session, exists := m.sessions[clientID]
	return session, exists
}

// Remove closes and unregisters a client session.
func (m *SessionManager) Remove(clientID string) {
	m.mu.Lock()
	session, exists := m.sessions[clientID]
	if exists {
		delete(m.sessions, clientID)
	}
	m.mu.Unlock()

	if exists {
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
