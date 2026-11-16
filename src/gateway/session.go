package main

import (
	"bufio"
	"io"
	"net"
	"sync"

	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/model"
)

// ClientSession manages the state and concurrent socket access for a connected client.
type ClientSession struct {
	ID               string
	Conn             net.Conn
	Reader           *bufio.Reader
	resultsConsumer  middleware.Middleware
	writeMu          sync.Mutex
	queriesMu        sync.Mutex
	completedQueries map[model.QueryID]bool
	endedReplicas    map[model.QueryID]map[int]bool
	done             chan struct{}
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
	return true, len(s.completedQueries) >= 5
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

// SessionManager manages active client sessions in a thread-safe registry.
type SessionManager struct {
	mu       sync.RWMutex
	sessions map[string]*ClientSession
}

// NewSessionManager creates a new SessionManager instance.
func NewSessionManager() *SessionManager {
	return &SessionManager{
		sessions: make(map[string]*ClientSession),
	}
}

// Register adds a new client session to the manager.
func (m *SessionManager) Register(clientID string, conn net.Conn, r ...*bufio.Reader) *ClientSession {
	m.mu.Lock()
	defer m.mu.Unlock()

	session := NewClientSession(clientID, conn, r...)
	m.sessions[clientID] = session
	return session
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
	defer m.mu.Unlock()

	if session, exists := m.sessions[clientID]; exists {
		_ = session.Close()
		delete(m.sessions, clientID)
	}
}

// Count returns the number of currently active sessions.
func (m *SessionManager) Count() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.sessions)
}

// CloseAll closes and cleans up all active client sessions.
func (m *SessionManager) CloseAll() {
	m.mu.Lock()
	defer m.mu.Unlock()

	for id, session := range m.sessions {
		_ = session.Close()
		delete(m.sessions, id)
	}
}
