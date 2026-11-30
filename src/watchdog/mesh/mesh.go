package mesh

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"

	"tp-wikimedia/watchdog/internal/chanutil"
	"tp-wikimedia/watchdog/protocol"
)

const eventAttr = "event"

// MeshConfig tunes the persistent TCP peer mesh. Zero values get the
// package defaults; negative values are rejected by validate.
type MeshConfig struct {
	ReconnectInterval time.Duration
	KeepAlive         time.Duration
	HandshakeTimeout  time.Duration
}

func (c MeshConfig) validate() error {
	if c.ReconnectInterval <= 0 {
		return fmt.Errorf("mesh: reconnect interval must be positive")
	}
	if c.KeepAlive <= 0 {
		return fmt.Errorf("mesh: keep alive must be positive")
	}
	if c.HandshakeTimeout <= 0 {
		return fmt.Errorf("mesh: handshake timeout must be positive")
	}
	return nil
}

// ConnectivityEventKind identifies a peer connectivity transition.
type ConnectivityEventKind byte

const (
	ConnectivityDown ConnectivityEventKind = iota + 1
	ConnectivityUp
)

// ConnectivityEvent announces that a peer session went up or down.
// Generation is the remote generation involved in the transition and
// PrevGeneration the generation of the previous session with that peer.
type ConnectivityEvent struct {
	Kind           ConnectivityEventKind
	PeerID         int
	Generation     uint64
	PrevGeneration uint64
}

const (
	meshDefaultReconnectInterval = time.Second
	meshDefaultKeepAlive         = 3 * time.Second
	meshDefaultHandshakeTimeout  = 2 * time.Second
	meshKeepAliveCount           = 3
	meshChannelCapacity          = 16
)

type peerSession struct {
	peerID     int
	generation uint64
	conn       net.Conn
	outgoing   chan protocol.Control
	done       chan struct{}
	closeOnce  sync.Once
	logger     *slog.Logger
}

func (s *peerSession) shutdown() {
	s.closeOnce.Do(func() {
		close(s.done)
		s.conn.Close()
	})
}

// run owns the session's I/O: it starts the writer goroutine and runs the
// reader in the caller, returning once both stopped. deliver queues one
// inbound message and teardown retires the session; both belong to the mesh,
// which is the only place that decides whether this session is still the
// peer's current one.
func (s *peerSession) run(deliver func(protocol.Control) bool, teardown func(*peerSession)) {
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		s.writeLoop(teardown)
	}()
	s.readLoop(deliver, teardown)
	wg.Wait()
}

func (s *peerSession) readLoop(deliver func(protocol.Control) bool, teardown func(*peerSession)) {
	for {
		payload, err := protocol.ReadFrame(s.conn)
		if err != nil {
			teardown(s)
			return
		}
		msg, err := protocol.DecodeControl(payload)
		if err != nil {
			s.logger.Debug("dropping undecodable control frame", "peer_id", s.peerID, "err", err)
			continue
		}
		if !deliver(msg) {
			teardown(s)
			return
		}
	}
}

func (s *peerSession) writeLoop(teardown func(*peerSession)) {
	for {
		select {
		case msg := <-s.outgoing:
			if err := protocol.WriteFrame(s.conn, protocol.EncodeControl(msg)); err != nil {
				teardown(s)
				return
			}
		case <-s.done:
			return
		}
	}
}

// peerTrack holds the live session of one peer plus the generation
// bookkeeping used to fill ConnectivityEvent fields.
type peerTrack struct {
	session *peerSession
	prevGen uint64
	curGen  uint64
}

// PeerMesh keeps one full-duplex TCP session per peer pair. The lower ID
// always dials and retries on a ticker; both sides exchange a HELLO with
// their identity and generation before the session is usable. Every session
// runs one reader and one writer goroutine, and only the current session of
// a peer may emit events, so a stale close never brings the live session
// down.
type PeerMesh struct {
	id         int
	generation uint64
	peers      map[int]string
	listener   net.Listener
	cfg        MeshConfig
	logger     *slog.Logger

	mu            sync.Mutex
	closed        bool
	tracks        map[int]*peerTrack
	pendingEvents []ConnectivityEvent
	eventNotify   chan struct{}

	ctx context.Context
	wg  sync.WaitGroup

	controls chan protocol.Control
	events   chan ConnectivityEvent
}

func NewPeerMesh(id int, generation uint64, peers map[int]string, listener net.Listener,
	cfg MeshConfig, logger *slog.Logger) *PeerMesh {
	if logger == nil {
		logger = slog.Default()
	}
	if cfg.ReconnectInterval == 0 {
		cfg.ReconnectInterval = meshDefaultReconnectInterval
	}
	if cfg.KeepAlive == 0 {
		cfg.KeepAlive = meshDefaultKeepAlive
	}
	if cfg.HandshakeTimeout == 0 {
		cfg.HandshakeTimeout = meshDefaultHandshakeTimeout
	}
	return &PeerMesh{
		id:          id,
		generation:  generation,
		peers:       peers,
		listener:    listener,
		cfg:         cfg,
		logger:      logger,
		tracks:      make(map[int]*peerTrack),
		eventNotify: make(chan struct{}, 1),
		controls:    make(chan protocol.Control, meshChannelCapacity),
		events:      make(chan ConnectivityEvent, meshChannelCapacity),
	}
}

// Controls delivers the control messages received from every peer session.
// It is closed when Run returns.
func (m *PeerMesh) Controls() <-chan protocol.Control {
	return m.controls
}

// Events delivers one ConnectivityEvent per session transition. It is
// closed when Run returns.
func (m *PeerMesh) Events() <-chan ConnectivityEvent {
	return m.events
}

// Send queues one control message for peerID and reports whether it was
// accepted. It reports false while the peer is disconnected or when ctx is
// done. A full writer queue means the peer cannot keep up: Send closes that
// session (emitting ConnectivityDown) and reports false, instead of blocking
// the caller or dropping the control silently.
func (m *PeerMesh) Send(ctx context.Context, peerID int, msg protocol.Control) bool {
	s := m.sessionFor(peerID)
	if s == nil {
		return false
	}
	select {
	case <-s.done:
		return false
	default:
	}
	select {
	case s.outgoing <- msg:
		return true
	case <-s.done:
		return false
	case <-ctx.Done():
		return false
	default:
	}
	// Full queue: the writer goroutine cannot keep up, so this session is
	// effectively dead. teardown only emits when s is still the current
	// session, so stale sends stay quiet; enqueueEventLocked never blocks.
	m.teardown(s)
	return false
}

func (m *PeerMesh) Run(ctx context.Context) error {
	if err := m.cfg.validate(); err != nil {
		// No goroutines have started yet, so no sender can race this close.
		close(m.controls)
		close(m.events)
		return err
	}
	m.ctx = ctx

	m.wg.Add(2)
	go m.emitLoop()
	go m.acceptLoop()

	for peerID, addr := range m.peers {
		if peerID <= m.id {
			continue
		}
		m.wg.Add(1)
		go m.dialLoop(peerID, addr)
	}

	<-ctx.Done()
	m.listener.Close()
	m.shutdownSessions()
	m.wg.Wait()
	close(m.controls)
	close(m.events)
	return ctx.Err()
}

func (m *PeerMesh) shutdownSessions() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closed = true
	for _, tr := range m.tracks {
		if tr.session != nil {
			tr.session.shutdown()
			tr.session = nil
		}
	}
}

func (m *PeerMesh) sessionFor(peerID int) *peerSession {
	m.mu.Lock()
	defer m.mu.Unlock()
	if tr := m.tracks[peerID]; tr != nil {
		return tr.session
	}
	return nil
}

func (m *PeerMesh) acceptLoop() {
	defer m.wg.Done()
	for {
		conn, err := m.listener.Accept()
		if err != nil {
			return
		}
		m.wg.Add(1)
		go func() {
			defer m.wg.Done()
			m.incoming(conn)
		}()
	}
}

func (m *PeerMesh) incoming(conn net.Conn) {
	remote, err := m.handshake(conn, -1)
	if err != nil {
		m.logger.Debug("incoming handshake failed", "err", err)
		conn.Close()
		return
	}
	m.activate(conn, int(remote.FromID), remote.Generation)
}

func (m *PeerMesh) dialLoop(peerID int, addr string) {
	defer m.wg.Done()
	ticker := time.NewTicker(m.cfg.ReconnectInterval)
	defer ticker.Stop()
	for {
		if m.sessionFor(peerID) == nil {
			m.connect(peerID, addr)
		}
		select {
		case <-m.ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (m *PeerMesh) connect(peerID int, addr string) {
	dialer := net.Dialer{Timeout: m.cfg.HandshakeTimeout}
	conn, err := dialer.DialContext(m.ctx, "tcp4", addr)
	if err != nil {
		m.logger.Debug("peer dial failed", "peer_id", peerID, "err", err)
		return
	}
	remote, err := m.handshake(conn, peerID)
	if err != nil {
		m.logger.Debug("outbound handshake failed", "peer_id", peerID, "err", err)
		conn.Close()
		return
	}
	m.activate(conn, peerID, remote.Generation)
}

// handshake exchanges HELLO frames with the peer at the other end of conn.
// wantPeer >= 0 (outbound dial) requires the remote to be exactly that
// peer; wantPeer < 0 (inbound accept) requires a known lower ID, since the
// lower ID of a pair is the one that dials.
func (m *PeerMesh) handshake(conn net.Conn, wantPeer int) (protocol.Hello, error) {
	stopCancel := context.AfterFunc(m.ctx, func() { conn.Close() })
	defer stopCancel()

	if err := conn.SetDeadline(time.Now().Add(m.cfg.HandshakeTimeout)); err != nil {
		return protocol.Hello{}, err
	}
	remote, err := m.getHello(conn, wantPeer)
	if err != nil {
		return protocol.Hello{}, err
	}

	if err := m.setAliveProperties(conn); err != nil {
		return protocol.Hello{}, err
	}
	return remote, conn.SetDeadline(time.Time{})
}

func (m *PeerMesh) setAliveProperties(conn net.Conn) error {
	tc, ok := conn.(*net.TCPConn)
	if !ok {
		return nil
	}

	return tc.SetKeepAliveConfig(net.KeepAliveConfig{
		Enable:   true,
		Idle:     m.cfg.KeepAlive,
		Interval: m.cfg.KeepAlive,
		Count:    meshKeepAliveCount,
	})
}

func (m *PeerMesh) getHello(conn net.Conn, wantPeer int) (protocol.Hello, error) {
	hello := protocol.Hello{FromID: uint32(m.id), Generation: m.generation}
	if err := protocol.WriteFrame(conn, protocol.EncodeHello(hello)); err != nil {
		return protocol.Hello{}, err
	}
	payload, err := protocol.ReadFrame(conn)
	if err != nil {
		return protocol.Hello{}, err
	}
	remote, err := protocol.DecodeHello(payload)
	if err != nil {
		return protocol.Hello{}, err
	}
	if _, known := m.peers[int(remote.FromID)]; !known || int(remote.FromID) == m.id {
		return protocol.Hello{}, fmt.Errorf("hello from unknown peer %d", remote.FromID)
	}
	if wantPeer >= 0 {
		if int(remote.FromID) != wantPeer {
			return protocol.Hello{}, fmt.Errorf("hello from peer %d, expected %d", remote.FromID, wantPeer)
		}
	} else if int(remote.FromID) > m.id {
		return protocol.Hello{}, fmt.Errorf("hello from higher peer %d, lower IDs must dial", remote.FromID)
	}
	return remote, nil
}

// activate installs conn as the session for peerID and starts its reader
// and writer goroutines.
func (m *PeerMesh) activate(conn net.Conn, peerID int, generation uint64) {
	if m.ctx.Err() != nil {
		conn.Close()
		return
	}
	s := &peerSession{
		peerID:     peerID,
		generation: generation,
		conn:       conn,
		outgoing:   make(chan protocol.Control, meshChannelCapacity),
		done:       make(chan struct{}),
		logger:     m.logger,
	}
	if !m.install(s) {
		conn.Close()
		return
	}
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		s.run(m.deliverControl, m.teardown)
	}()
}

// install registers s as the live session for its peer, displacing the
// current one when it belongs to an older process or the same process
// reconnecting. It reports false when the mesh is closing or the incoming
// session is a stale duplicate from an older generation, in which case the
// caller closes s.
func (m *PeerMesh) install(s *peerSession) bool {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return false
	}
	tr := m.tracks[s.peerID]
	if tr == nil {
		tr = &peerTrack{}
		m.tracks[s.peerID] = tr
	}
	// An equal generation is the same process reconnecting (e.g. after a
	// TCP flap) and must displace the possibly half-open current session;
	// only a strictly-lower generation is a stale duplicate from an older
	// process and stays rejected.
	if tr.session != nil && s.generation < tr.curGen {
		m.mu.Unlock()
		return false
	}
	old := tr.session
	ev := ConnectivityEvent{
		Kind:           ConnectivityUp,
		PeerID:         s.peerID,
		Generation:     s.generation,
		PrevGeneration: tr.curGen,
	}
	tr.prevGen = tr.curGen
	tr.curGen = s.generation
	tr.session = s
	m.enqueueEventLocked(ev)
	m.mu.Unlock()

	if old != nil {
		old.shutdown()
	}
	m.logger.Info("peer connected", eventAttr, "WD_MESH_UP",
		"peer_id", s.peerID, "generation", s.generation)
	return true
}

// teardown tears s down and, only while s is still the current session,
// clears the peer and emits ConnectivityDown.
func (m *PeerMesh) teardown(s *peerSession) {
	s.shutdown()

	m.mu.Lock()
	tr := m.tracks[s.peerID]
	if tr == nil || tr.session != s {
		m.mu.Unlock()
		return
	}
	tr.session = nil
	ev := ConnectivityEvent{
		Kind:           ConnectivityDown,
		PeerID:         s.peerID,
		Generation:     tr.curGen,
		PrevGeneration: tr.prevGen,
	}
	tr.prevGen = tr.curGen
	m.enqueueEventLocked(ev)
	m.mu.Unlock()

	m.logger.Info("peer disconnected", eventAttr, "WD_MESH_DOWN",
		"peer_id", s.peerID, "generation", ev.Generation)
}

func (m *PeerMesh) enqueueEventLocked(ev ConnectivityEvent) {
	if m.closed {
		return
	}
	m.pendingEvents = append(m.pendingEvents, ev)
	select {
	case m.eventNotify <- struct{}{}:
	default:
	}
}

func (m *PeerMesh) dequeueEvent() (ConnectivityEvent, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.pendingEvents) == 0 {
		return ConnectivityEvent{}, false
	}
	ev := m.pendingEvents[0]
	m.pendingEvents = m.pendingEvents[1:]
	return ev, true
}

// emitLoop delivers connectivity transitions in the exact mutex order they
// occurred, so a teardown can never overtake its own install.
func (m *PeerMesh) emitLoop() {
	defer m.wg.Done()
	for {
		if ev, ok := m.dequeueEvent(); ok {
			if !chanutil.SendOrDone(m.ctx, m.events, ev) {
				return
			}
			continue
		}
		select {
		case <-m.ctx.Done():
			return
		case <-m.eventNotify:
		}
	}
}

// deliverControl queues one inbound message, giving up on shutdown.
func (m *PeerMesh) deliverControl(msg protocol.Control) bool {
	return chanutil.SendOrDone(m.ctx, m.controls, msg)
}
