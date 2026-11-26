package watchdog

import (
	"context"
	"log/slog"
	"net"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"tp-wikimedia/watchdog/protocol"
)

// LeaderChange describes a transition between two coordinators. OldLeader is
// 0 when the previous coordinator was unknown.
type LeaderChange struct {
	OldLeader int
	NewLeader int
}

// Election reasons logged with WD_ELECTION_STARTED.
const (
	reasonStartup         = "startup"
	reasonElectionRecv    = "election_recv"
	reasonCoordinatorDown = "coordinator_down"
)

const (
	maxControlTimeout = 2 * time.Second
	channelCapacity   = 16
)

// timerPhase identifies what a timer expiry means to the owner loop.
type timerPhase int

const (
	phaseNone timerPhase = iota
	phaseObserver
	phaseWaitOK
	phaseWaitCoordinator
)

// Election runs the bully protocol over TCP. A single owner goroutine (the
// Run loop) holds every mutable piece of election state; Leader is an atomic
// snapshot for external readers. The listener accepts one connection per
// message, and outbound dials run in their own goroutines so the owner loop
// never blocks on the network.
type Election struct {
	id              int
	peers           map[int]string
	listener        net.Listener
	electionTimeout time.Duration
	observerPeriod  time.Duration
	controlTimeout  time.Duration
	logger          *slog.Logger

	leader atomic.Int64

	inbox         chan protocol.Control
	notifyDown    chan int
	notifyUp      chan int
	leaderChanges chan LeaderChange

	wg sync.WaitGroup
}

func NewElection(id int, listener net.Listener, peers map[int]string,
	electionTimeout, observerPeriod time.Duration, logger *slog.Logger) *Election {
	if logger == nil {
		logger = slog.Default()
	}
	controlTimeout := electionTimeout
	if controlTimeout <= 0 || controlTimeout > maxControlTimeout {
		controlTimeout = maxControlTimeout
	}
	return &Election{
		id:              id,
		peers:           peers,
		listener:        listener,
		electionTimeout: electionTimeout,
		observerPeriod:  observerPeriod,
		controlTimeout:  controlTimeout,
		logger:          logger.With("wd_id", id),
		inbox:           make(chan protocol.Control, channelCapacity),
		notifyDown:      make(chan int, channelCapacity),
		notifyUp:        make(chan int, channelCapacity),
		leaderChanges:   make(chan LeaderChange, channelCapacity),
	}
}

// Leader returns the current coordinator ID, or 0 when unknown.
func (e *Election) Leader() int {
	return int(e.leader.Load())
}

// LeaderChanges emits one LeaderChange per coordinator transition. It is
// closed when Run returns.
func (e *Election) LeaderChanges() <-chan LeaderChange {
	return e.leaderChanges
}

// NotifyCoordinatorDown reports that a heartbeat deemed the given peer down.
// Avisos se coalescen en un canal acotado: si está lleno, el aviso nuevo se
// descarta porque ya hay uno pendiente.
func (e *Election) NotifyCoordinatorDown(peerID int) {
	select {
	case e.notifyDown <- peerID:
	default:
	}
}

// NotifyPeerUp reports that a heartbeat deemed the given peer recovered. El
// líder vigente reenvía COORDINATOR a ese peer para que conozca al
// coordinador sin iniciar una elección.
func (e *Election) NotifyPeerUp(peerID int) {
	select {
	case e.notifyUp <- peerID:
	default:
	}
}

func (e *Election) Run(ctx context.Context) error {
	e.wg.Add(1)
	go e.acceptLoop(ctx)

	state := electionState{e: e, timer: time.NewTimer(time.Hour), down: make(map[int]bool)}
	if !state.timer.Stop() {
		<-state.timer.C
	}
	state.enterObserver()

	err := state.run(ctx)

	e.listener.Close()
	state.stopTimer()
	e.wg.Wait()
	close(e.leaderChanges)
	return err
}

// run is the owner loop: the only place that mutates election state.
func (s *electionState) run(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case msg := <-s.e.inbox:
			s.handleControl(msg)
		case peerID := <-s.e.notifyDown:
			s.handleCoordinatorDown(peerID)
		case peerID := <-s.e.notifyUp:
			s.handlePeerUp(peerID)
		case <-s.timer.C:
			s.handleTimerExpiry()
		}
	}
}

type electionState struct {
	e     *Election
	timer *time.Timer
	phase timerPhase

	observer       bool
	electionActive bool
	okReceived     bool
	lastReason     string

	// down marca los peers reportados caídos por heartbeats. Un mensaje de
	// control de un peer marcado se rechaza: como PeerDown se emite una sola
	// vez por caída, aceptarlo de nuevo dejaría al cluster atado a un líder
	// muerto. El marcador se limpia con NotifyPeerUp.
	down map[int]bool

	// lastLeader recuerda el último coordinador no nulo, para que el cambio
	// posterior a una limpieza (líder 0) reporte OldLeader correcto.
	lastLeader int
}

// enterObserver arranca el período de observación anti-flap: no se lanza
// elección hasta que venza el período o llegue un COORDINATOR.
func (s *electionState) enterObserver() {
	s.observer = true
	if s.e.observerPeriod <= 0 {
		s.startElection(reasonStartup)
		return
	}
	s.e.logger.Info("rejoin observer period started",
		eventAttr, "WD_REJOIN_OBSERVER", "period", s.e.observerPeriod)
	s.scheduleTimer(s.e.observerPeriod, phaseObserver)
}

func (s *electionState) scheduleTimer(d time.Duration, phase timerPhase) {
	if !s.timer.Stop() {
		select {
		case <-s.timer.C:
		default:
		}
	}
	s.phase = phase
	s.timer.Reset(d)
}

func (s *electionState) stopTimer() {
	if !s.timer.Stop() {
		select {
		case <-s.timer.C:
		default:
		}
	}
	s.phase = phaseNone
}

func (s *electionState) handleTimerExpiry() {
	switch s.phase {
	case phaseObserver:
		s.startElection(reasonStartup)
	case phaseWaitOK:
		s.becomeLeader()
	case phaseWaitCoordinator:
		s.restartElection()
	}
}

// startElection launches an election unless one is already active.
func (s *electionState) startElection(reason string) {
	if s.electionActive {
		return
	}
	s.lastReason = reason
	s.observer = false
	s.electionActive = true
	s.okReceived = false
	s.e.logger.Info("election started",
		eventAttr, "WD_ELECTION_STARTED", "reason", reason, "initiator", s.e.id)

	higher := s.e.higherPeers()
	if len(higher) == 0 {
		s.becomeLeader()
		return
	}
	msg := protocol.Control{Type: protocol.ElectionType, FromID: uint32(s.e.id)}
	for _, peerID := range higher {
		s.e.sendControl(peerID, msg)
	}
	s.scheduleTimer(s.e.electionTimeout, phaseWaitOK)
}

// restartElection re-runs the last election after waiting in vain for a
// COORDINATOR from a higher peer that answered OK.
func (s *electionState) restartElection() {
	s.electionActive = false
	s.startElection(s.lastReason)
}

// becomeLeader proclaims self coordinator and announces it to every peer.
func (s *electionState) becomeLeader() {
	s.electionActive = false
	s.okReceived = false
	s.stopTimer()

	msg := protocol.Control{Type: protocol.CoordinatorType, FromID: uint32(s.e.id)}
	for _, peerID := range s.e.otherPeers() {
		s.e.sendControl(peerID, msg)
	}
	s.e.logger.Info("coordinator announced",
		eventAttr, "WD_COORDINATOR_ANNOUNCED", "leader_id", s.e.id)
	s.setLeader(s.e.id)
}

func (s *electionState) handleControl(msg protocol.Control) {
	fromID := int(msg.FromID)
	if fromID == s.e.id || !s.knownPeer(fromID) {
		return
	}
	switch msg.Type {
	case protocol.ElectionType:
		s.handleElection(fromID)
	case protocol.OKType:
		s.handleOK(fromID)
	case protocol.CoordinatorType:
		s.handleCoordinator(fromID)
	}
}

// handleElection answers a lower candidate with OK and, fuera del modo
// observador y sin elección activa, lanza la propia elección. Un ELECTION
// de un peer marcado caído se rechaza: estaría muerto y su mensaje es
// atrasado.
func (s *electionState) handleElection(fromID int) {
	if s.down[fromID] || fromID > s.e.id {
		return
	}
	reply := protocol.Control{Type: protocol.OKType, FromID: uint32(s.e.id)}
	s.e.sendControl(fromID, reply)
	s.e.logger.Info("ok sent to lower candidate",
		eventAttr, "WD_ELECTION_OK_SENT", "to_id", fromID)

	if s.observer || s.electionActive {
		return
	}
	s.startElection(reasonElectionRecv)
}

// handleOK accepts the first OK from a higher peer during an election: the
// OK timer stops and a COORDINATOR timer starts. OKs duplicados, de un peer
// marcado caído o fuera de elección no reinician timers.
func (s *electionState) handleOK(fromID int) {
	if s.down[fromID] || fromID <= s.e.id || !s.electionActive || s.okReceived {
		return
	}
	s.okReceived = true
	s.e.logger.Info("ok received from higher peer",
		eventAttr, "WD_ELECTION_OK_RECV", "from_id", fromID)
	s.scheduleTimer(s.e.electionTimeout, phaseWaitCoordinator)
}

// handleCoordinator applies an announcement from fromID. Un COORDINATOR de
// un peer reportado caído se rechaza siempre. En el resto, durante el modo
// observador se acepta incluso de un ID menor; fuera de él, un ID mayor
// desplaza al líder, uno igual solo confirma, y uno menor no desplaza al
// líder actual y dispara elección.
func (s *electionState) handleCoordinator(fromID int) {
	if s.down[fromID] {
		return
	}
	leader := s.e.Leader()
	switch {
	case s.observer || leader == 0 || fromID > leader:
		s.acceptLeader(fromID)
	case fromID == leader:
		s.electionActive = false
		s.okReceived = false
		s.stopTimer()
	default:
		if !s.electionActive {
			s.startElection(reasonCoordinatorDown)
		}
	}
}

func (s *electionState) acceptLeader(fromID int) {
	s.observer = false
	s.electionActive = false
	s.okReceived = false
	s.stopTimer()
	s.e.logger.Info("coordinator announced",
		eventAttr, "WD_COORDINATOR_ANNOUNCED", "leader_id", fromID)
	s.setLeader(fromID)
}

// handleCoordinatorDown marca al peer como caído y, si era el líder,
// limpia el líder y re-elege (salvo en observador o con elección activa).
// Se marca siempre: NotifyCoordinatorDown se llama por cada PeerDown, no
// solo por el líder.
func (s *electionState) handleCoordinatorDown(peerID int) {
	s.down[peerID] = true
	if peerID != s.e.Leader() {
		return
	}
	s.setLeader(0)
	if s.observer || s.electionActive {
		return
	}
	s.startElection(reasonCoordinatorDown)
}

// handlePeerUp clears the down marker and, si self es el líder, reenvía
// COORDINATOR al peer recuperado para que conozca al coordinador durante
// su período de observación.
func (s *electionState) handlePeerUp(peerID int) {
	delete(s.down, peerID)
	if s.e.Leader() != s.e.id {
		return
	}
	msg := protocol.Control{Type: protocol.CoordinatorType, FromID: uint32(s.e.id)}
	s.e.sendControl(peerID, msg)
	s.e.logger.Info("coordinator re-announced to rejoined peer",
		eventAttr, "WD_COORDINATOR_ANNOUNCED", "leader_id", s.e.id)
}

// setLeader publishes a new coordinator. Clearing the leader (0) never
// emits a change, but remembers the outgoing coordinator so the next
// change reports it as OldLeader; a new coordinator emits one without
// blocking the loop.
func (s *electionState) setLeader(newLeader int) {
	oldLeader := s.e.Leader()
	if oldLeader == newLeader {
		return
	}
	if newLeader == 0 {
		if oldLeader != 0 {
			s.lastLeader = oldLeader
		}
		s.e.leader.Store(0)
		return
	}
	s.e.leader.Store(int64(newLeader))
	change := LeaderChange{OldLeader: oldLeader, NewLeader: newLeader}
	if oldLeader == 0 {
		change.OldLeader = s.lastLeader
	}
	select {
	case s.e.leaderChanges <- change:
	default:
		s.e.logger.Warn("leader change dropped, consumer slow",
			"old_leader", oldLeader, "new_leader", newLeader)
	}
}

func (s *electionState) knownPeer(peerID int) bool {
	_, ok := s.e.peers[peerID]
	return ok
}

// acceptLoop accepts one connection per control message until the listener
// is closed on shutdown.
func (e *Election) acceptLoop(ctx context.Context) {
	defer e.wg.Done()
	for {
		conn, err := e.listener.Accept()
		if err != nil {
			return
		}
		e.wg.Add(1)
		go e.handleConn(ctx, conn)
	}
}

// handleConn reads a single frame from a fresh connection and enqueues the
// decoded control message. Frames truncados o inválidos se descartan.
func (e *Election) handleConn(ctx context.Context, conn net.Conn) {
	defer e.wg.Done()
	defer conn.Close()

	if err := conn.SetReadDeadline(time.Now().Add(e.controlTimeout)); err != nil {
		return
	}
	payload, err := protocol.ReadFrame(conn)
	if err != nil {
		e.logger.Debug("dropping unreadable control frame", "err", err)
		return
	}
	msg, err := protocol.DecodeControl(payload)
	if err != nil {
		e.logger.Debug("dropping undecodable control message", "err", err)
		return
	}
	select {
	case e.inbox <- msg:
	case <-ctx.Done():
	}
}

// sendControl delivers one control message to a peer in its own goroutine,
// con dial y write deadlines, para no bloquear el owner loop.
func (e *Election) sendControl(toID int, msg protocol.Control) {
	addr, ok := e.peers[toID]
	if !ok {
		return
	}
	payload := protocol.EncodeControl(msg)
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		conn, err := net.DialTimeout("tcp4", addr, e.controlTimeout)
		if err != nil {
			e.logger.Debug("control dial failed", "peer_id", toID, "err", err)
			return
		}
		defer conn.Close()
		if err := conn.SetWriteDeadline(time.Now().Add(e.controlTimeout)); err != nil {
			return
		}
		if err := protocol.WriteFrame(conn, payload); err != nil {
			e.logger.Debug("control write failed", "peer_id", toID, "err", err)
		}
	}()
}

// otherPeers returns every known peer except self, sorted for stable sends.
func (e *Election) otherPeers() []int {
	ids := make([]int, 0, len(e.peers))
	for id := range e.peers {
		if id != e.id {
			ids = append(ids, id)
		}
	}
	sort.Ints(ids)
	return ids
}

// higherPeers returns the known peers with an ID greater than self.
func (e *Election) higherPeers() []int {
	var ids []int
	for _, id := range e.otherPeers() {
		if id > e.id {
			ids = append(ids, id)
		}
	}
	return ids
}
