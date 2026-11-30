package election

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"sync/atomic"
	"time"

	"tp-wikimedia/watchdog/internal/chanutil"
	"tp-wikimedia/watchdog/mesh"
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

const channelCapacity = 16

// ErrControlsClosed signals that the control stream feeding the election
// dried up (the mesh shut down) while the context was still alive.
var ErrControlsClosed = errors.New("control stream closed")

// ControlSender delivers one control message to a peer, reporting whether it
// was accepted. PeerMesh implements it: sends fail while the peer is
// disconnected and never block the caller.
type ControlSender interface {
	Send(context.Context, int, protocol.Control) bool
}

// timerPhase identifies what a timer expiry means to the owner loop.
type timerPhase int

const (
	phaseNone timerPhase = iota
	phaseObserver
	phaseWaitOK
	phaseWaitCoordinator
)

// Election runs the bully protocol over the persistent TCP peer mesh. A
// single owner goroutine (the Run loop) holds every mutable piece of election
// state and the phase is the only representation of it; Leader is an atomic
// snapshot for external readers. Inbound controls arrive on the channel
// passed to Run (the mesh's Controls) and outbound sends go through the
// ControlSender, so this type never touches the network directly.
type Election struct {
	id     int
	peers  map[int]string
	sender ControlSender
	cfg    ElectionConfig
	logger *slog.Logger

	leader atomic.Int64

	events        chan mesh.ConnectivityEvent
	leaderChanges chan LeaderChange

	done chan struct{}
}

func NewElection(id int, peers map[int]string, sender ControlSender,
	cfg ElectionConfig, logger *slog.Logger) *Election {
	if logger == nil {
		logger = slog.Default()
	}
	return &Election{
		id:            id,
		peers:         peers,
		sender:        sender,
		cfg:           cfg,
		logger:        logger,
		events:        make(chan mesh.ConnectivityEvent, channelCapacity),
		leaderChanges: make(chan LeaderChange, channelCapacity),
		done:          make(chan struct{}),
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

// NotifyPeerEvent reports a peer connectivity transition (mesh.ConnectivityDown or
// mesh.ConnectivityUp) to the owner loop. The send is cancellable through ctx,
// reports false once the election has stopped and never drops the event on a
// full queue: it blocks until delivered or cancelled.
func (e *Election) NotifyPeerEvent(ctx context.Context, event mesh.ConnectivityEvent) bool {
	select {
	case <-e.done:
		return false
	default:
	}
	select {
	case e.events <- event:
		return true
	case <-e.done:
		return false
	case <-ctx.Done():
		return false
	}
}

func (e *Election) Run(ctx context.Context, controls <-chan protocol.Control) error {
	defer func() {
		close(e.leaderChanges)
		close(e.done)
	}()
	if err := e.cfg.validate(); err != nil {
		return err
	}
	state := electionState{e: e, ctx: ctx, timer: time.NewTimer(time.Hour), down: make(map[int]bool)}
	if !state.timer.Stop() {
		<-state.timer.C
	}
	state.enterObserver()

	err := state.run(ctx, controls)

	state.stopTimer()
	return err
}

// run is the owner loop: the only place that mutates election state.
func (s *electionState) run(ctx context.Context, controls <-chan protocol.Control) error {
	s.ctx = ctx
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case msg, ok := <-controls:
			if !ok {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				return ErrControlsClosed
			}
			s.handleControl(msg)
		case ev := <-s.e.events:
			s.handlePeerEvent(ev)
		case <-s.timer.C:
			s.handleTimerExpiry()
		}
	}
}

type electionState struct {
	e     *Election
	timer *time.Timer
	phase timerPhase

	// ctx is the Run context, captured once by the owner loop so outbound
	// sends and leader-change publishes abort with the election.
	ctx context.Context

	lastReason string

	// down marks the peers the mesh reported down. A control message from a
	// marked peer is rejected: since mesh.ConnectivityDown is emitted once per
	// outage, accepting it again would tie the cluster to a dead leader. The
	// marker is cleared on mesh.ConnectivityUp.
	down map[int]bool

	// lastLeader remembers the last non-null coordinator, so the change
	// after a clearing (leader 0) reports the correct OldLeader.
	lastLeader int

	// leaderConfirmedAt is the last time the standing coordinator was
	// confirmed: on acceptLeader/becomeLeader and on every COORDINATOR
	// received from it. A coordinator learned second-hand and never
	// re-confirmed within cfg.Timeout is stale and gets challenged instead
	// of re-announced — re-announcing it forever would livelock the cluster
	// once it is dead.
	leaderConfirmedAt time.Time
}

func (s *electionState) observing() bool {
	return s.phase == phaseObserver
}

func (s *electionState) electionActive() bool {
	return s.phase == phaseWaitOK || s.phase == phaseWaitCoordinator
}

// leaderFresh reports whether the standing coordinator was confirmed within
// the confirmation window (cfg.Timeout). A coordinator never confirmed, or
// not confirmed recently, is stale: this node only learned of it second-hand
// and must not re-announce it — it challenges it instead.
func (s *electionState) leaderFresh() bool {
	return !s.leaderConfirmedAt.IsZero() && time.Since(s.leaderConfirmedAt) < s.e.cfg.Timeout
}

func (s *electionState) handlePeerEvent(ev mesh.ConnectivityEvent) {
	switch ev.Kind {
	case mesh.ConnectivityDown:
		s.handleCoordinatorDown(ev.PeerID)
	case mesh.ConnectivityUp:
		s.handlePeerUp(ev.PeerID)
	}
}

// enterObserver starts the anti-flap observation period: no election is
// launched until the period expires or a COORDINATOR arrives.
func (s *electionState) enterObserver() {
	if s.e.cfg.ObserverPeriod <= 0 {
		s.startElection(reasonStartup)
		return
	}
	s.e.logger.Info("rejoin observer period started",
		eventAttr, "WD_REJOIN_OBSERVER", "period", s.e.cfg.ObserverPeriod)
	s.scheduleTimer(s.e.cfg.ObserverPeriod, phaseObserver)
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
	if s.electionActive() {
		return
	}
	s.lastReason = reason
	s.e.logger.Info("election started",
		eventAttr, "WD_ELECTION_STARTED", "reason", reason, "initiator", s.e.id)

	higher := s.e.higherPeers()
	if len(higher) == 0 {
		s.becomeLeader()
		return
	}
	msg := protocol.Control{Type: protocol.ElectionType, FromID: uint32(s.e.id)}
	for _, peerID := range higher {
		s.sendControl(peerID, msg)
	}
	s.scheduleTimer(s.e.cfg.Timeout, phaseWaitOK)
}

// restartElection re-runs the last election after waiting in vain for a
// COORDINATOR from a higher peer that answered OK.
func (s *electionState) restartElection() {
	s.stopTimer()
	s.startElection(s.lastReason)
}

// becomeLeader proclaims self coordinator and announces it to every peer.
func (s *electionState) becomeLeader() {
	s.stopTimer()
	s.leaderConfirmedAt = time.Now()

	msg := protocol.Control{Type: protocol.CoordinatorType, FromID: uint32(s.e.id)}
	for _, peerID := range s.e.otherPeers() {
		s.sendControl(peerID, msg)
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

// handleElection answers a lower candidate with OK and, outside observer
// mode and with no active election, resolves the candidacy. An ELECTION from
// a peer marked down is rejected: it would be dead and its message stale.
// With a known coordinator confirmed within the confirmation window, the
// lower node's election is obsolete: the standing coordinator is re-announced
// instead of launching an own election, because the higher-ID node would
// proclaim itself and steal leadership on a stale ELECTION (anti-flap). A
// stale coordinator — learned second-hand and never re-confirmed — is
// challenged instead: re-announcing it forever would livelock the cluster
// once it is dead. One's own leadership is exempt: a node needs no external
// confirmation of its own liveness, and challenging itself would emit a
// spurious {self,self} leader change and bounce the watchdog's term.
func (s *electionState) handleElection(fromID int) {
	if s.down[fromID] || fromID > s.e.id {
		return
	}
	reply := protocol.Control{Type: protocol.OKType, FromID: uint32(s.e.id)}
	s.sendControl(fromID, reply)
	s.e.logger.Info("ok sent to lower candidate",
		eventAttr, "WD_ELECTION_OK_SENT", "to_id", fromID)

	if s.observing() || s.electionActive() {
		return
	}
	if leader := s.e.Leader(); leader != 0 {
		if leader == s.e.id || s.leaderFresh() {
			reannounce := protocol.Control{Type: protocol.CoordinatorType, FromID: uint32(leader)}
			s.sendControl(fromID, reannounce)
			s.e.logger.Info("coordinator re-announced to lower candidate",
				eventAttr, "WD_COORDINATOR_ANNOUNCED", "leader_id", leader, "to_id", fromID)
			return
		}
		s.setLeader(0)
	}
	s.startElection(reasonElectionRecv)
}

// handleOK accepts the first OK from a higher peer during an election: the
// OK timer stops and a COORDINATOR timer starts. Duplicate OKs, OKs from a
// peer marked down or OKs outside an election never restart timers.
func (s *electionState) handleOK(fromID int) {
	if s.down[fromID] || fromID <= s.e.id || s.phase != phaseWaitOK {
		return
	}
	s.e.logger.Info("ok received from higher peer",
		eventAttr, "WD_ELECTION_OK_RECV", "from_id", fromID)
	s.scheduleTimer(s.e.cfg.Timeout, phaseWaitCoordinator)
}

// handleCoordinator applies an announcement from fromID. A COORDINATOR from
// a peer reported down is always rejected. Otherwise, during observer mode
// it is accepted even from a lower ID; outside it, a higher ID displaces the
// leader, an equal one only confirms (refreshing the confirmation window),
// and a lower one does not displace a freshly confirmed leader — the standing
// coordinator is re-announced to fromID so anti-flap is preserved without
// stealing leadership. A stale leader is displaced instead: re-announcing it
// would livelock the cluster once it is dead. One's own leadership is exempt:
// a live leader never yields to a lower ID just because its own confirmation
// window expired.
func (s *electionState) handleCoordinator(fromID int) {
	if s.down[fromID] {
		return
	}
	leader := s.e.Leader()
	switch {
	case s.observing() || leader == 0 || fromID > leader:
		s.acceptLeader(fromID)
	case fromID == leader:
		s.stopTimer()
		s.leaderConfirmedAt = time.Now()
	default:
		if leader == s.e.id || s.leaderFresh() {
			reannounce := protocol.Control{Type: protocol.CoordinatorType, FromID: uint32(leader)}
			s.sendControl(fromID, reannounce)
			s.e.logger.Info("coordinator re-announced to lower coordinator",
				eventAttr, "WD_COORDINATOR_ANNOUNCED", "leader_id", leader, "to_id", fromID)
			return
		}
		s.acceptLeader(fromID)
	}
}

func (s *electionState) acceptLeader(fromID int) {
	s.stopTimer()
	s.leaderConfirmedAt = time.Now()
	s.e.logger.Info("coordinator announced",
		eventAttr, "WD_COORDINATOR_ANNOUNCED", "leader_id", fromID)
	s.setLeader(fromID)
}

// handleCoordinatorDown marks the peer as down and, if it was the leader,
// clears the leader and re-elects (unless observing or with an active
// election). The peer is always marked: mesh.ConnectivityDown is emitted on every
// outage, not only the leader's.
func (s *electionState) handleCoordinatorDown(peerID int) {
	s.down[peerID] = true
	if peerID != s.e.Leader() {
		return
	}
	s.setLeader(0)
	if s.observing() || s.electionActive() {
		return
	}
	s.startElection(reasonCoordinatorDown)
}

// handlePeerUp clears the down marker and, if self is the leader, re-sends
// COORDINATOR to the rejoined peer so it learns the coordinator during its
// observer period.
func (s *electionState) handlePeerUp(peerID int) {
	delete(s.down, peerID)
	if s.e.Leader() != s.e.id {
		return
	}
	msg := protocol.Control{Type: protocol.CoordinatorType, FromID: uint32(s.e.id)}
	s.sendControl(peerID, msg)
	s.e.logger.Info("coordinator re-announced to rejoined peer",
		eventAttr, "WD_COORDINATOR_ANNOUNCED", "leader_id", s.e.id)
}

// setLeader publishes a new coordinator. Clearing the leader (0) never
// emits a change, but remembers the outgoing coordinator so the next
// change reports it as OldLeader; a new coordinator is delivered blocking
// with a cancellable send, so a change is never lost behind a slow
// consumer.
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
	chanutil.SendOrDone(s.ctx, s.e.leaderChanges, change)
}

func (s *electionState) knownPeer(peerID int) bool {
	_, ok := s.e.peers[peerID]
	return ok
}

// sendControl hands one control message to the sender under the election
// context; delivery failures (disconnected peer) are the mesh's log to keep.
func (s *electionState) sendControl(toID int, msg protocol.Control) {
	s.e.sender.Send(s.ctx, toID, msg)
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
