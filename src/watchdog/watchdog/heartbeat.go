package watchdog

import (
	"context"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"tp-wikimedia/watchdog/protocol"
)

const eventAttr = "event"

// Heartbeat supervises the watchdog peers over UDP: one receiver for all
// inbound datagrams and one pinger goroutine per peer, each owning its own
// PeerState. Peer events are published on the channel returned by Events,
// which Run closes when it returns.
type Heartbeat struct {
	conn        *net.UDPConn
	selfID      int
	generation  uint64
	peers       map[int]string
	interval    time.Duration
	timeout     time.Duration
	missedPings int
	logger      *slog.Logger

	seq   atomic.Uint64
	hbSeq atomic.Uint64

	mu      sync.Mutex
	pending map[uint64]pendingPong

	events chan PeerEvent
	wg     sync.WaitGroup
}

type pendingPong struct {
	peerID int
	ch     chan protocol.Pong
}

func NewHeartbeat(conn *net.UDPConn, selfID int, generation uint64, peers map[int]string,
	interval, timeout time.Duration, missedPings int, logger *slog.Logger) *Heartbeat {
	if logger == nil {
		logger = slog.Default()
	}
	if interval <= 0 {
		interval = time.Second
	}
	if timeout <= 0 {
		timeout = interval
	}
	if missedPings <= 0 {
		missedPings = 1
	}
	return &Heartbeat{
		conn:        conn,
		selfID:      selfID,
		generation:  generation,
		peers:       peers,
		interval:    interval,
		timeout:     timeout,
		missedPings: missedPings,
		logger:      logger.With("wd_id", selfID),
		pending:     make(map[uint64]pendingPong),
		events:      make(chan PeerEvent, 16),
	}
}

func (h *Heartbeat) Events() <-chan PeerEvent {
	return h.events
}

func (h *Heartbeat) Run(ctx context.Context) error {
	h.wg.Add(1)
	go h.serve()

	for peerID, addr := range h.peers {
		h.wg.Add(1)
		go h.runPeer(ctx, peerID, addr)
	}

	<-ctx.Done()
	h.conn.Close()
	h.wg.Wait()
	close(h.events)
	return ctx.Err()
}

// serve reads datagrams until the socket is closed on shutdown.
func (h *Heartbeat) serve() {
	defer h.wg.Done()
	buf := make([]byte, protocol.MaxFrameSize)
	for {
		n, addr, err := h.conn.ReadFromUDP(buf)
		if err != nil {
			return
		}
		h.handleDatagram(buf[:n], addr)
	}
}

func (h *Heartbeat) handleDatagram(data []byte, addr *net.UDPAddr) {
	tType, err := protocol.TypeOf(data)
	if err != nil {
		h.logger.Warn("undecodable datagram, dropping", "err", err)
		return
	}
	switch tType {
	case protocol.PingType:
		h.answerPing(data, addr)
	case protocol.PongType:
		h.deliverPong(data)
	}
}

func (h *Heartbeat) answerPing(data []byte, addr *net.UDPAddr) {
	ping, err := protocol.DecodePing(data)
	if err != nil {
		h.logger.Warn("undecodable ping, dropping", "err", err)
		return
	}
	pong := protocol.Pong{
		Seq:          ping.Seq,
		SenderID:     uint32(h.selfID),
		Generation:   h.generation,
		HeartbeatSeq: h.hbSeq.Add(1),
	}
	if _, err := h.conn.WriteToUDP(protocol.EncodePong(pong), addr); err != nil {
		h.logger.Warn("pong write failed", "err", err)
	}
}

// deliverPong hands a valid pong to its waiter. A pong with an unknown seq or
// a sender_id that does not match the pending peer is dropped without
// touching any peer state.
func (h *Heartbeat) deliverPong(data []byte) {
	pong, err := protocol.DecodePong(data)
	if err != nil {
		h.logger.Warn("undecodable pong, dropping", "err", err)
		return
	}

	h.mu.Lock()
	pending, ok := h.pending[pong.Seq]
	if ok && uint32(pending.peerID) != pong.SenderID {
		ok = false
	}
	if ok {
		delete(h.pending, pong.Seq)
	}
	h.mu.Unlock()

	if !ok {
		return
	}
	pending.ch <- pong
}

// runPeer pings one peer every interval until ctx is done. La resolución
// ocurre en cada ping: una dirección irresoluble se traduce en un ping
// perdido y el pinger reintenta en el próximo tick en vez de salir.
func (h *Heartbeat) runPeer(ctx context.Context, peerID int, addr string) {
	defer h.wg.Done()
	state := NewPeerState(peerID, h.missedPings)
	ticker := time.NewTicker(h.interval)
	defer ticker.Stop()

	for {
		h.ping(ctx, peerID, addr, &state)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// ping resolves the peer address, sends one heartbeat and waits for its
// pong up to the timeout, translating the outcome into peer state events.
// A resolution failure counts as a missed heartbeat: transient DNS o
// address errors no deben silenciar la supervisión del peer.
func (h *Heartbeat) ping(ctx context.Context, peerID int, addr string, state *PeerState) {
	peerAddr, err := net.ResolveUDPAddr("udp4", addr)
	if err != nil {
		h.logger.Warn("unresolvable peer address, counting as missed heartbeat",
			"peer_id", peerID, "addr", addr, "err", err)
		h.applyEvents(ctx, state.Miss())
		return
	}

	seq := h.seq.Add(1)
	resp := make(chan protocol.Pong, 1)

	h.mu.Lock()
	h.pending[seq] = pendingPong{peerID: peerID, ch: resp}
	h.mu.Unlock()
	defer func() {
		h.mu.Lock()
		delete(h.pending, seq)
		h.mu.Unlock()
	}()

	h.logger.Debug("heartbeat sent", eventAttr, "WD_HEARTBEAT", "peer_id", peerID, "seq", seq)
	payload := protocol.EncodePing(protocol.Ping{Seq: seq, SenderID: uint32(h.selfID)})
	if _, err := h.conn.WriteToUDP(payload, peerAddr); err != nil {
		h.logger.Warn("ping write failed", "peer_id", peerID, "err", err)
	}

	timer := time.NewTimer(h.timeout)
	defer timer.Stop()

	var events []PeerEvent
	select {
	case <-ctx.Done():
		return
	case pong := <-resp:
		events = state.Pong(pong.Generation)
	case <-timer.C:
		events = state.Miss()
	}
	h.applyEvents(ctx, events)
}

func (h *Heartbeat) applyEvents(ctx context.Context, events []PeerEvent) {
	for _, ev := range events {
		h.logEvent(ev)
		h.emit(ctx, ev)
	}
}

func (h *Heartbeat) emit(ctx context.Context, ev PeerEvent) {
	select {
	case h.events <- ev:
	case <-ctx.Done():
	}
}

func (h *Heartbeat) logEvent(ev PeerEvent) {
	switch ev.Kind {
	case PeerSuspected:
		h.logger.Warn("peer suspected", eventAttr, "WD_PEER_SUSPECTED",
			"peer_id", ev.PeerID, "missed", ev.Missed)
	case PeerDown:
		h.logger.Error("peer down", eventAttr, "WD_PEER_DOWN", "peer_id", ev.PeerID)
	case PeerUp:
		h.logger.Info("peer up", eventAttr, "WD_PEER_UP",
			"peer_id", ev.PeerID, "generation", ev.Generation, "prev_generation", ev.PrevGeneration)
	}
}
