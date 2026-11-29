package watchdog

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"tp-wikimedia/watchdog/protocol"
)

// NodeTarget identifies one monitored processing node.
type NodeTarget struct {
	ID   string
	Role string
	Addr string
}

// MonitorConfig bounds the leader node monitor.
type MonitorConfig struct {
	Nodes            []NodeTarget
	Interval         time.Duration
	Timeout          time.Duration
	NoProgressWindow time.Duration
	MissedPings      int
}

// nodeState is the liveness state of one monitored node.
type nodeState byte

const (
	nodeOK nodeState = iota
	nodeSuspected
	nodeDown
)

// NodeMonitor pings every configured node concurrently from one ephemeral
// UDP socket: a single receiver dispatches pongs by sequence number and one
// persistent pinger per node owns its state machine, so a silent node never
// delays a healthy one. Valid pongs feed progress samples to the monitor
// loop, which emits stalled restarts under the comparative rule.
type NodeMonitor struct {
	cfg    MonitorConfig
	events chan<- ExecutorEvent
	logger *slog.Logger

	seq atomic.Uint64
}

func NewNodeMonitor(cfg MonitorConfig, events chan<- ExecutorEvent, logger *slog.Logger) *NodeMonitor {
	if logger == nil {
		logger = slog.Default()
	}
	return &NodeMonitor{cfg: cfg, events: events, logger: logger}
}

// pingerEvent is either a pong routed by the receiver or a local ping
// timeout, both consumed by the owning pinger.
type pingerEvent struct {
	seq     uint64
	timeout bool
	pong    protocol.NodePong
}

// pongDispatch routes pongs to the pinger channel registered for their seq.
// Entries are removed exactly once, by the receiver on a pong or by the
// pinger on timeout/cancel, so late or duplicate datagrams find no entry.
type pongDispatch struct {
	mu    sync.Mutex
	chans map[uint64]chan pingerEvent
}

func newPongDispatch() *pongDispatch {
	return &pongDispatch{chans: make(map[uint64]chan pingerEvent)}
}

func (d *pongDispatch) register(seq uint64, ch chan pingerEvent) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.chans[seq] = ch
}

func (d *pongDispatch) take(seq uint64) (chan pingerEvent, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	ch, ok := d.chans[seq]
	if ok {
		delete(d.chans, seq)
	}
	return ch, ok
}

// Run binds an ephemeral UDP socket, starts the receiver and one pinger per
// node, and consumes progress samples until ctx is cancelled. It closes the
// socket and joins every goroutine before returning ctx.Err().
func (m *NodeMonitor) Run(ctx context.Context) error {
	if m.cfg.Interval <= 0 {
		return fmt.Errorf("monitor: interval must be positive")
	}
	if m.cfg.Timeout <= 0 {
		return fmt.Errorf("monitor: timeout must be positive")
	}
	if m.cfg.MissedPings < 1 {
		return fmt.Errorf("monitor: missed pings must be at least 1")
	}

	conn, err := net.ListenUDP("udp4", &net.UDPAddr{Port: 0})
	if err != nil {
		return fmt.Errorf("monitor: bind udp: %w", err)
	}

	ctx, cancel := context.WithCancel(ctx)

	dispatch := newPongDispatch()
	samples := make(chan ProgressSample, 4*len(m.cfg.Nodes)+16)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		m.receive(ctx, conn, dispatch)
	}()
	for _, target := range m.cfg.Nodes {
		target := target
		wg.Add(1)
		go func() {
			defer wg.Done()
			m.runPinger(ctx, conn, target, dispatch, samples)
		}()
	}

	runErr := m.runLoop(ctx, samples)

	cancel()
	conn.Close()
	wg.Wait()
	return runErr
}

// receive is the single UDP reader. It drops undecodable datagrams and pongs
// whose seq has no pending entry (unknown or already answered).
func (m *NodeMonitor) receive(ctx context.Context, conn *net.UDPConn, dispatch *pongDispatch) {
	buf := make([]byte, protocol.MaxDatagramSize)
	for {
		n, _, err := conn.ReadFromUDP(buf)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			m.logger.Warn("monitor socket read failed", "err", err)
			continue
		}
		pong, err := protocol.DecodeNodePong(buf[:n])
		if err != nil {
			m.logger.Debug("dropping undecodable pong", "err", err)
			continue
		}
		if ch, ok := dispatch.take(pong.Seq); ok {
			select {
			case ch <- pingerEvent{seq: pong.Seq, pong: pong}:
			case <-ctx.Done():
				return
			}
		}
	}
}

// runPinger is the persistent per-node goroutine: it fires one ping per
// tick, tracks outstanding pings with timers, owns the node state machine
// and emits logs and executor events. All state lives in this goroutine.
func (m *NodeMonitor) runPinger(ctx context.Context, conn *net.UDPConn, target NodeTarget, dispatch *pongDispatch, samples chan<- ProgressSample) {
	state := nodeOK
	misses := 0
	var generation uint64
	outstanding := make(map[uint64]*time.Timer)
	events := make(chan pingerEvent, 64)

	sendEvent := func(ev ExecutorEvent) {
		select {
		case m.events <- ev:
		case <-ctx.Done():
		}
	}

	handleMiss := func() {
		misses++
		if state == nodeOK {
			state = nodeSuspected
			m.logger.Warn("node suspected", eventAttr, "WD_NODE_SUSPECTED", "node", target.ID, "role", target.Role, "misses", misses)
		}
		if state == nodeSuspected && misses >= m.cfg.MissedPings {
			state = nodeDown
			m.logger.Warn("node down", eventAttr, "WD_NODE_DOWN", "node", target.ID, "role", target.Role, "misses", misses)
			sendEvent(ExecutorEvent{Kind: RestartRequested, TargetID: target.ID, TargetKind: TargetNode, Reason: "down", Generation: generation})
		}
	}

	handlePong := func(pong protocol.NodePong) {
		misses = 0
		recovered := state == nodeDown
		switch state {
		case nodeDown:
			state = nodeOK
		case nodeSuspected:
			state = nodeOK
			m.logger.Debug("node responding again", "node", target.ID, "role", target.Role)
		}
		// A generation bump means the process was replaced and is answering
		// again. Even when the pinger never reached nodeDown (a stalled
		// restart of a healthy node that comes back within a few pings), the
		// executor must learn the recovery or its grace timer re-kills the
		// target in a loop.
		if recovered || (pong.Generation > generation && generation != 0) {
			m.logger.Info("node recovered", eventAttr, "WD_NODE_UP", "node", target.ID, "role", target.Role, "generation", pong.Generation)
			sendEvent(ExecutorEvent{Kind: RecoveryObserved, TargetID: target.ID, TargetKind: TargetNode, Generation: pong.Generation})
		}
		generation = pong.Generation
		select {
		case samples <- ProgressSample{NodeID: target.ID, Role: target.Role, Count: pong.ProcessedCount, Generation: pong.Generation}:
		case <-ctx.Done():
		}
	}

	ticker := time.NewTicker(m.cfg.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			for seq, timer := range outstanding {
				timer.Stop()
				delete(outstanding, seq)
			}
			return
		case <-ticker.C:
			seq := m.seq.Add(1)
			dispatch.register(seq, events)
			addr, err := net.ResolveUDPAddr("udp", target.Addr)
			if err != nil {
				dispatch.take(seq)
				m.logger.Warn("node address unresolved", "node", target.ID, "addr", target.Addr, "err", err)
				handleMiss()
				continue
			}
			if _, err := conn.WriteToUDP(protocol.EncodeNodePing(protocol.NodePing{Seq: seq}), addr); err != nil {
				dispatch.take(seq)
				m.logger.Warn("node ping failed", "node", target.ID, "addr", target.Addr, "err", err)
				handleMiss()
				continue
			}
			outstanding[seq] = time.AfterFunc(m.cfg.Timeout, func() {
				select {
				case events <- pingerEvent{seq: seq, timeout: true}:
				case <-ctx.Done():
				}
			})
		case ev := <-events:
			if ev.timeout {
				if _, ok := outstanding[ev.seq]; !ok {
					continue
				}
				delete(outstanding, ev.seq)
				// The entry is already gone when a pong (even an invalid
				// one) reached the receiver; the ping still went unanswered.
				dispatch.take(ev.seq)
				handleMiss()
				continue
			}
			// Identity is validated here, in the owning pinger.
			if ev.pong.NodeID != target.ID {
				m.logger.Debug("dropping pong with mismatched node id", "node", target.ID, "got", ev.pong.NodeID, "seq", ev.seq)
				continue
			}
			timer, ok := outstanding[ev.seq]
			if !ok {
				continue
			}
			timer.Stop()
			delete(outstanding, ev.seq)
			handlePong(ev.pong)
		}
	}
}

// runLoop consumes progress samples and periodically applies the stalled
// rule with the monitor's monotonic clock. It returns ctx.Err().
func (m *NodeMonitor) runLoop(ctx context.Context, samples <-chan ProgressSample) error {
	stalledEnabled := m.cfg.NoProgressWindow > 0
	var tracker *progressTracker
	var tick <-chan time.Time
	if stalledEnabled {
		tracker = newProgressTracker(m.cfg.Nodes, m.cfg.NoProgressWindow)
		cadence := m.cfg.NoProgressWindow / 2
		if cadence < time.Millisecond {
			cadence = time.Millisecond
		}
		ticker := time.NewTicker(cadence)
		defer ticker.Stop()
		tick = ticker.C
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case sample := <-samples:
			if stalledEnabled {
				tracker.observe(sample, time.Now())
				m.emitStalled(ctx, tracker)
			}
		case <-tick:
			m.emitStalled(ctx, tracker)
		}
	}
}

// emitStalled reports every stalled detection once; the tracker suppresses
// re-reports for a full window while pinging continues, and the executor
// coalesces repeated requests.
func (m *NodeMonitor) emitStalled(ctx context.Context, tracker *progressTracker) {
	now := time.Now()
	for _, st := range tracker.stalled(now) {
		tracker.reset(st.id, now)
		m.logger.Warn("node stalled", eventAttr, "WD_NODE_STALLED", "node", st.id, "role", st.role, "generation", st.generation)
		select {
		case m.events <- ExecutorEvent{Kind: RestartRequested, TargetID: st.id, TargetKind: TargetNode, Reason: "stalled", Generation: st.generation}:
		case <-ctx.Done():
			return
		}
	}
}
