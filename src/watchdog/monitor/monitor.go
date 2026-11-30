package monitor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"

	"tp-wikimedia/watchdog/executor"
	"tp-wikimedia/watchdog/internal/chanutil"
	"tp-wikimedia/watchdog/progress"
	"tp-wikimedia/watchdog/protocol"
)

const eventAttr = "event"

// dialUDP is the socket constructor used by pinger dials; tests override it
// to count or intercept dials.
var dialUDP = net.DialUDP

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
	// NodeWindows overrides the stalled window for specific nodes by id;
	// nodes absent from the map use NoProgressWindow.
	NodeWindows map[string]time.Duration
	MissedPings int
}

func (c MonitorConfig) validate() error {
	if c.Interval <= 0 {
		return fmt.Errorf("monitor: interval must be positive")
	}
	if c.Timeout <= 0 {
		return fmt.Errorf("monitor: timeout must be positive")
	}
	if c.MissedPings < 1 {
		return fmt.Errorf("monitor: missed pings must be at least 1")
	}
	return nil
}

// nodeState is the liveness state of one monitored node.
type nodeState byte

const (
	nodeOK nodeState = iota
	nodeSuspected
	nodeDown
)

// NodeMonitor pings every configured node from one pinger goroutine per
// node, each with its own connected UDP socket: a silent node never delays a
// healthy one and no shared demultiplexing is needed. Valid pongs feed
// progress samples to the monitor loop, which emits stalled restarts under
// the in-flight rule: messages entered but never completed for a whole
// window.
type NodeMonitor struct {
	cfg    MonitorConfig
	events chan<- executor.ExecutorEvent
	logger *slog.Logger
}

func NewNodeMonitor(cfg MonitorConfig, events chan<- executor.ExecutorEvent, logger *slog.Logger) *NodeMonitor {
	if logger == nil {
		logger = slog.Default()
	}
	return &NodeMonitor{cfg: cfg, events: events, logger: logger}
}

// Run starts one pinger per node and consumes progress samples until ctx is
// cancelled. It joins every pinger before returning ctx.Err().
func (m *NodeMonitor) Run(ctx context.Context) error {
	if err := m.cfg.validate(); err != nil {
		return err
	}

	ctx, cancel := context.WithCancel(ctx)
	samples := make(chan progress.Sample, 4*len(m.cfg.Nodes)+16)

	var wg sync.WaitGroup
	for _, target := range m.cfg.Nodes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m.runPinger(ctx, target, samples)
		}()
	}

	runErr := m.runLoop(ctx, samples)

	cancel()
	wg.Wait()
	return runErr
}

type nodePinger struct {
	ctx     context.Context
	monitor *NodeMonitor
	target  NodeTarget
	samples chan<- progress.Sample

	conn      *net.UDPConn
	stopClose func() bool
	buf       []byte

	state      nodeState
	misses     int
	generation uint64
	seq        uint64
}

// runPinger is the persistent per-node goroutine: on every tick it sends one
// ping through the node's connected socket and waits for its pong, owning
// the node state machine and emitting logs and executor events. All state
// lives in this goroutine.
func (m *NodeMonitor) runPinger(ctx context.Context, target NodeTarget, samples chan<- progress.Sample) {
	p := &nodePinger{
		ctx:     ctx,
		monitor: m,
		target:  target,
		samples: samples,
		buf:     make([]byte, protocol.MaxDatagramSize),
	}
	defer p.closeConn()

	ticker := time.NewTicker(m.cfg.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if p.state == nodeDown {
			// The node is down: drop the connected socket so this tick's
			// dial re-resolves DNS, in case a restarted container received
			// a different IP address. No-op when the socket is already nil.
			p.closeConn()
		}
		if p.conn == nil {
			if !p.dial() {
				p.handleMiss()
				continue
			}
		}
		if !p.pingOnce() {
			return
		}
	}
}

func (p *nodePinger) closeConn() {
	if p.stopClose != nil {
		p.stopClose()
		p.stopClose = nil
	}
	if p.conn != nil {
		p.conn.Close()
		p.conn = nil
	}
}

// dial opens the pinger's connected UDP socket and arranges for it to close
// on cancellation, so an in-flight read never outlives the pinger. It
// reports false on failure; the caller counts the miss and retries next tick.
func (p *nodePinger) dial() bool {
	addr, err := net.ResolveUDPAddr("udp4", p.target.Addr)
	if err != nil {
		p.monitor.logger.Warn("node address unresolved", "node", p.target.ID, "addr", p.target.Addr, "err", err)
		return false
	}
	conn, err := dialUDP("udp4", nil, addr)
	if err != nil {
		p.monitor.logger.Warn("node socket dial failed", "node", p.target.ID, "addr", p.target.Addr, "err", err)
		return false
	}
	p.conn = conn
	p.stopClose = context.AfterFunc(p.ctx, func() { conn.Close() })
	return true
}

// pingOnce sends one ping and waits up to the configured timeout for its
// pong, dropping undecodable datagrams and stale answers to older pings. It
// reports false when the pinger must stop because the context was cancelled.
func (p *nodePinger) pingOnce() bool {
	conn := p.conn
	p.seq++
	seq := p.seq
	if _, err := conn.Write(protocol.EncodeNodePing(protocol.NodePing{Seq: seq})); err != nil {
		if p.ctx.Err() != nil {
			return false
		}
		p.monitor.logger.Warn("node ping failed", "node", p.target.ID, "addr", p.target.Addr, "err", err)
		p.handleMiss()
		return true
	}
	if err := conn.SetReadDeadline(time.Now().Add(p.monitor.cfg.Timeout)); err != nil {
		p.monitor.logger.Warn("node read deadline failed", "node", p.target.ID, "err", err)
		p.handleMiss()
		return true
	}
	for {
		n, err := conn.Read(p.buf)
		if err != nil {
			if p.ctx.Err() != nil {
				return false
			}
			var nerr net.Error
			if !errors.As(err, &nerr) || !nerr.Timeout() {
				p.monitor.logger.Warn("node read failed", "node", p.target.ID, "err", err)
			}
			p.handleMiss()
			return true
		}
		pong, err := protocol.DecodeNodePong(p.buf[:n])
		if err != nil {
			p.monitor.logger.Debug("dropping undecodable pong", "node", p.target.ID, "err", err)
			continue
		}
		if pong.Seq != seq {
			continue
		}
		if pong.NodeID != p.target.ID {
			p.monitor.logger.Debug("dropping pong with mismatched node id", "node", p.target.ID, "got", pong.NodeID, "seq", seq)
			p.handleMiss()
			return true
		}
		p.handlePong(pong)
		return true
	}
}

func (p *nodePinger) sendEvent(ev executor.ExecutorEvent) {
	chanutil.SendOrDone(p.ctx, p.monitor.events, ev)
}

func (p *nodePinger) handleMiss() {
	p.misses++
	if p.state == nodeOK {
		p.state = nodeSuspected
		p.monitor.logger.Warn("node suspected", eventAttr, "WD_NODE_SUSPECTED", "node", p.target.ID, "role", p.target.Role, "misses", p.misses)
	}
	if p.state == nodeSuspected && p.misses >= p.monitor.cfg.MissedPings {
		p.state = nodeDown
		// Drop the connected UDP socket so the next tick re-resolves DNS
		// in case a restarted container received a different IP address.
		p.closeConn()
		p.monitor.logger.Warn("node down", eventAttr, "WD_NODE_DOWN", "node", p.target.ID, "role", p.target.Role, "misses", p.misses)
		p.sendEvent(executor.ExecutorEvent{Kind: executor.RestartRequested, TargetID: p.target.ID, TargetKind: executor.TargetNode, Reason: "down", Generation: p.generation})
	}
}

func (p *nodePinger) handlePong(pong protocol.NodePong) {
	p.misses = 0
	recovered := p.state == nodeDown
	switch p.state {
	case nodeDown:
		p.state = nodeOK
	case nodeSuspected:
		p.state = nodeOK
		p.monitor.logger.Debug("node responding again", "node", p.target.ID, "role", p.target.Role)
	}
	// A generation bump means the process was replaced and is answering
	// again. Even when the pinger never reached nodeDown (a stalled
	// restart of a healthy node that comes back within a few pings), the
	// executor must learn the recovery or its grace timer re-kills the
	// target in a loop.
	if recovered || (pong.Generation > p.generation && p.generation != 0) {
		p.monitor.logger.Info("node recovered", eventAttr, "WD_NODE_UP", "node", p.target.ID, "role", p.target.Role, "generation", pong.Generation)
		p.sendEvent(executor.ExecutorEvent{Kind: executor.RecoveryObserved, TargetID: p.target.ID, TargetKind: executor.TargetNode, Generation: pong.Generation})
	}
	p.generation = pong.Generation
	chanutil.SendOrDone(p.ctx, p.samples, progress.Sample{NodeID: p.target.ID, Role: p.target.Role, Count: pong.ProcessedCount, InFlight: pong.InFlight, Generation: pong.Generation})
}

// runLoop consumes progress samples and periodically applies the stalled
// rule with the monitor's monotonic clock. It returns ctx.Err().
func (m *NodeMonitor) runLoop(ctx context.Context, samples <-chan progress.Sample) error {
	stalledEnabled := m.cfg.NoProgressWindow > 0
	var tracker *progress.Tracker
	var tick <-chan time.Time
	if stalledEnabled {
		targets := make([]progress.Target, 0, len(m.cfg.Nodes))
		for _, node := range m.cfg.Nodes {
			targets = append(targets, progress.Target{ID: node.ID, Role: node.Role, Window: m.cfg.NodeWindows[node.ID]})
		}
		tracker = progress.NewTracker(targets, m.cfg.NoProgressWindow)
		cadence := max(m.cfg.NoProgressWindow/2, time.Millisecond)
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
				tracker.Observe(sample, time.Now())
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
func (m *NodeMonitor) emitStalled(ctx context.Context, tracker *progress.Tracker) {
	now := time.Now()
	for _, st := range tracker.Stalled(now) {
		tracker.Reset(st.ID, now)
		m.logger.Warn("node stalled", eventAttr, "WD_NODE_STALLED", "node", st.ID, "role", st.Role, "generation", st.Generation)

		ev := executor.ExecutorEvent{
			Kind:       executor.RestartRequested,
			TargetID:   st.ID,
			TargetKind: executor.TargetNode,
			Reason:     "stalled",
			Generation: st.Generation,
		}
		if !chanutil.SendOrDone(ctx, m.events, ev) {
			return
		}
	}
}
