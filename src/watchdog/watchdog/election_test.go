package watchdog

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"tp-wikimedia/watchdog/protocol"
)

const (
	elTestTimeout  = 250 * time.Millisecond
	elTestObserver = 150 * time.Millisecond
	elTestDeadline = 3 * time.Second
)

func listenTCP(t *testing.T) *net.TCPListener {
	t.Helper()
	ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.ParseIP("127.0.0.1")})
	if err != nil {
		t.Fatalf("ListenTCP: %v", err)
	}
	t.Cleanup(func() { ln.Close() })
	return ln
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

type electionNode struct {
	e      *Election
	cancel context.CancelFunc
	runErr chan error
}

type electionCluster struct {
	nodes map[int]*electionNode
	addrs map[int]string
}

// startElectionCluster crea los listeners 127.0.0.1:0 antes de construir el
// cluster, así las direcciones se conocen sin reservar puertos con carreras.
func startElectionCluster(t *testing.T, ids []int, logger *slog.Logger) *electionCluster {
	t.Helper()
	listeners := make(map[int]*net.TCPListener, len(ids))
	peers := make(map[int]string, len(ids))
	for _, id := range ids {
		ln := listenTCP(t)
		listeners[id] = ln
		peers[id] = ln.Addr().String()
	}
	cluster := &electionCluster{nodes: make(map[int]*electionNode, len(ids)), addrs: peers}
	for _, id := range ids {
		cluster.nodes[id] = startElectionNode(t, id, listeners[id], peers, logger)
	}
	return cluster
}

func startElectionNode(t *testing.T, id int, ln *net.TCPListener, peers map[int]string,
	logger *slog.Logger) *electionNode {
	t.Helper()
	e := NewElection(id, ln, peers, elTestTimeout, elTestObserver, logger)
	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- e.Run(ctx) }()
	t.Cleanup(func() { cancel() })
	return &electionNode{e: e, cancel: cancel, runErr: runErr}
}

func waitLeader(t *testing.T, e *Election, want int) {
	t.Helper()
	deadline := time.Now().Add(elTestDeadline)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for e.Leader() != want {
		if time.Now().After(deadline) {
			t.Fatalf("leader = %d, want %d", e.Leader(), want)
		}
		select {
		case <-ticker.C:
		case <-time.After(time.Until(deadline)):
		}
	}
}

func nextLeaderChange(t *testing.T, changes <-chan LeaderChange) LeaderChange {
	t.Helper()
	select {
	case lc, ok := <-changes:
		if !ok {
			t.Fatal("leader changes closed, want change")
		}
		return lc
	case <-time.After(elTestDeadline):
		t.Fatal("timed out waiting for leader change")
		return LeaderChange{}
	}
}

// expectNoLeaderChange falla si llega un cambio antes de que termine la
// ventana de silencio.
func expectNoLeaderChange(t *testing.T, changes <-chan LeaderChange, window time.Duration) {
	t.Helper()
	select {
	case lc, ok := <-changes:
		if ok {
			t.Fatalf("unexpected leader change %+v", lc)
		}
	case <-time.After(window):
	}
}

// expectNoLeaderChangeTo consume los cambios de la ventana y falla solo si
// alguno transita hacia newLeader; los demás se descartan.
func expectNoLeaderChangeTo(t *testing.T, changes <-chan LeaderChange, newLeader int, window time.Duration) {
	t.Helper()
	timer := time.NewTimer(window)
	defer timer.Stop()
	for {
		select {
		case lc, ok := <-changes:
			if !ok {
				return
			}
			if lc.NewLeader == newLeader {
				t.Fatalf("unexpected leader change towards %d: %+v", newLeader, lc)
			}
		case <-timer.C:
			return
		}
	}
}

// waitLeaderCleared espera hasta que el líder queda vacío (0).
func waitLeaderCleared(t *testing.T, e *Election) {
	t.Helper()
	deadline := time.Now().Add(elTestDeadline)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for e.Leader() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("leader = %d, want 0", e.Leader())
		}
		select {
		case <-ticker.C:
		case <-time.After(time.Until(deadline)):
		}
	}
}

// sendRawControl entrega un control arbitrario a un listener, imitando un
// mensaje de un peer cuyo proceso ya no corre (p. ej. un COORDINATOR
// duplicado en vuelo cuando el emisor murió).
func sendRawControl(t *testing.T, addr string, msg protocol.Control) {
	t.Helper()
	conn, err := net.DialTimeout("tcp4", addr, time.Second)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	defer conn.Close()
	if err := conn.SetWriteDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatalf("SetWriteDeadline: %v", err)
	}
	if err := protocol.WriteFrame(conn, protocol.EncodeControl(msg)); err != nil {
		t.Fatalf("WriteFrame: %v", err)
	}
}

func waitRunStopped(t *testing.T, n *electionNode) {
	t.Helper()
	select {
	case err := <-n.runErr:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run() = %v, want context.Canceled", err)
		}
	case <-time.After(elTestDeadline):
		t.Fatal("Run did not return after cancel")
	}
}

// drainListener descarta las conexiones que quedaron en el backlog del
// listener de un peer que todavía no arrancó.
func drainListener(t *testing.T, ln *net.TCPListener) {
	t.Helper()
	for {
		if err := ln.SetDeadline(time.Now().Add(50 * time.Millisecond)); err != nil {
			t.Fatalf("SetDeadline: %v", err)
		}
		conn, err := ln.Accept()
		if err != nil {
			break
		}
		conn.Close()
	}
	if err := ln.SetDeadline(time.Time{}); err != nil {
		t.Fatalf("clear SetDeadline: %v", err)
	}
}

func writeTruncatedFrame(t *testing.T, addr string) {
	t.Helper()
	conn, err := net.DialTimeout("tcp4", addr, time.Second)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	defer conn.Close()
	// Encabezado que promete 10 bytes de payload pero entrega solo 3.
	frame := []byte{0x00, 0x00, 0x00, 0x0A, protocol.Magic, byte(protocol.ElectionType), 0x00}
	if _, err := conn.Write(frame); err != nil {
		t.Fatalf("write truncated frame: %v", err)
	}
}

func TestThreeNodesElectHighestID(t *testing.T) {
	cluster := startElectionCluster(t, []int{1, 2, 3}, discardLogger())
	for id, node := range cluster.nodes {
		waitLeader(t, node.e, 3)
		change := nextLeaderChange(t, node.e.LeaderChanges())
		if change.OldLeader != 0 || change.NewLeader != 3 {
			t.Fatalf("node %d first change = %+v, want {0 3}", id, change)
		}
	}
}

func TestCoordinatorDownTriggersReelection(t *testing.T) {
	cluster := startElectionCluster(t, []int{1, 2, 3}, discardLogger())
	for _, node := range cluster.nodes {
		waitLeader(t, node.e, 3)
	}

	// El líder 3 cae: sus notificaciones ya no deben tener efecto.
	cluster.nodes[3].cancel()
	waitRunStopped(t, cluster.nodes[3])

	cluster.nodes[1].e.NotifyCoordinatorDown(3)
	cluster.nodes[2].e.NotifyCoordinatorDown(3)

	waitLeader(t, cluster.nodes[1].e, 2)
	waitLeader(t, cluster.nodes[2].e, 2)

	// El cambio posterior a la limpieza del líder caído recuerda al líder
	// anterior: {3 2}, no {0 2}.
	for _, id := range []int{1, 2} {
		first := nextLeaderChange(t, cluster.nodes[id].e.LeaderChanges())
		if first.OldLeader != 0 || first.NewLeader != 3 {
			t.Fatalf("node %d first change = %+v, want {0 3}", id, first)
		}
		second := nextLeaderChange(t, cluster.nodes[id].e.LeaderChanges())
		if second.OldLeader != 3 || second.NewLeader != 2 {
			t.Fatalf("node %d second change = %+v, want {3 2}", id, second)
		}
	}
}

func TestCoordinatorFromDownPeerIsRejected(t *testing.T) {
	cluster := startElectionCluster(t, []int{1, 2, 3}, discardLogger())
	for _, node := range cluster.nodes {
		waitLeader(t, node.e, 3)
		change := nextLeaderChange(t, node.e.LeaderChanges())
		if change.OldLeader != 0 || change.NewLeader != 3 {
			t.Fatalf("first change = %+v, want {0 3}", change)
		}
	}

	// 3 muere; su último COORDINATOR queda duplicado/en vuelo.
	cluster.nodes[3].cancel()
	waitRunStopped(t, cluster.nodes[3])
	stale := protocol.Control{Type: protocol.CoordinatorType, FromID: 3}

	cluster.nodes[1].e.NotifyCoordinatorDown(3)
	cluster.nodes[2].e.NotifyCoordinatorDown(3)

	// Se inyecta el COORDINATOR atrasado una vez que cada nodo ya limpió
	// al líder (leader == 0) y tiene la re-elección en curso: no debe
	// restaurar al líder caído ni cancelar la elección.
	waitLeaderCleared(t, cluster.nodes[1].e)
	waitLeaderCleared(t, cluster.nodes[2].e)
	sendRawControl(t, cluster.addrs[1], stale)
	sendRawControl(t, cluster.addrs[2], stale)

	waitLeader(t, cluster.nodes[1].e, 2)
	waitLeader(t, cluster.nodes[2].e, 2)
	// Un COORDINATOR atrasado aceptado produciría un cambio hacia 3;
	// durante la ventana solo pueden aparecer cambios legítimos previos.
	expectNoLeaderChangeTo(t, cluster.nodes[1].e.LeaderChanges(), 3, 2*elTestTimeout)
	if got := cluster.nodes[1].e.Leader(); got != 2 {
		t.Fatalf("leader = %d after stale coordinator, want 2", got)
	}

	// Tras el PeerUp, el marcador se limpia y 3 (recuperado) puede
	// anunciar COORDINATOR válidamente otra vez.
	deadline := time.Now().Add(elTestDeadline)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		cluster.nodes[1].e.NotifyPeerUp(3)
		cluster.nodes[2].e.NotifyPeerUp(3)
		sendRawControl(t, cluster.addrs[1], stale)
		sendRawControl(t, cluster.addrs[2], stale)
		if cluster.nodes[1].e.Leader() == 3 && cluster.nodes[2].e.Leader() == 3 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("coordinator from recovered peer not accepted: leaders = %d, %d",
				cluster.nodes[1].e.Leader(), cluster.nodes[2].e.Leader())
		}
		<-ticker.C
	}
}

func TestStaleOKFromDownPeerIsFenced(t *testing.T) {
	handler := &captureHandler{}
	ln2 := listenTCP(t)
	ln3 := listenTCP(t)
	peers := map[int]string{
		2: ln2.Addr().String(),
		3: ln3.Addr().String(),
	}
	node2 := startElectionNode(t, 2, ln2, peers, slog.New(handler))
	node3 := startElectionNode(t, 3, ln3, peers, slog.New(handler))
	waitLeader(t, node2.e, 3)
	waitLeader(t, node3.e, 3)

	// 3 cae; el nodo 2 queda en elección esperando OK de IDs mayores (solo
	// está 3). Un OK atrasado de 3 no debe aceptarse: el nodo 2 vence su
	// espera y se autoproclama, sin pasar a esperar un COORDINATOR de 3.
	node3.cancel()
	waitRunStopped(t, node3)
	node2.e.NotifyCoordinatorDown(3)
	waitLeaderCleared(t, node2.e)

	sendRawControl(t, peers[2], protocol.Control{Type: protocol.OKType, FromID: 3})
	waitLeader(t, node2.e, 2)
	if handler.contains("WD_ELECTION_OK_RECV") {
		t.Fatalf("stale OK from down peer was accepted; output:\n%s", handler.String())
	}
}

func TestStaleElectionFromDownPeerIsFenced(t *testing.T) {
	handler := &captureHandler{}
	cluster := startElectionCluster(t, []int{1, 2, 3}, slog.New(handler))
	for _, node := range cluster.nodes {
		waitLeader(t, node.e, 3)
	}

	// 1 cae y 2/3 lo marcan caído: 1 no es líder, así que no hay elección.
	cluster.nodes[1].cancel()
	waitRunStopped(t, cluster.nodes[1])
	cluster.nodes[2].e.NotifyCoordinatorDown(1)
	cluster.nodes[3].e.NotifyCoordinatorDown(1)

	// ELECTION atrasado de 1: no debe responder OK ni iniciar elección.
	handler.reset()
	stale := protocol.Control{Type: protocol.ElectionType, FromID: 1}
	sendRawControl(t, cluster.addrs[2], stale)
	sendRawControl(t, cluster.addrs[3], stale)
	select {
	case <-time.After(2 * elTestTimeout):
	}
	if handler.contains("WD_ELECTION_OK_SENT") {
		t.Fatalf("stale ELECTION from down peer got an OK; output:\n%s", handler.String())
	}
	for _, node := range cluster.nodes {
		if got := node.e.Leader(); got != 3 {
			t.Fatalf("leader = %d after stale ELECTION, want 3", got)
		}
	}

	// Recuperación: NotifyPeerUp limpia el marcador y 1 (revivido) vuelve
	// a recibir OK de un peer mayor.
	cluster.nodes[2].e.NotifyPeerUp(1)
	cluster.nodes[3].e.NotifyPeerUp(1)
	handler.reset()
	sendRawControl(t, cluster.addrs[3], stale)
	waitLogEvent(t, handler, "WD_ELECTION_OK_SENT")
}

func TestSimultaneousElectionsConverge(t *testing.T) {
	cluster := startElectionCluster(t, []int{1, 2, 3}, discardLogger())
	for id, node := range cluster.nodes {
		waitLeader(t, node.e, 3)
		change := nextLeaderChange(t, node.e.LeaderChanges())
		if change.OldLeader != 0 || change.NewLeader != 3 {
			t.Fatalf("node %d first change = %+v, want {0 3}", id, change)
		}
	}

	// Sin flap: nadie ve un segundo cambio de líder tras converger.
	for _, node := range cluster.nodes {
		expectNoLeaderChange(t, node.e.LeaderChanges(), 2*elTestTimeout)
	}
	for id, node := range cluster.nodes {
		if got := node.e.Leader(); got != 3 {
			t.Fatalf("node %d leader = %d after quiet window, want 3", id, got)
		}
	}
}

func TestRejoinDoesNotStealLeadership(t *testing.T) {
	// 1 y 2 arrancan con 3 caído y convergen al mayor vivo (2).
	ln1 := listenTCP(t)
	ln2 := listenTCP(t)
	ln3 := listenTCP(t)
	peers := map[int]string{
		1: ln1.Addr().String(),
		2: ln2.Addr().String(),
		3: ln3.Addr().String(),
	}
	node1 := startElectionNode(t, 1, ln1, peers, discardLogger())
	node2 := startElectionNode(t, 2, ln2, peers, discardLogger())
	waitLeader(t, node1.e, 2)
	waitLeader(t, node2.e, 2)

	// 3 reincorpora con ID mayor: entra en observador sin líder.
	drainListener(t, ln3)
	node3 := startElectionNode(t, 3, ln3, peers, discardLogger())
	if got := node3.e.Leader(); got != 0 {
		t.Fatalf("rejoined leader = %d, want 0 while observing", got)
	}

	// El líder vigente le reenvía COORDINATOR y lo acepta sin disputar.
	node2.e.NotifyPeerUp(3)
	change := nextLeaderChange(t, node3.e.LeaderChanges())
	if change.OldLeader != 0 || change.NewLeader != 2 {
		t.Fatalf("rejoined change = %+v, want {0 2}", change)
	}
	if got := node3.e.Leader(); got != 2 {
		t.Fatalf("rejoined leader = %d, want 2", got)
	}

	// Anti-flap: el ID mayor reincorporado no roba el liderazgo.
	expectNoLeaderChange(t, node3.e.LeaderChanges(), elTestObserver+elTestTimeout)
	if got := node3.e.Leader(); got != 2 {
		t.Fatalf("leadership stolen: leader = %d, want 2", got)
	}
	waitLeader(t, node1.e, 2)
	waitLeader(t, node2.e, 2)
}

func TestObserverExpiresWithoutCoordinator(t *testing.T) {
	ln := listenTCP(t)
	e := NewElection(3, ln, map[int]string{3: ln.Addr().String()},
		elTestTimeout, elTestObserver, discardLogger())
	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- e.Run(ctx) }()
	defer cancel()

	// A mitad del período de observación no hay líder ni cambios.
	quiet := time.NewTimer(elTestObserver / 2)
	<-quiet.C
	if got := e.Leader(); got != 0 {
		t.Fatalf("leader = %d before observer period expired, want 0", got)
	}
	select {
	case lc := <-e.LeaderChanges():
		t.Fatalf("leader change %+v before observer period expired", lc)
	default:
	}

	// Al vencer el período sin coordinador, se autoproclama.
	waitLeader(t, e, 3)
}

// captureHandler acumula los registros de varios nodos en un buffer seguro
// para concurrencia.
type captureHandler struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (h *captureHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *captureHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.buf.WriteString(r.Message)
	h.buf.WriteByte(' ')
	r.Attrs(func(a slog.Attr) bool {
		h.buf.WriteString(a.Key)
		h.buf.WriteByte('=')
		h.buf.WriteString(a.Value.String())
		h.buf.WriteByte(' ')
		return true
	})
	h.buf.WriteByte('\n')
	return nil
}

func (h *captureHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *captureHandler) WithGroup(string) slog.Handler      { return h }

func (h *captureHandler) contains(sub string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return strings.Contains(h.buf.String(), sub)
}

func (h *captureHandler) reset() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.buf.Reset()
}

func (h *captureHandler) String() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.buf.String()
}

func waitLogEvent(t *testing.T, h *captureHandler, event string) {
	t.Helper()
	deadline := time.NewTimer(elTestDeadline)
	defer deadline.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for !h.contains(event) {
		select {
		case <-ticker.C:
		case <-deadline.C:
			t.Fatalf("event %s never logged; output:\n%s", event, h.String())
		}
	}
}

func TestElectionLogsVocabulary(t *testing.T) {
	handler := &captureHandler{}
	// El OK_RECV es determinista solo cuando quien responde OK ya está en
	// elección: al caer el líder 3, el nodo 2 espera su propio OK cuando
	// llega el ELECTION de 1, así su OK precede a cualquier COORDINATOR
	// (en un arranque simultáneo, el primer COORDINATOR compite en carrera
	// con el OK y puede resolver la elección sin que se loguee OK_RECV).
	cluster := startElectionCluster(t, []int{1, 2, 3}, slog.New(handler))
	for _, node := range cluster.nodes {
		waitLeader(t, node.e, 3)
	}

	cluster.nodes[3].cancel()
	waitRunStopped(t, cluster.nodes[3])
	cluster.nodes[1].e.NotifyCoordinatorDown(3)
	cluster.nodes[2].e.NotifyCoordinatorDown(3)

	waitLogEvent(t, handler, "WD_REJOIN_OBSERVER")
	waitLogEvent(t, handler, "WD_ELECTION_STARTED")
	waitLogEvent(t, handler, "WD_ELECTION_OK_SENT")
	waitLogEvent(t, handler, "WD_ELECTION_OK_RECV")
	waitLogEvent(t, handler, "WD_COORDINATOR_ANNOUNCED")
	waitLeader(t, cluster.nodes[1].e, 2)
	waitLeader(t, cluster.nodes[2].e, 2)
}

func TestTruncatedTCPMessageIsIgnored(t *testing.T) {
	cluster := startElectionCluster(t, []int{1, 2, 3}, discardLogger())

	// Medio frame no impide la elección posterior.
	writeTruncatedFrame(t, cluster.addrs[3])
	writeTruncatedFrame(t, cluster.addrs[1])

	for _, node := range cluster.nodes {
		waitLeader(t, node.e, 3)
	}
}

func TestElectionStopsOnCancel(t *testing.T) {
	cluster := startElectionCluster(t, []int{1, 2}, discardLogger())
	node := cluster.nodes[1]

	node.cancel()
	waitRunStopped(t, node)

	select {
	case _, ok := <-node.e.LeaderChanges():
		if ok {
			t.Fatal("leader changes still open after Run returned")
		}
	case <-time.After(elTestDeadline):
		t.Fatal("leader changes never closed")
	}

	conn, err := net.DialTimeout("tcp4", cluster.addrs[1], 200*time.Millisecond)
	if err == nil {
		conn.Close()
		t.Fatal("listener still accepting after Run returned")
	}
}
