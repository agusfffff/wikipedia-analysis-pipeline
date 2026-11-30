package election

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"tp-wikimedia/watchdog/internal/testutil"
	"tp-wikimedia/watchdog/mesh"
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

func elTestConfig() ElectionConfig {
	return ElectionConfig{Timeout: elTestTimeout, ObserverPeriod: elTestObserver}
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

// --- State-machine harness: fake ControlSender + test-owned control channel.

// fakeNetwork conecta elecciones en memoria: cada Send entrega el mensaje en
// el canal de controles del destinatario, imitando el mesh TCP sin sockets.
type fakeNetwork struct {
	controls map[int]chan protocol.Control
}

func newFakeNetwork(ids ...int) *fakeNetwork {
	n := &fakeNetwork{controls: make(map[int]chan protocol.Control, len(ids))}
	for _, id := range ids {
		n.controls[id] = make(chan protocol.Control, 64)
	}
	return n
}

func (n *fakeNetwork) sender(fromID int) *networkSender {
	return &networkSender{net: n, fromID: fromID}
}

// deliver inyecta un control como si viniera del peer fromID, p. ej. un
// mensaje atrasado de un peer cuyo proceso ya no corre.
func (n *fakeNetwork) deliver(fromID int, msg protocol.Control) {
	n.controls[fromID] <- msg
}

type networkSender struct {
	net    *fakeNetwork
	fromID int
}

func (s *networkSender) Send(ctx context.Context, toID int, msg protocol.Control) bool {
	ch, ok := s.net.controls[toID]
	if !ok {
		return false
	}
	select {
	case ch <- msg:
		return true
	case <-ctx.Done():
		return false
	}
}

type fakeElectionNode struct {
	e        *Election
	controls chan protocol.Control
	cancel   context.CancelFunc
	runErr   chan error
}

func startFakeElection(t *testing.T, id int, peers map[int]string, net *fakeNetwork,
	logger *slog.Logger) *fakeElectionNode {
	t.Helper()
	e := NewElection(id, peers, net.sender(id), elTestConfig(), logger)
	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- e.Run(ctx, net.controls[id]) }()
	t.Cleanup(func() { cancel() })
	return &fakeElectionNode{e: e, controls: net.controls[id], cancel: cancel, runErr: runErr}
}

func waitFakeStopped(t *testing.T, n *fakeElectionNode) {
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

// --- Integration harness: real PeerMesh carrying the election traffic.

type meshElectionNode struct {
	e       *Election
	cancel  context.CancelFunc
	meshErr chan error
	elErr   chan error
}

type meshElectionCluster struct {
	nodes map[int]*meshElectionNode
	addrs map[int]string
}

// startMeshElectionCluster crea listeners 127.0.0.1:0 antes de construir el
// cluster, así las direcciones se conocen sin reservar puertos con carreras.
// Cada nodo reenvía sus eventos de conectividad a su elección, igual que el
// watchdog en producción.
func startMeshElectionCluster(t *testing.T, ids []int, logger *slog.Logger) *meshElectionCluster {
	t.Helper()
	listeners := make(map[int]net.Listener, len(ids))
	peers := make(map[int]string, len(ids))
	for _, id := range ids {
		ln := listenTCP(t)
		listeners[id] = ln
		peers[id] = ln.Addr().String()
	}
	cluster := &meshElectionCluster{nodes: make(map[int]*meshElectionNode, len(ids)), addrs: peers}
	for _, id := range ids {
		pm := mesh.NewPeerMesh(id, 1, peers, listeners[id], mesh.MeshConfig{
			ReconnectInterval: 20 * time.Millisecond,
			KeepAlive:         50 * time.Millisecond,
			HandshakeTimeout:  500 * time.Millisecond,
		}, logger)
		e := NewElection(id, peers, pm, elTestConfig(), logger)
		ctx, cancel := context.WithCancel(context.Background())
		meshErr := make(chan error, 1)
		elErr := make(chan error, 1)
		go func() { meshErr <- pm.Run(ctx) }()
		go func() { elErr <- e.Run(ctx, pm.Controls()) }()
		go func() {
			for ev := range pm.Events() {
				e.NotifyPeerEvent(ctx, ev)
			}
		}()
		cluster.nodes[id] = &meshElectionNode{e: e, cancel: cancel,
			meshErr: meshErr, elErr: elErr}
		t.Cleanup(func() { cancel() })
	}
	return cluster
}

// stop detiene el mesh y la elección de un nodo y espera que ambos vuelvan,
// imitando la caída del proceso.
func (n *meshElectionNode) stop(t *testing.T) {
	t.Helper()
	n.cancel()
	select {
	case err := <-n.meshErr:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("mesh Run() = %v, want context.Canceled", err)
		}
	case <-time.After(elTestDeadline):
		t.Fatal("mesh Run did not return after cancel")
	}
	select {
	case err := <-n.elErr:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("election Run() = %v, want context.Canceled", err)
		}
	case <-time.After(elTestDeadline):
		t.Fatal("election Run did not return after cancel")
	}
}

func TestThreeNodesElectHighestID(t *testing.T) {
	cluster := startMeshElectionCluster(t, []int{1, 2, 3}, testutil.DiscardLogger())
	for id, node := range cluster.nodes {
		waitLeader(t, node.e, 3)
		change := nextLeaderChange(t, node.e.LeaderChanges())
		if change.OldLeader != 0 || change.NewLeader != 3 {
			t.Fatalf("node %d first change = %+v, want {0 3}", id, change)
		}
	}
}

func TestCoordinatorDownTriggersReelection(t *testing.T) {
	cluster := startMeshElectionCluster(t, []int{1, 2, 3}, testutil.DiscardLogger())
	for _, node := range cluster.nodes {
		waitLeader(t, node.e, 3)
	}

	// El líder 3 cae: el mesh de 1 y 2 reporta la desconexión y la
	// re-elección corre sobre los supervivientes.
	cluster.nodes[3].stop(t)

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
	net := newFakeNetwork(1, 2, 3)
	peers := map[int]string{1: "n1", 2: "n2", 3: "n3"}
	n1 := startFakeElection(t, 1, peers, net, testutil.DiscardLogger())
	n2 := startFakeElection(t, 2, peers, net, testutil.DiscardLogger())

	// 3 coordina mientras 1 y 2 observan y lo aceptan sin disputar.
	coordinator := protocol.Control{Type: protocol.CoordinatorType, FromID: 3}
	net.deliver(1, coordinator)
	net.deliver(2, coordinator)
	for _, n := range []*fakeElectionNode{n1, n2} {
		waitLeader(t, n.e, 3)
		change := nextLeaderChange(t, n.e.LeaderChanges())
		if change.OldLeader != 0 || change.NewLeader != 3 {
			t.Fatalf("first change = %+v, want {0 3}", change)
		}
	}

	// 3 cae: sus notificaciones ya no deben tener efecto.
	event := mesh.ConnectivityEvent{Kind: mesh.ConnectivityDown, PeerID: 3, Generation: 1}
	if !n1.e.NotifyPeerEvent(context.Background(), event) {
		t.Fatal("peer event not delivered")
	}
	if !n2.e.NotifyPeerEvent(context.Background(), event) {
		t.Fatal("peer event not delivered")
	}

	waitLeader(t, n1.e, 2)
	waitLeader(t, n2.e, 2)

	// Se inyecta el COORDINATOR atrasado una vez re-electo el nuevo líder:
	// el marcador caído lo rechaza; no restaura al líder muerto ni dispara
	// una elección hacia él.
	waitLeader(t, n1.e, 2)
	waitLeader(t, n2.e, 2)
	net.deliver(1, coordinator)
	net.deliver(2, coordinator)

	// Un COORDINATOR atrasado aceptado produciría un cambio hacia 3;
	// durante la ventana solo pueden aparecer cambios legítimos previos.
	expectNoLeaderChangeTo(t, n1.e.LeaderChanges(), 3, 2*elTestTimeout)
	if got := n1.e.Leader(); got != 2 {
		t.Fatalf("leader = %d after stale coordinator, want 2", got)
	}

	// Tras el mesh.ConnectivityUp, el marcador se limpia y 3 (recuperado) puede
	// anunciar COORDINATOR válidamente otra vez.
	up := mesh.ConnectivityEvent{Kind: mesh.ConnectivityUp, PeerID: 3, Generation: 2, PrevGeneration: 1}
	if !n1.e.NotifyPeerEvent(context.Background(), up) {
		t.Fatal("peer event not delivered")
	}
	if !n2.e.NotifyPeerEvent(context.Background(), up) {
		t.Fatal("peer event not delivered")
	}
	deadline := time.Now().Add(elTestDeadline)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		net.deliver(1, coordinator)
		net.deliver(2, coordinator)
		if n1.e.Leader() == 3 && n2.e.Leader() == 3 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("coordinator from recovered peer not accepted: leaders = %d, %d",
				n1.e.Leader(), n2.e.Leader())
		}
		<-ticker.C
	}
}

func TestStaleOKFromDownPeerIsFenced(t *testing.T) {
	handler := &captureHandler{}
	net := newFakeNetwork(2, 3)
	peers := map[int]string{2: "n2", 3: "n3"}
	n2 := startFakeElection(t, 2, peers, net, slog.New(handler))

	// 3 cae antes de que venza el observador de 2.
	event := mesh.ConnectivityEvent{Kind: mesh.ConnectivityDown, PeerID: 3, Generation: 1}
	if !n2.e.NotifyPeerEvent(context.Background(), event) {
		t.Fatal("peer event not delivered")
	}

	// El nodo 2 queda en elección esperando OK de IDs mayores (solo está 3).
	// Un OK atrasado de 3 no debe aceptarse: el nodo 2 vence su espera y se
	// autoproclama, sin pasar a esperar un COORDINATOR de 3.
	waitLogEvent(t, handler, "WD_ELECTION_STARTED")
	net.deliver(3, protocol.Control{Type: protocol.OKType, FromID: 3})
	waitLeader(t, n2.e, 2)
	if handler.contains("WD_ELECTION_OK_RECV") {
		t.Fatalf("stale OK from down peer was accepted; output:\n%s", handler.String())
	}
}

func TestStaleElectionFromDownPeerIsFenced(t *testing.T) {
	handler := &captureHandler{}
	net := newFakeNetwork(1, 2, 3)
	peers := map[int]string{1: "n1", 2: "n2", 3: "n3"}
	n1 := startFakeElection(t, 1, peers, net, slog.New(handler))
	n2 := startFakeElection(t, 2, peers, net, slog.New(handler))
	n3 := startFakeElection(t, 3, peers, net, slog.New(handler))
	waitLeader(t, n1.e, 3)
	waitLeader(t, n2.e, 3)
	waitLeader(t, n3.e, 3)

	// 1 cae y 2/3 lo marcan caído: 1 no es líder, así que no hay elección.
	n1.cancel()
	waitFakeStopped(t, n1)
	event := mesh.ConnectivityEvent{Kind: mesh.ConnectivityDown, PeerID: 1, Generation: 1}
	for _, n := range []*fakeElectionNode{n2, n3} {
		if !n.e.NotifyPeerEvent(context.Background(), event) {
			t.Fatal("peer event not delivered")
		}
	}

	// ELECTION atrasado de 1: no debe responder OK ni iniciar elección.
	handler.reset()
	stale := protocol.Control{Type: protocol.ElectionType, FromID: 1}
	net.deliver(2, stale)
	net.deliver(3, stale)
	select {
	case <-time.After(2 * elTestTimeout):
	}
	if handler.contains("WD_ELECTION_OK_SENT") {
		t.Fatalf("stale ELECTION from down peer got an OK; output:\n%s", handler.String())
	}
	for _, n := range []*fakeElectionNode{n2, n3} {
		if got := n.e.Leader(); got != 3 {
			t.Fatalf("leader = %d after stale ELECTION, want 3", got)
		}
	}

	// Recuperación: mesh.ConnectivityUp limpia el marcador y 1 (revivido) vuelve
	// a recibir OK de un peer mayor.
	up := mesh.ConnectivityEvent{Kind: mesh.ConnectivityUp, PeerID: 1, Generation: 2, PrevGeneration: 1}
	for _, n := range []*fakeElectionNode{n2, n3} {
		if !n.e.NotifyPeerEvent(context.Background(), up) {
			t.Fatal("peer event not delivered")
		}
	}
	handler.reset()
	net.deliver(3, stale)
	waitLogEvent(t, handler, "WD_ELECTION_OK_SENT")
}

// TestElectionPeerUpClearsFencing asserts that a recovered peer can
// announce/coordinate again once the connectivity-up event cleared the
// fencing marker set by its connectivity-down.
func TestElectionPeerUpClearsFencing(t *testing.T) {
	net := newFakeNetwork(1, 2, 3)
	peers := map[int]string{1: "n1", 2: "n2", 3: "n3"}
	n1 := startFakeElection(t, 1, peers, net, testutil.DiscardLogger())
	n2 := startFakeElection(t, 2, peers, net, testutil.DiscardLogger())

	// 3 coordina primero; luego cae y los supervivientes re-eligen a 2.
	coordinator := protocol.Control{Type: protocol.CoordinatorType, FromID: 3}
	net.deliver(1, coordinator)
	net.deliver(2, coordinator)
	for _, n := range []*fakeElectionNode{n1, n2} {
		waitLeader(t, n.e, 3)
		change := nextLeaderChange(t, n.e.LeaderChanges())
		if change.OldLeader != 0 || change.NewLeader != 3 {
			t.Fatalf("first change = %+v, want {0 3}", change)
		}
	}

	down := mesh.ConnectivityEvent{Kind: mesh.ConnectivityDown, PeerID: 3, Generation: 1}
	if !n1.e.NotifyPeerEvent(context.Background(), down) {
		t.Fatal("peer event not delivered")
	}
	if !n2.e.NotifyPeerEvent(context.Background(), down) {
		t.Fatal("peer event not delivered")
	}
	waitLeader(t, n1.e, 2)
	waitLeader(t, n2.e, 2)

	// Mientras el marcador está activo, 3 no puede volver a coordinar.
	net.deliver(1, coordinator)
	net.deliver(2, coordinator)
	expectNoLeaderChangeTo(t, n1.e.LeaderChanges(), 3, 2*elTestTimeout)
	if got := n1.e.Leader(); got != 2 {
		t.Fatalf("leader = %d while fenced, want 2", got)
	}

	// mesh.ConnectivityUp limpia el marcador: 3 recuperado coordina otra vez.
	up := mesh.ConnectivityEvent{Kind: mesh.ConnectivityUp, PeerID: 3, Generation: 2, PrevGeneration: 1}
	if !n1.e.NotifyPeerEvent(context.Background(), up) {
		t.Fatal("peer event not delivered")
	}
	if !n2.e.NotifyPeerEvent(context.Background(), up) {
		t.Fatal("peer event not delivered")
	}
	net.deliver(1, coordinator)
	net.deliver(2, coordinator)
	waitLeader(t, n1.e, 3)
	waitLeader(t, n2.e, 3)
}

func TestSimultaneousElectionsConverge(t *testing.T) {
	cluster := startMeshElectionCluster(t, []int{1, 2, 3}, testutil.DiscardLogger())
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
	net := newFakeNetwork(1, 2, 3)
	peers := map[int]string{1: "n1", 2: "n2", 3: "n3"}
	n1 := startFakeElection(t, 1, peers, net, testutil.DiscardLogger())
	n2 := startFakeElection(t, 2, peers, net, testutil.DiscardLogger())
	waitLeader(t, n1.e, 2)
	waitLeader(t, n2.e, 2)

	// 3 reincorpora con ID mayor: entra en observador sin líder y acepta al
	// coordinador vigente sin disputar.
	n3 := startFakeElection(t, 3, peers, net, testutil.DiscardLogger())
	if got := n3.e.Leader(); got != 0 {
		t.Fatalf("rejoined leader = %d, want 0 while observing", got)
	}

	// El líder vigente reenvía COORDINATOR y 3 lo acepta durante su período
	// de observación.
	up := mesh.ConnectivityEvent{Kind: mesh.ConnectivityUp, PeerID: 3, Generation: 2, PrevGeneration: 1}
	if !n2.e.NotifyPeerEvent(context.Background(), up) {
		t.Fatal("peer event not delivered")
	}
	change := nextLeaderChange(t, n3.e.LeaderChanges())
	if change.OldLeader != 0 || change.NewLeader != 2 {
		t.Fatalf("rejoined change = %+v, want {0 2}", change)
	}
	if got := n3.e.Leader(); got != 2 {
		t.Fatalf("rejoined leader = %d, want 2", got)
	}

	// Anti-flap: el ID mayor reincorporado no roba el liderazgo.
	expectNoLeaderChange(t, n3.e.LeaderChanges(), elTestObserver+elTestTimeout)
	if got := n3.e.Leader(); got != 2 {
		t.Fatalf("leadership stolen: leader = %d, want 2", got)
	}
	waitLeader(t, n1.e, 2)
	waitLeader(t, n2.e, 2)
}

// TestStaleElectionAfterRejoinDoesNotReelect verifica que un ELECTION
// atrasado de un peer menor (enviado mientras el destino estaba caído y
// entregado tarde) no dispare una elección en un nodo ya asentado con un
// coordinador conocido: el nodo reincorporado reanuncia al coordinador
// vigente en vez de autoproclamarse.
func TestStaleElectionAfterRejoinDoesNotReelect(t *testing.T) {
	net := newFakeNetwork(1, 2, 3)
	peers := map[int]string{1: "n1", 2: "n2", 3: "n3"}
	n1 := startFakeElection(t, 1, peers, net, testutil.DiscardLogger())
	n2 := startFakeElection(t, 2, peers, net, testutil.DiscardLogger())
	waitLeader(t, n1.e, 2)
	waitLeader(t, n2.e, 2)

	// 3 reincorpora y acepta al coordinador vigente durante su observación.
	n3 := startFakeElection(t, 3, peers, net, testutil.DiscardLogger())
	up := mesh.ConnectivityEvent{Kind: mesh.ConnectivityUp, PeerID: 3, Generation: 2, PrevGeneration: 1}
	if !n2.e.NotifyPeerEvent(context.Background(), up) {
		t.Fatal("peer event not delivered")
	}
	change := nextLeaderChange(t, n3.e.LeaderChanges())
	if change.OldLeader != 0 || change.NewLeader != 2 {
		t.Fatalf("rejoined change = %+v, want {0 2}", change)
	}
	waitLeader(t, n3.e, 2)

	// ELECTION atrasado de 1: quedó en vuelo cuando 3 estaba caído.
	net.controls[3] <- protocol.Control{Type: protocol.ElectionType, FromID: 1}

	// 3 ya tiene coordinador conocido: no se autoproclama ni transita a 3.
	expectNoLeaderChange(t, n3.e.LeaderChanges(), 2*elTestTimeout)
	if got := n3.e.Leader(); got != 2 {
		t.Fatalf("leadership stolen by stale ELECTION: leader = %d, want 2", got)
	}
	waitLeader(t, n1.e, 2)
	waitLeader(t, n2.e, 2)
}

func TestObserverExpiresWithoutCoordinator(t *testing.T) {
	net := newFakeNetwork(3)
	e := NewElection(3, map[int]string{3: "n3"}, net.sender(3), elTestConfig(), testutil.DiscardLogger())
	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- e.Run(ctx, net.controls[3]) }()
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
	cluster := startMeshElectionCluster(t, []int{1, 2, 3}, slog.New(handler))
	for _, node := range cluster.nodes {
		waitLeader(t, node.e, 3)
	}

	cluster.nodes[3].stop(t)

	waitLogEvent(t, handler, "WD_REJOIN_OBSERVER")
	waitLogEvent(t, handler, "WD_ELECTION_STARTED")
	waitLogEvent(t, handler, "WD_ELECTION_OK_SENT")
	waitLogEvent(t, handler, "WD_ELECTION_OK_RECV")
	waitLogEvent(t, handler, "WD_COORDINATOR_ANNOUNCED")
	waitLeader(t, cluster.nodes[1].e, 2)
	waitLeader(t, cluster.nodes[2].e, 2)
}

func TestElectionStopsOnCancel(t *testing.T) {
	net := newFakeNetwork(1, 2)
	peers := map[int]string{1: "n1", 2: "n2"}
	node := startFakeElection(t, 1, peers, net, testutil.DiscardLogger())

	node.cancel()
	waitFakeStopped(t, node)

	select {
	case _, ok := <-node.e.LeaderChanges():
		if ok {
			t.Fatal("leader changes still open after Run returned")
		}
	case <-time.After(elTestDeadline):
		t.Fatal("leader changes never closed")
	}

	// Tras el cierre, un evento de peer ya no se entrega.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	event := mesh.ConnectivityEvent{Kind: mesh.ConnectivityDown, PeerID: 2, Generation: 1}
	if node.e.NotifyPeerEvent(ctx, event) {
		t.Fatal("peer event delivered after Run returned")
	}
}

func TestZeroObserverPeriodStartsImmediatelyWithoutPanic(t *testing.T) {
	net := newFakeNetwork(1, 2)
	peers := map[int]string{1: "n1", 2: "n2"}
	cfg := ElectionConfig{Timeout: elTestTimeout, ObserverPeriod: 0}
	e := NewElection(2, peers, net.sender(2), cfg, testutil.DiscardLogger())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runErr := make(chan error, 1)
	go func() { runErr <- e.Run(ctx, net.controls[2]) }()

	waitLeader(t, e, 2)
	change := nextLeaderChange(t, e.LeaderChanges())
	if change != (LeaderChange{OldLeader: 0, NewLeader: 2}) {
		t.Fatalf("leader change = %+v, want {0 2}", change)
	}
	cancel()
	<-runErr
}

func TestLowerCoordinatorReannouncesLeaderWithoutStealing(t *testing.T) {
	net := newFakeNetwork(1, 2, 3)
	peers := map[int]string{1: "n1", 2: "n2", 3: "n3"}
	n3 := startFakeElection(t, 3, peers, net, testutil.DiscardLogger())

	// Node 3 rejoins and accepts node 2 as leader during observer mode.
	net.deliver(3, protocol.Control{Type: protocol.CoordinatorType, FromID: 2})
	waitLeader(t, n3.e, 2)
	nextLeaderChange(t, n3.e.LeaderChanges())

	// A stale COORDINATOR from lower node 1 must NOT cause node 3 to steal
	// leadership from 2; node 3 re-announces 2 to node 1 instead.
	net.deliver(3, protocol.Control{Type: protocol.CoordinatorType, FromID: 1})

	select {
	case msg := <-net.controls[1]:
		if msg != (protocol.Control{Type: protocol.CoordinatorType, FromID: 2}) {
			t.Fatalf("node 1 got %+v, want COORDINATOR(2)", msg)
		}
	case <-time.After(elTestDeadline):
		t.Fatal("node 1 did not receive re-announced COORDINATOR(2)")
	}
	if got := n3.e.Leader(); got != 2 {
		t.Fatalf("node 3 leader = %d, want 2 (must not steal leadership)", got)
	}
}

// TestStaleLeaderChallengedByElection verifica que un coordinador aprendido
// de segunda mano y nunca re-confirmado dentro de la ventana de confirmación
// es desafiado: ante un ELECTION de un peer menor, el nodo lanza elección en
// vez de re-anunciar al coordinador. Re-anunciarlo para siempre sería un
// livlock permanente una vez que el coordinador muere.
func TestStaleLeaderChallengedByElection(t *testing.T) {
	net := newFakeNetwork(1, 2, 3)
	peers := map[int]string{1: "n1", 2: "n2", 3: "n3"}
	n2 := startFakeElection(t, 2, peers, net, testutil.DiscardLogger())

	// Node 2 learns coordinator 3 second-hand during observer mode.
	net.deliver(2, protocol.Control{Type: protocol.CoordinatorType, FromID: 3})
	waitLeader(t, n2.e, 3)

	// Without a fresh confirmation from 3, the coordinator goes stale.
	time.Sleep(elTestTimeout + 100*time.Millisecond)

	net.deliver(2, protocol.Control{Type: protocol.ElectionType, FromID: 1})

	// Node 2 answers OK to the lower candidate, then challenges the stale
	// coordinator by starting an election: ELECTION to its only higher
	// peer, 3.
	select {
	case msg := <-net.controls[1]:
		if msg != (protocol.Control{Type: protocol.OKType, FromID: 2}) {
			t.Fatalf("node 1 got %+v, want OK(2)", msg)
		}
	case <-time.After(elTestDeadline):
		t.Fatal("node 1 did not receive OK(2)")
	}
	select {
	case msg := <-net.controls[3]:
		if msg != (protocol.Control{Type: protocol.ElectionType, FromID: 2}) {
			t.Fatalf("node 3 got %+v, want ELECTION(2)", msg)
		}
	case <-time.After(elTestDeadline):
		t.Fatal("node 3 did not receive challenge ELECTION(2)")
	}

	// No COORDINATOR(3) re-announce to node 1.
	time.Sleep(100 * time.Millisecond)
	if got := len(net.controls[1]); got != 0 {
		t.Fatalf("node 1 received %d extra messages, want none (no COORDINATOR re-announce)", got)
	}
}

// TestStaleLeaderChallengedByLowerCoordinator verifica que un COORDINATOR de
// un peer menor desplaza al coordinador vigente cuando éste se volvió stale
// (sin confirmación fresca dentro de la ventana), en vez de responder con un
// re-anuncio que perpetuaría al coordinador muerto.
func TestStaleLeaderChallengedByLowerCoordinator(t *testing.T) {
	net := newFakeNetwork(1, 2, 3)
	peers := map[int]string{1: "n1", 2: "n2", 3: "n3"}
	n2 := startFakeElection(t, 2, peers, net, testutil.DiscardLogger())

	net.deliver(2, protocol.Control{Type: protocol.CoordinatorType, FromID: 3})
	waitLeader(t, n2.e, 3)

	time.Sleep(elTestTimeout + 100*time.Millisecond)

	net.deliver(2, protocol.Control{Type: protocol.CoordinatorType, FromID: 1})
	waitLeader(t, n2.e, 1)
}

// TestLiveLeaderReannouncesSelfPastConfirmationWindow verifica que un líder
// vivo no se desafía a sí mismo por haber expirado su propia ventana de
// confirmación: un nodo no necesita confirmación externa de su propia
// vivacidad. Ante un ELECTION de un peer menor, re-anuncia su COORDINATOR
// sin transitar por leader 0 (que emitiría un LeaderChange{self,self} y
// re-iniciaría el término del watchdog).
func TestLiveLeaderReannouncesSelfPastConfirmationWindow(t *testing.T) {
	net := newFakeNetwork(1, 2, 3)
	peers := map[int]string{1: "n1", 2: "n2", 3: "n3"}
	n3 := startFakeElection(t, 3, peers, net, testutil.DiscardLogger())

	// Node 3 is the highest ID: when its observer period expires it becomes
	// leader with no higher peer to consult.
	waitLeader(t, n3.e, 3)
	change := nextLeaderChange(t, n3.e.LeaderChanges())
	if change != (LeaderChange{OldLeader: 0, NewLeader: 3}) {
		t.Fatalf("leader change = %+v, want {0 3}", change)
	}

	// Drain the startup COORDINATOR(3) broadcast to peers 1 and 2.
	for _, id := range []int{1, 2} {
		select {
		case msg := <-net.controls[id]:
			if msg != (protocol.Control{Type: protocol.CoordinatorType, FromID: 3}) {
				t.Fatalf("node %d got %+v, want COORDINATOR(3)", id, msg)
			}
		case <-time.After(elTestDeadline):
			t.Fatalf("node %d did not receive startup COORDINATOR(3)", id)
		}
	}

	// The leader's own confirmation expires: nothing sends it a COORDINATOR.
	time.Sleep(elTestTimeout + 100*time.Millisecond)

	net.deliver(3, protocol.Control{Type: protocol.ElectionType, FromID: 1})

	// It answers OK and calmly re-announces itself as coordinator.
	select {
	case msg := <-net.controls[1]:
		if msg != (protocol.Control{Type: protocol.OKType, FromID: 3}) {
			t.Fatalf("node 1 got %+v, want OK(3)", msg)
		}
	case <-time.After(elTestDeadline):
		t.Fatal("node 1 did not receive OK(3)")
	}
	select {
	case msg := <-net.controls[1]:
		if msg != (protocol.Control{Type: protocol.CoordinatorType, FromID: 3}) {
			t.Fatalf("node 1 got %+v, want COORDINATOR(3)", msg)
		}
	case <-time.After(elTestDeadline):
		t.Fatal("node 1 did not receive re-announced COORDINATOR(3)")
	}

	// No {self,self} leader change: the standing leader is untouched.
	expectNoLeaderChange(t, n3.e.LeaderChanges(), 2*elTestTimeout)
	if got := n3.e.Leader(); got != 3 {
		t.Fatalf("leader = %d, want 3 (live leader must not challenge itself)", got)
	}
}

// TestLiveLeaderKeepsLeadershipAgainstLowerCoordinatorPastConfirmationWindow
// verifica que un COORDINATOR de un peer menor no desplaza a un líder vivo
// propio aunque su ventana de confirmación haya expirado: el líder re-anuncia
// su COORDINATOR y conserva el liderazgo (invariante bully: el mayor ID vivo
// no cede ante uno menor).
func TestLiveLeaderKeepsLeadershipAgainstLowerCoordinatorPastConfirmationWindow(t *testing.T) {
	net := newFakeNetwork(1, 2, 3)
	peers := map[int]string{1: "n1", 2: "n2", 3: "n3"}
	n3 := startFakeElection(t, 3, peers, net, testutil.DiscardLogger())

	waitLeader(t, n3.e, 3)
	change := nextLeaderChange(t, n3.e.LeaderChanges())
	if change != (LeaderChange{OldLeader: 0, NewLeader: 3}) {
		t.Fatalf("leader change = %+v, want {0 3}", change)
	}

	// Drain the startup COORDINATOR(3) broadcast to peers 1 and 2.
	for _, id := range []int{1, 2} {
		select {
		case msg := <-net.controls[id]:
			if msg != (protocol.Control{Type: protocol.CoordinatorType, FromID: 3}) {
				t.Fatalf("node %d got %+v, want COORDINATOR(3)", id, msg)
			}
		case <-time.After(elTestDeadline):
			t.Fatalf("node %d did not receive startup COORDINATOR(3)", id)
		}
	}

	time.Sleep(elTestTimeout + 100*time.Millisecond)

	net.deliver(3, protocol.Control{Type: protocol.CoordinatorType, FromID: 1})

	select {
	case msg := <-net.controls[1]:
		if msg != (protocol.Control{Type: protocol.CoordinatorType, FromID: 3}) {
			t.Fatalf("node 1 got %+v, want COORDINATOR(3)", msg)
		}
	case <-time.After(elTestDeadline):
		t.Fatal("node 1 did not receive re-announced COORDINATOR(3)")
	}
	expectNoLeaderChange(t, n3.e.LeaderChanges(), 2*elTestTimeout)
	if got := n3.e.Leader(); got != 3 {
		t.Fatalf("leader = %d, want 3 (live leader must not yield to a lower ID)", got)
	}
}

func TestElectionRunClosesLeaderChangesOnInvalidConfig(t *testing.T) {
	// Timeout 0 fails validate; Run must return an error and still close
	// its outbound channels.
	e := NewElection(1, map[int]string{1: "n1", 2: "n2"}, nil,
		ElectionConfig{Timeout: 0}, testutil.DiscardLogger())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := e.Run(ctx, make(chan protocol.Control)); err == nil {
		t.Fatal("Run() = nil, want config validation error")
	}

	select {
	case _, ok := <-e.LeaderChanges():
		if ok {
			t.Fatal("leader changes channel still open after Run returned")
		}
	case <-time.After(elTestDeadline):
		t.Fatal("leader changes channel never closed after Run returned")
	}
}
