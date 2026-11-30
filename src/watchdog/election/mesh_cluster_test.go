package election

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"testing"
	"time"

	"tp-wikimedia/watchdog/mesh"
)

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

// startMeshElectionCluster binds 127.0.0.1:0 listeners before building the
// cluster, so addresses are known without reserving ports racily. Every node
// forwards its connectivity events into its election, like the production
// watchdog.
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

// stop stops a node's mesh and election and waits for both to return,
// mimicking a process crash.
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
