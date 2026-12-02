package testutils

import (
	"context"
	"log/slog"
	"net"
	"testing"

	"tp-wikimedia/watchdog/mesh"
)

type MeshNode struct {
	M      *mesh.PeerMesh
	Cancel context.CancelFunc
	RunErr chan error
}

func StartMesh(t *testing.T, id int, generation uint64, peers map[int]string,
	ln net.Listener, logger *slog.Logger) *MeshNode {
	t.Helper()
	m := mesh.NewPeerMesh(id, generation, peers, ln, MeshTestConfig(), logger)
	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- m.Run(ctx) }()
	t.Cleanup(func() { cancel() })
	return &MeshNode{M: m, Cancel: cancel, RunErr: runErr}
}

func MeshListeners(t *testing.T, ids []int) map[int]net.Listener {
	t.Helper()
	lns := make(map[int]net.Listener, len(ids))
	for _, id := range ids {
		lns[id] = ListenTCP(t)
	}
	return lns
}

func MeshAddrs(lns map[int]net.Listener) map[int]string {
	peers := make(map[int]string, len(lns))
	for id, ln := range lns {
		peers[id] = ln.Addr().String()
	}
	return peers
}
