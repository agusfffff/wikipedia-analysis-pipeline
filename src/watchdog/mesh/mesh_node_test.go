package mesh

import (
	"context"
	"log/slog"
	"net"
	"testing"
)

type meshNode struct {
	m      *PeerMesh
	cancel context.CancelFunc
	runErr chan error
}

func startMesh(t *testing.T, id int, generation uint64, peers map[int]string,
	ln net.Listener, logger *slog.Logger) *meshNode {
	t.Helper()
	m := NewPeerMesh(id, generation, peers, ln, meshTestConfig(), logger)
	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- m.Run(ctx) }()
	t.Cleanup(func() { cancel() })
	return &meshNode{m: m, cancel: cancel, runErr: runErr}
}

func meshListeners(t *testing.T, ids []int) map[int]net.Listener {
	t.Helper()
	lns := make(map[int]net.Listener, len(ids))
	for _, id := range ids {
		lns[id] = listenTCP(t)
	}
	return lns
}

func meshAddrs(lns map[int]net.Listener) map[int]string {
	peers := make(map[int]string, len(lns))
	for id, ln := range lns {
		peers[id] = ln.Addr().String()
	}
	return peers
}
