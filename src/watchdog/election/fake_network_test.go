package election

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"tp-wikimedia/watchdog/protocol"
)

// fakeNetwork wires elections in memory: every Send delivers the message on
// the destination's control channel, mimicking the TCP mesh without sockets.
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

// deliver injects a control as if it came from peer fromID, e.g. a late
// message from a peer whose process is already gone.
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
