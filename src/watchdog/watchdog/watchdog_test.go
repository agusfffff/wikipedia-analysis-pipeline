package watchdog

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"tp-wikimedia/common/ready"
)

// syncBuffer makes bytes.Buffer safe for concurrent slog output.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func redirectReady(t *testing.T) {
	t.Helper()
	ready.Path = t.TempDir() + "/ready"
}

// openDualSocket reserves a port for both TCP control and UDP heartbeat,
// since peers are reached at the same host:port over both protocols.
func openDualSocket(t *testing.T) (net.Listener, *net.UDPConn, string) {
	t.Helper()
	return openDualSocketOnPort(t, 0)
}

func openDualSocketOnPort(t *testing.T, wantPort int) (net.Listener, *net.UDPConn, string) {
	t.Helper()
	for attempt := 0; attempt < 50; attempt++ {
		tcp, err := net.Listen("tcp4", fmt.Sprintf("127.0.0.1:%d", wantPort))
		if err != nil {
			t.Fatalf("listen tcp: %v", err)
		}
		port := tcp.Addr().(*net.TCPAddr).Port
		udp, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: port})
		if err != nil {
			tcp.Close()
			if wantPort != 0 {
				t.Fatalf("listen udp on port %d: %v", port, err)
			}
			continue
		}
		return tcp, udp, fmt.Sprintf("127.0.0.1:%d", port)
	}
	t.Fatal("could not reserve a dual-protocol port")
	return nil, nil, ""
}

type watchdogHandle struct {
	wd       *Watchdog
	addr     string
	cancel   context.CancelFunc
	done     <-chan error
	stopOnce sync.Once
}

// stop cancels the watchdog and waits for run to return exactly once, so
// both the test body and the cleanup can call it safely.
func (h *watchdogHandle) stop() error {
	var err error
	h.stopOnce.Do(func() {
		h.cancel()
		err = <-h.done
	})
	return err
}

// startCluster reserves one dual socket per id, builds the shared peer map
// and launches one watchdog per id through the internal run helper.
func startCluster(t *testing.T, ids []int, generation uint64, logger *slog.Logger) map[int]*watchdogHandle {
	t.Helper()
	type socket struct {
		tcp net.Listener
		udp *net.UDPConn
	}
	sockets := make(map[int]socket, len(ids))
	addrs := make(map[int]string, len(ids))
	for _, id := range ids {
		tcp, udp, addr := openDualSocket(t)
		sockets[id] = socket{tcp: tcp, udp: udp}
		addrs[id] = addr
	}

	handles := make(map[int]*watchdogHandle, len(ids))
	for _, id := range ids {
		peers := make(map[int]string, len(addrs))
		for peerID, addr := range addrs {
			peers[peerID] = addr
		}
		cfg := Config{
			ID:                   id,
			Peers:                peers,
			HeartbeatInterval:    60 * time.Millisecond,
			HeartbeatTimeout:     60 * time.Millisecond,
			MissedPings:          2,
			ElectionTimeout:      800 * time.Millisecond,
			RejoinObserverPeriod: 150 * time.Millisecond,
			ControlPort:          sockets[id].tcp.Addr().(*net.TCPAddr).Port,
			HeartbeatPort:        sockets[id].udp.LocalAddr().(*net.UDPAddr).Port,
		}
		wd := New(cfg, generation, logger)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func(tcp net.Listener, udp *net.UDPConn) {
			done <- wd.run(ctx, tcp, udp)
		}(sockets[id].tcp, sockets[id].udp)
		handles[id] = &watchdogHandle{wd: wd, addr: addrs[id], cancel: cancel, done: done}
		t.Cleanup(func() {
			_ = handles[id].stop()
		})
	}
	return handles
}

func waitForLeader(t *testing.T, wd *Watchdog, want int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if wd.Leader() == want {
			return
		}
		timer := time.NewTimer(10 * time.Millisecond)
		<-timer.C
	}
	t.Fatalf("leader did not converge to %d, current leader is %d", want, wd.Leader())
}

func waitFor(t *testing.T, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		timer := time.NewTimer(10 * time.Millisecond)
		<-timer.C
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestConsumeEventsClassifiesFatalErrors(t *testing.T) {
	redirectReady(t)
	wd := New(Config{ID: 1}, 1, slog.New(slog.NewTextHandler(&syncBuffer{}, nil)))

	t.Run("component error while parent alive is fatal", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		boom := errors.New("listener exploded")
		errs := make(chan error, 2)
		errs <- boom
		events := make(chan PeerEvent)
		changes := make(chan LeaderChange)
		close(events)
		close(changes)

		runErr, fatal := wd.consumeEvents(ctx, cancel, events, changes, nil, map[int]string{}, errs, 1)

		if !fatal {
			t.Fatalf("expected fatal classification, runErr=%v", runErr)
		}
		if !errors.Is(runErr, boom) {
			t.Fatalf("expected component error %v, got %v", boom, runErr)
		}
	})

	t.Run("context error after parent cancel is graceful", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		errs := make(chan error, 2)
		errs <- context.Canceled
		events := make(chan PeerEvent)
		changes := make(chan LeaderChange)
		close(events)
		close(changes)

		runErr, fatal := wd.consumeEvents(ctx, cancel, events, changes, nil, map[int]string{}, errs, 1)

		if fatal {
			t.Fatalf("expected graceful classification, runErr=%v", runErr)
		}
		if !errors.Is(runErr, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", runErr)
		}
	})
}

func TestWatchdogElectsAndReelectsOverRealNetwork(t *testing.T) {
	redirectReady(t)
	logger := slog.New(slog.NewTextHandler(&syncBuffer{}, nil))

	handles := startCluster(t, []int{1, 2, 3}, 1, logger)

	waitForLeader(t, handles[1].wd, 3)
	waitForLeader(t, handles[2].wd, 3)
	waitForLeader(t, handles[3].wd, 3)

	if err := handles[3].stop(); err != nil {
		t.Fatalf("watchdog 3 did not stop cleanly: %v", err)
	}

	waitForLeader(t, handles[1].wd, 2)
	waitForLeader(t, handles[2].wd, 2)
}

func TestWatchdogRejoinObservesCurrentLeader(t *testing.T) {
	redirectReady(t)
	logger := slog.New(slog.NewTextHandler(&syncBuffer{}, nil))

	handles := startCluster(t, []int{1, 2, 3}, 1, logger)
	waitForLeader(t, handles[1].wd, 3)

	if err := handles[3].stop(); err != nil {
		t.Fatalf("watchdog 3 did not stop cleanly: %v", err)
	}
	waitForLeader(t, handles[1].wd, 2)
	waitForLeader(t, handles[2].wd, 2)

	// Restart 3 with a fresh generation on its old address. Peers 1 and 2
	// must report it up and the standing leader 2 re-announces itself, so
	// the rejoined node accepts leader 2 instead of electing itself.
	port, err := strconv.Atoi(strings.Split(handles[3].addr, ":")[1])
	if err != nil {
		t.Fatalf("parse port from %q: %v", handles[3].addr, err)
	}
	tcp, udp, _ := openDualSocketOnPort(t, port)

	peers := make(map[int]string)
	for id, handle := range handles {
		peers[id] = handle.addr
	}
	cfg := Config{
		ID:                   3,
		Peers:                peers,
		HeartbeatInterval:    60 * time.Millisecond,
		HeartbeatTimeout:     60 * time.Millisecond,
		MissedPings:          2,
		ElectionTimeout:      800 * time.Millisecond,
		RejoinObserverPeriod: 150 * time.Millisecond,
		ControlPort:          port,
		HeartbeatPort:        port,
	}
	wd := New(cfg, 2, logger)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- wd.run(ctx, tcp, udp)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	waitForLeader(t, wd, 2)
	if leader := handles[1].wd.Leader(); leader != 2 {
		t.Fatalf("watchdog 1 leader changed after rejoin: %d", leader)
	}
}

func TestWatchdogLogsEvents(t *testing.T) {
	redirectReady(t)
	logs := &syncBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, nil))

	startCluster(t, []int{1}, 1, logger)

	waitFor(t, "event logs", func() bool {
		out := logs.String()
		return strings.Contains(out, "WD_STARTED") &&
			strings.Contains(out, "WD_COORDINATOR_ANNOUNCED") &&
			strings.Contains(out, "WD_LEADER_CHANGED")
	})
}

func TestWatchdogReadyOnlyAfterListeners(t *testing.T) {
	redirectReady(t)
	logger := slog.New(slog.NewTextHandler(&syncBuffer{}, nil))

	occupied, _, _ := openDualSocket(t)
	defer occupied.Close()
	occupiedPort := occupied.Addr().(*net.TCPAddr).Port

	cfg := Config{
		ID:                   1,
		Peers:                map[int]string{1: fmt.Sprintf("127.0.0.1:%d", occupiedPort)},
		HeartbeatInterval:    60 * time.Millisecond,
		HeartbeatTimeout:     60 * time.Millisecond,
		MissedPings:          2,
		ElectionTimeout:      800 * time.Millisecond,
		RejoinObserverPeriod: 150 * time.Millisecond,
		ControlPort:          occupiedPort,
		HeartbeatPort:        occupiedPort,
	}
	wd := New(cfg, 1, logger)
	if err := wd.Run(context.Background()); err == nil {
		t.Fatal("Run succeeded with an occupied control port")
	}
	if _, err := os.Stat(ready.Path); !os.IsNotExist(err) {
		t.Fatalf("ready file exists after failed Run: %v", err)
	}

	tcp, udp, freeAddr := openDualSocket(t)
	tcp.Close()
	udp.Close()
	freePort, err := strconv.Atoi(strings.Split(freeAddr, ":")[1])
	if err != nil {
		t.Fatalf("parse port from %q: %v", freeAddr, err)
	}
	cfg.Peers = map[int]string{1: freeAddr}
	cfg.ControlPort = freePort
	cfg.HeartbeatPort = freePort
	wd = New(cfg, 1, logger)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- wd.Run(ctx)
	}()

	waitFor(t, "ready file", func() bool {
		_, err := os.Stat(ready.Path)
		return err == nil
	})

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run did not stop cleanly: %v", err)
	}
	waitFor(t, "ready file removal", func() bool {
		_, err := os.Stat(ready.Path)
		return os.IsNotExist(err)
	})
}
