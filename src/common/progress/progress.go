// Package progress exposes a UDP liveness server that answers watchdog node
// pings with the node's identity and processed-record count.
package progress

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"tp-wikimedia/watchdog/protocol"
)

// DefaultPort is the watchdog UDP pong port used when WD_PONG_PORT is unset.
const DefaultPort = 9100

var processed atomic.Uint64
var inFlight atomic.Int64

// Processed returns the number of records processed since startup.
func Processed() uint64 {
	return processed.Load()
}

// Enter records a message that started processing: the in-flight gauge
// rises until the message Completes or Leaves.
func Enter() {
	inFlight.Add(1)
}

// Complete records a message that finished processing: the in-flight gauge
// drops and the processed counter advances.
func Complete() {
	inFlight.Add(-1)
	processed.Add(1)
}

// Leave records a message that exited without completing (e.g. it was
// nacked back to the queue): the in-flight gauge drops without counting
// as processed.
func Leave() {
	inFlight.Add(-1)
}

// InFlight returns the number of messages currently being processed.
func InFlight() uint64 {
	n := inFlight.Load()
	if n < 0 {
		return 0
	}
	return uint64(n)
}

// Server answers UDP node pings with the node's identity and progress.
type Server struct {
	conn       *net.UDPConn
	bound      *net.UDPAddr
	nodeID     string
	generation uint64
	done       chan struct{}
	closeOnce  sync.Once
	wg         sync.WaitGroup
}

// Start binds a UDP listener on the given port (0 picks a free one) and
// serves node pings until Close. Startup failures are reported before any
// goroutine starts.
func Start(nodeID string, port int) (*Server, error) {
	if nodeID == "" {
		return nil, fmt.Errorf("progress: empty node id")
	}
	conn, err := net.ListenUDP("udp", &net.UDPAddr{Port: port})
	if err != nil {
		return nil, fmt.Errorf("progress: bind udp port %d: %w", port, err)
	}
	s := &Server{
		conn:       conn,
		bound:      conn.LocalAddr().(*net.UDPAddr),
		nodeID:     nodeID,
		generation: uint64(time.Now().UnixNano()),
		done:       make(chan struct{}),
	}
	s.wg.Add(1)
	go s.receive()
	return s, nil
}

// StartFromEnv starts a Server from WD_NODE_ID (required) and WD_PONG_PORT
// (default DefaultPort).
func StartFromEnv() (*Server, error) {
	nodeID := os.Getenv("WD_NODE_ID")
	if nodeID == "" {
		return nil, fmt.Errorf("progress: WD_NODE_ID is required")
	}
	port := DefaultPort
	if raw := os.Getenv("WD_PONG_PORT"); raw != "" {
		p, err := strconv.Atoi(raw)
		if err != nil || p < 0 || p > 65535 {
			return nil, fmt.Errorf("progress: invalid WD_PONG_PORT %q", raw)
		}
		port = p
	}
	return Start(nodeID, port)
}

func (s *Server) receive() {
	defer s.wg.Done()
	buf := make([]byte, protocol.MaxDatagramSize)
	for {
		n, src, err := s.conn.ReadFromUDP(buf)
		if err != nil {
			select {
			case <-s.done:
				return
			default:
				continue
			}
		}
		ping, err := protocol.DecodeNodePing(buf[:n])
		if err != nil {
			continue
		}
		pong := protocol.NodePong{
			Seq:            ping.Seq,
			NodeID:         s.nodeID,
			ProcessedCount: Processed(),
			InFlight:       InFlight(),
			Generation:     s.generation,
			Timestamp:      time.Now().UnixNano(),
		}
		s.conn.WriteToUDP(protocol.EncodeNodePong(pong), src)
	}
}

// Close unblocks the receiver, waits for it to exit and is idempotent.
func (s *Server) Close() error {
	var err error
	s.closeOnce.Do(func() {
		close(s.done)
		err = s.conn.Close()
		s.wg.Wait()
	})
	return err
}
