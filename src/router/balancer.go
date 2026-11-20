package main

import (
	"errors"
	"fmt"
	"log"
	"math/rand"
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"tp-wikimedia/common/messageprotocol/external"
	"tp-wikimedia/common/state"
)

// GatewayEndpoint represents an available Gateway node.
type GatewayEndpoint struct {
	ID   string
	Host string
	Port uint32
}

// ProbeSession represents an open transactional load probe to a Gateway.
// The Gateway holds its probe lock until Commit or Release is called (or timeout).
type ProbeSession struct {
	Endpoint       GatewayEndpoint
	GatewayIndex   uint64
	RemainingBytes uint64
	ActiveClients  uint32
	Commit         func(clientID string, estimatedBytes uint64) error
	Release        func()
}

// ProbeFunc opens a transactional load probe to the given Gateway endpoint.
type ProbeFunc func(GatewayEndpoint) (*ProbeSession, error)

// DialGatewayProbe opens a TCP probe transaction against a live Gateway endpoint.
func DialGatewayProbe(ep GatewayEndpoint) (*ProbeSession, error) {
	addr := net.JoinHostPort(ep.Host, strconv.FormatUint(uint64(ep.Port), 10))
	conn, err := net.DialTimeout("tcp", addr, 500*time.Millisecond)
	if err != nil {
		return nil, err
	}
	_ = conn.SetDeadline(time.Now().Add(500 * time.Millisecond))

	if err := external.WriteRouterStatusProbe(conn); err != nil {
		_ = conn.Close()
		return nil, err
	}

	msgType, err := external.ReadMsgType(conn)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	if msgType != external.MsgRouterStatusResponse {
		_ = conn.Close()
		return nil, fmt.Errorf("unexpected probe response type %v from %s", msgType, ep.ID)
	}

	remBytes, activeClients, err := external.ReadRouterStatusResponse(conn)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}

	var closeOnce sync.Once
	return &ProbeSession{
		Endpoint:       ep,
		RemainingBytes: remBytes,
		ActiveClients:  activeClients,
		Commit: func(clientID string, estimatedBytes uint64) error {
			var commitErr error
			closeOnce.Do(func() {
				defer conn.Close()
				if err := external.WriteRouterProbeDecision(conn, true, clientID, estimatedBytes); err != nil {
					commitErr = err
					return
				}
				ackType, err := external.ReadMsgType(conn)
				if err != nil {
					commitErr = err
					return
				}
				if ackType != external.MsgAck {
					commitErr = fmt.Errorf("expected MsgAck on probe commit, got %v", ackType)
				}
			})
			return commitErr
		},
		Release: func() {
			closeOnce.Do(func() {
				_ = external.WriteRouterProbeDecision(conn, false, "", 0)
				_ = conn.Close()
			})
		},
	}, nil
}

// LoadBalancer implements thread-safe gateway selection supporting transactional
// Least-Work-Remaining load balancing with Round-Robin tie-breaking and disk persistence.
type LoadBalancer struct {
	gateways    []GatewayEndpoint
	counter     uint64
	replicaID   int
	healthCheck func(GatewayEndpoint) bool
	probeFunc   ProbeFunc
	statePath   string
	assignMu    sync.Mutex
}

// ParseGatewayList parses a comma-separated list of gateway addresses (e.g., "gateway_1:8001,gateway_2:8002").
func ParseGatewayList(rawList string) ([]GatewayEndpoint, error) {
	parts := strings.Split(rawList, ",")
	var endpoints []GatewayEndpoint

	for i, part := range parts {
		trimmed := strings.TrimSpace(part)
		if trimmed == "" {
			continue
		}

		host := trimmed
		port := uint32(8000)

		if strings.Contains(trimmed, ":") {
			h, pStr, err := net.SplitHostPort(trimmed)
			if err != nil {
				return nil, fmt.Errorf("invalid gateway address %q: %w", trimmed, err)
			}
			host = h
			p, err := strconv.ParseUint(pStr, 10, 32)
			if err != nil {
				return nil, fmt.Errorf("invalid port in gateway address %q: %w", trimmed, err)
			}
			port = uint32(p)
		}

		id := host
		if id == "" || id == "localhost" || id == "127.0.0.1" {
			id = fmt.Sprintf("gw_%d", i+1)
		}

		endpoints = append(endpoints, GatewayEndpoint{
			ID:   id,
			Host: host,
			Port: port,
		})
	}

	if len(endpoints) == 0 {
		return nil, errors.New("no valid gateway endpoints found in configuration")
	}

	return endpoints, nil
}

// NewLoadBalancer creates a new LoadBalancer instance.
func NewLoadBalancer(gateways []GatewayEndpoint) (*LoadBalancer, error) {
	if len(gateways) == 0 {
		return nil, errors.New("gateways list cannot be empty")
	}
	return &LoadBalancer{gateways: gateways}, nil
}

// SetReplicaID configures this Router instance's replica ID so multiple Routers
// generate disjoint client IDs and offset their initial Round-Robin tie-breaker.
func (b *LoadBalancer) SetReplicaID(id int) {
	if id <= 0 {
		id = 1
	}
	b.replicaID = id
	if b.statePath == "" {
		atomic.StoreUint64(&b.counter, uint64(id-1))
	}
}

// EnablePersistence loads any previously saved Round-Robin counter from dir
// and configures the balancer to persist counter updates to disk.
func (b *LoadBalancer) EnablePersistence(dir string) error {
	path := filepath.Join(dir, "state_router_counter.bin")
	val, ok, err := state.Load(path, func(r *state.Reader) uint64 {
		return r.ReadUint64()
	})
	if err != nil {
		return err
	}
	b.statePath = path
	if ok {
		atomic.StoreUint64(&b.counter, val)
		log.Printf("[Router] Recovered Round-Robin counter from disk: %d", val)
	}
	return nil
}

// Flush persists the current Round-Robin counter to disk if persistence is enabled.
func (b *LoadBalancer) Flush() error {
	if b.statePath == "" {
		return nil
	}
	val := atomic.LoadUint64(&b.counter)
	return state.SaveAtomic(b.statePath, val, func(w *state.Writer, v uint64) {
		w.WriteUint64(v)
	})
}

// SetHealthCheck configures an optional probe used to skip unreachable gateways.
func (b *LoadBalancer) SetHealthCheck(fn func(GatewayEndpoint) bool) {
	b.healthCheck = fn
}

// SetLoadProbe configures the transactional load probe used to query and reserve
// capacity on Gateways based on remaining work in bytes.
func (b *LoadBalancer) SetLoadProbe(fn ProbeFunc) {
	b.probeFunc = fn
}

func (b *LoadBalancer) generateRandomID() string {
	if b.replicaID > 0 {
		return fmt.Sprintf("r%d-%08x", b.replicaID, rand.Uint32())
	}
	return fmt.Sprintf("%08x", rand.Uint32())
}

// AssignGateway selects a Gateway for requestedClientID with 0 estimated bytes.
func (b *LoadBalancer) AssignGateway(requestedClientID string) (GatewayEndpoint, string, error) {
	return b.AssignGatewayWithLoad(requestedClientID, 0)
}

// AssignGatewayWithLoad selects the optimal healthy Gateway for requestedClientID.
// When SetLoadProbe is configured, it opens transactional probes to all Gateways in
// canonical order, selects the Gateway with the lowest remaining bytes (breaking ties
// by active client count and Round-Robin order), commits the client's estimatedBytes
// reservation on the winner, and releases the remaining Gateways.
func (b *LoadBalancer) AssignGatewayWithLoad(requestedClientID string, estimatedBytes uint64) (GatewayEndpoint, string, error) {
	if len(b.gateways) == 0 {
		return GatewayEndpoint{}, "", errors.New("no gateways configured")
	}

	b.assignMu.Lock()
	defer b.assignMu.Unlock()

	clientID := strings.TrimSpace(requestedClientID)
	if clientID == "" {
		clientID = b.generateRandomID()
	}

	prevGatewayID, _, hasPrefix := strings.Cut(clientID, ":")

	n := uint64(len(b.gateways))
	startIdx := atomic.AddUint64(&b.counter, 1) - 1
	if b.statePath != "" {
		_ = b.Flush()
	}

	if b.probeFunc != nil {
		if selected, assignedID, ok := b.assignViaTransactionalProbe(clientID, prevGatewayID, hasPrefix, estimatedBytes, startIdx, n); ok {
			return selected, assignedID, nil
		}
	}

	var selected GatewayEndpoint
	found := false

	// First pass: if the client is failing over from prevGatewayID, prefer a
	// different gateway that passes the health check.
	if hasPrefix && len(b.gateways) > 1 {
		for i := uint64(0); i < n; i++ {
			cand := b.gateways[(startIdx+i)%n]
			if cand.ID == prevGatewayID {
				continue
			}
			if b.healthCheck == nil || b.healthCheck(cand) {
				selected = cand
				found = true
				break
			}
		}
	}

	// Second pass: pick the first healthy gateway in Round-Robin order.
	if !found && b.healthCheck != nil {
		for i := uint64(0); i < n; i++ {
			cand := b.gateways[(startIdx+i)%n]
			if b.healthCheck(cand) {
				selected = cand
				found = true
				break
			}
		}
	}

	// Fallback if no health check is set or all gateways are temporarily unreachable.
	if !found {
		selected = b.gateways[startIdx%n]
	}

	assignedClientID := clientID
	if !hasPrefix {
		assignedClientID = fmt.Sprintf("%s:%s", selected.ID, clientID)
	}
	return selected, assignedClientID, nil
}

func (b *LoadBalancer) assignViaTransactionalProbe(
	clientID string,
	prevGatewayID string,
	hasPrefix bool,
	estimatedBytes uint64,
	startIdx uint64,
	n uint64,
) (GatewayEndpoint, string, bool) {
	// Probe all gateways in canonical index order (0..n-1) so concurrent Routers
	// acquire Gateway probe locks in the exact same sequence and never deadlock.
	probes := make([]*ProbeSession, 0, len(b.gateways))
	defer func() {
		for _, p := range probes {
			if p.Release != nil {
				p.Release()
			}
		}
	}()

	for idx, ep := range b.gateways {
		ps, err := b.probeFunc(ep)
		if err != nil || ps == nil {
			continue
		}
		ps.GatewayIndex = uint64(idx)
		probes = append(probes, ps)
	}
	if len(probes) == 0 {
		return GatewayEndpoint{}, "", false
	}

	candidates := probes
	if hasPrefix && len(probes) > 1 {
		filtered := make([]*ProbeSession, 0, len(probes))
		for _, p := range probes {
			if p.Endpoint.ID != prevGatewayID {
				filtered = append(filtered, p)
			}
		}
		if len(filtered) > 0 {
			candidates = filtered
		}
	}

	best := candidates[0]
	for _, cand := range candidates[1:] {
		if isBetterProbeCandidate(cand, best, startIdx, n) {
			best = cand
		}
	}

	assignedClientID := clientID
	if !hasPrefix {
		assignedClientID = fmt.Sprintf("%s:%s", best.Endpoint.ID, clientID)
	}

	if best.Commit != nil {
		if err := best.Commit(assignedClientID, estimatedBytes); err != nil {
			log.Printf("[Router] Probe commit to %s failed (%v); releasing", best.Endpoint.ID, err)
			return GatewayEndpoint{}, "", false
		}
	}
	// Mark winner's Release as nil so the defer only releases non-winners.
	best.Release = nil
	return best.Endpoint, assignedClientID, true
}

func isBetterProbeCandidate(cand, best *ProbeSession, startIdx, n uint64) bool {
	if cand.RemainingBytes != best.RemainingBytes {
		return cand.RemainingBytes < best.RemainingBytes
	}
	if cand.ActiveClients != best.ActiveClients {
		return cand.ActiveClients < best.ActiveClients
	}
	candDist := (cand.GatewayIndex + n - (startIdx % n)) % n
	bestDist := (best.GatewayIndex + n - (startIdx % n)) % n
	return candDist < bestDist
}
