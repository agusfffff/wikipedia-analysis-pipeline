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
	"sync/atomic"

	"tp-wikimedia/common/state"
)

// GatewayEndpoint represents an available Gateway node.
type GatewayEndpoint struct {
	ID   string
	Host string
	Port uint32
}

// LoadBalancer implements thread-safe Round-Robin gateway selection with
// optional health probing and disk persistence of the Round-Robin counter.
type LoadBalancer struct {
	gateways    []GatewayEndpoint
	counter     uint64
	healthCheck func(GatewayEndpoint) bool
	statePath   string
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

func generateRandomID() string {
	return fmt.Sprintf("%08x", rand.Uint32())
}

// AssignGateway selects the next available Gateway via Round-Robin.
// If requestedClientID already carries a gateway prefix ("gw_1:client_1") from a
// previous assignment, the full clientID is preserved so in-flight pipeline state
// remains valid, and the balancer prefers a different healthy gateway if available.
func (b *LoadBalancer) AssignGateway(requestedClientID string) (GatewayEndpoint, string, error) {
	if len(b.gateways) == 0 {
		return GatewayEndpoint{}, "", errors.New("no gateways configured")
	}

	clientID := strings.TrimSpace(requestedClientID)
	if clientID == "" {
		clientID = generateRandomID()
	}

	prevGatewayID, _, hasPrefix := strings.Cut(clientID, ":")

	n := uint64(len(b.gateways))
	startIdx := atomic.AddUint64(&b.counter, 1) - 1
	if b.statePath != "" {
		_ = b.Flush()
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
