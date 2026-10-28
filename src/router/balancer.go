package main

import (
	"errors"
	"fmt"
	"math/rand"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
)

// GatewayEndpoint represents an available Gateway node.
type GatewayEndpoint struct {
	ID   string
	Host string
	Port uint32
}

// LoadBalancer implements thread-safe Round-Robin gateway selection.
type LoadBalancer struct {
	gateways []GatewayEndpoint
	counter  uint64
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

func generateRandomID() string {
	return fmt.Sprintf("%08x", rand.Uint32())
}

// AssignGateway selects the next Gateway via Round-Robin and prefixes the client ID.
func (b *LoadBalancer) AssignGateway(requestedClientID string) (GatewayEndpoint, string, error) {
	if len(b.gateways) == 0 {
		return GatewayEndpoint{}, "", errors.New("no gateways configured")
	}

	clientID := strings.TrimSpace(requestedClientID)
	if clientID == "" {
		clientID = generateRandomID()
	}

	idx := atomic.AddUint64(&b.counter, 1) - 1
	selected := b.gateways[idx%uint64(len(b.gateways))]

	assignedClientID := fmt.Sprintf("%s:%s", selected.ID, clientID)
	return selected, assignedClientID, nil
}
