package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"strings"
	"time"

	"tp-wikimedia/common/messageprotocol/external"
)

// GatewayInfo contains the connection parameters for the assigned Gateway.
type GatewayInfo struct {
	Host     string
	Port     int
	ClientID string
}

// gatewayAddrs expands a gateway host list ("gw1,gw2" with GATEWAY_HOSTS) into
// dial addresses, in a per-process random order so clients spread across the
// gateways instead of hammering the first one.
func gatewayAddrs(info *GatewayInfo) []string {
	hosts := strings.Split(info.Host, ",")
	rand.Shuffle(len(hosts), func(i, j int) { hosts[i], hosts[j] = hosts[j], hosts[i] })
	addrs := make([]string, 0, len(hosts))
	for _, host := range hosts {
		host = strings.TrimSpace(host)
		if host == "" {
			continue
		}
		if strings.Contains(host, ":") {
			addrs = append(addrs, host)
		} else {
			addrs = append(addrs, fmt.Sprintf("%s:%d", host, info.Port))
		}
	}
	return addrs
}

// dialAnyGateway tries every host:port address in order and returns the first
// connection a gateway accepts. When all of them refuse, it returns the last
// error seen.
func dialAnyGateway(ctx context.Context, addrs []string) (net.Conn, error) {
	var dialer net.Dialer
	var lastErr error
	for _, addr := range addrs {
		conn, err := dialer.DialContext(ctx, "tcp", addr)
		if err == nil {
			return conn, nil
		}
		lastErr = err
	}
	return nil, lastErr
}

const (
	defaultRouterMaxRetries = 30
	defaultRouterRetryDelay = 2 * time.Second
)

// DiscoverGateway contacts the Router service (single attempt unless RouterMaxRetries > 1)
// to obtain an assigned Gateway endpoint and assigned clientID.
func DiscoverGateway(cfg Config) (*GatewayInfo, error) {
	if cfg.RouterMaxRetries <= 0 {
		cfg.RouterMaxRetries = 1
	}
	return DiscoverGatewayWithContext(context.Background(), cfg)
}

// routerAddrs expands a comma-separated RouterHost list ("router_1:8000,router_2:8000" or
// "router_1,router_2" with RouterPort) into dial addresses in random order so clients
// spread requests across all Router replicas and fail over without a Single Point of Failure.
func routerAddrs(cfg Config) []string {
	parts := strings.Split(cfg.RouterHost, ",")
	addrs := make([]string, 0, len(parts))
	for _, p := range parts {
		host := strings.TrimSpace(p)
		if host == "" {
			continue
		}
		if strings.Contains(host, ":") {
			addrs = append(addrs, host)
		} else {
			addrs = append(addrs, fmt.Sprintf("%s:%d", host, cfg.RouterPort))
		}
	}
	if len(addrs) > 1 {
		rand.Shuffle(len(addrs), func(i, j int) { addrs[i], addrs[j] = addrs[j], addrs[i] })
	}
	return addrs
}

// DiscoverGatewayWithContext contacts the Router service(s) with retries and backoff
// so the client survives temporary Router outages or fails over across Router replicas.
// If RouterHost is not configured, it falls back to direct GatewayHost/GatewayPort.
func DiscoverGatewayWithContext(ctx context.Context, cfg Config) (*GatewayInfo, error) {
	if strings.TrimSpace(cfg.RouterHost) == "" {
		clientID := cfg.ClientID
		if clientID == "" {
			clientID = fmt.Sprintf("client-%d", time.Now().UnixNano())
		}
		return &GatewayInfo{
			Host:     cfg.GatewayHost,
			Port:     cfg.GatewayPort,
			ClientID: clientID,
		}, nil
	}

	maxRetries := cfg.RouterMaxRetries
	if maxRetries <= 0 {
		maxRetries = defaultRouterMaxRetries
	}
	retryDelay := cfg.RouterRetryDelay
	if retryDelay <= 0 {
		retryDelay = defaultRouterRetryDelay
	}

	addrs := routerAddrs(cfg)
	var lastErr error
	for attempt := 1; attempt <= maxRetries; attempt++ {
		for _, routerAddr := range addrs {
			info, err := discoverGatewayOnce(ctx, routerAddr, cfg.ClientID, cfg.EstimatedBytes)
			if err == nil {
				return info, nil
			}
			lastErr = err
		}
		if attempt >= maxRetries {
			break
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("router discovery canceled: %w", ctx.Err())
		case <-time.After(retryDelay):
		}
	}
	return nil, lastErr
}

func discoverGatewayOnce(ctx context.Context, routerAddr string, requestedClientID string, estimatedBytes uint64) (*GatewayInfo, error) {
	dialer := net.Dialer{Timeout: 5 * time.Second}
	conn, err := dialer.DialContext(ctx, "tcp", routerAddr)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to router at %s: %w", routerAddr, err)
	}
	defer conn.Close()

	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

	// 1. Send gateway assignment request with estimated dataset bytes
	if err := external.WriteRouterRequestGateway(conn, requestedClientID, estimatedBytes); err != nil {
		return nil, fmt.Errorf("failed to send gateway request to router: %w", err)
	}

	// 2. Read response message type
	msgType, err := external.ReadMsgType(conn)
	if err != nil {
		return nil, fmt.Errorf("failed to read message type from router: %w", err)
	}
	if msgType != external.MsgRouterResponseGateway {
		return nil, fmt.Errorf("unexpected message type from router: %v", msgType)
	}

	// 3. Read assigned gateway details
	host, port, assignedClientID, err := external.ReadRouterResponseGateway(conn)
	if err != nil {
		return nil, fmt.Errorf("failed to read gateway response from router: %w", err)
	}

	if host == "" || port == 0 {
		return nil, errors.New("router returned empty gateway address")
	}

	return &GatewayInfo{
		Host:     host,
		Port:     int(port),
		ClientID: assignedClientID,
	}, nil
}
