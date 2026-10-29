package main

import (
	"errors"
	"fmt"
	"net"
	"time"

	"tp-wikimedia/common/messageprotocol/external"
)

// GatewayInfo contains the connection parameters for the assigned Gateway.
type GatewayInfo struct {
	Host     string
	Port     int
	ClientID string
}

// DiscoverGateway contacts the Router service to obtain an assigned Gateway endpoint
// and assigned clientID. If RouterHost is not configured, it falls back to the direct
// GatewayHost/GatewayPort configuration.
func DiscoverGateway(cfg Config) (*GatewayInfo, error) {
	if cfg.RouterHost == "" {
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

	routerAddr := fmt.Sprintf("%s:%d", cfg.RouterHost, cfg.RouterPort)
	conn, err := net.DialTimeout("tcp", routerAddr, 5*time.Second)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to router at %s: %w", routerAddr, err)
	}
	defer conn.Close()

	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

	// 1. Send gateway assignment request
	if err := external.WriteRouterRequestGateway(conn, cfg.ClientID); err != nil {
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

