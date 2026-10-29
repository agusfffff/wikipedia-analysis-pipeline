package main

import (
	"net"
	"strconv"
	"testing"

	"tp-wikimedia/common/messageprotocol/external"
)

func TestDiscoverGateway_Success(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Failed to start mock router: %v", err)
	}
	defer listener.Close()

	_, portStr, err := net.SplitHostPort(listener.Addr().String())
	if err != nil {
		t.Fatalf("Failed to parse listener port: %v", err)
	}
	routerPort, _ := strconv.Atoi(portStr)

	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()

		msgType, err := external.ReadMsgType(conn)
		if err != nil || msgType != external.MsgRouterRequestGateway {
			return
		}

		reqClientID, err := external.ReadRouterRequestGateway(conn)
		if err != nil {
			return
		}

		assignedID := "gw2:" + reqClientID
		_ = external.WriteRouterResponseGateway(conn, "gateway_2", 8002, assignedID)
	}()

	cfg := Config{
		RouterHost: "127.0.0.1",
		RouterPort: routerPort,
		ClientID:   "test-client",
	}

	info, err := DiscoverGateway(cfg)
	if err != nil {
		t.Fatalf("DiscoverGateway failed: %v", err)
	}

	if info.Host != "gateway_2" || info.Port != 8002 || info.ClientID != "gw2:test-client" {
		t.Errorf("Unexpected GatewayInfo: %+v", info)
	}
}

func TestDiscoverGateway_Fallback(t *testing.T) {
	cfg := Config{
		RouterHost:  "", // Router disabled
		GatewayHost: "direct-gateway",
		GatewayPort: 9000,
		ClientID:    "direct-client",
	}

	info, err := DiscoverGateway(cfg)
	if err != nil {
		t.Fatalf("DiscoverGateway fallback failed: %v", err)
	}

	if info.Host != "direct-gateway" || info.Port != 9000 || info.ClientID != "direct-client" {
		t.Errorf("Unexpected fallback GatewayInfo: %+v", info)
	}
}

func TestDiscoverGateway_ConnectionError(t *testing.T) {
	cfg := Config{
		RouterHost: "127.0.0.1",
		RouterPort: 1, // Port unlikely to be open
		ClientID:   "test-client",
	}

	_, err := DiscoverGateway(cfg)
	if err == nil {
		t.Fatal("Expected error connecting to closed port, got nil")
	}
}

