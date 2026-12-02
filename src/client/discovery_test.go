package main

import (
	"context"
	"net"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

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

func TestDiscoverGatewayWithContext_RetriesUntilRouterRecovers(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Failed to start mock router: %v", err)
	}
	defer listener.Close()

	_, portStr, _ := net.SplitHostPort(listener.Addr().String())
	routerPort, _ := strconv.Atoi(portStr)

	var attempts int32
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			n := atomic.AddInt32(&attempts, 1)
			if n < 3 {
				// Simulate router crashing mid-handshake on the first 2 attempts
				_ = conn.Close()
				continue
			}
			_, _ = external.ReadMsgType(conn)
			reqClientID, _ := external.ReadRouterRequestGateway(conn)
			_ = external.WriteRouterResponseGateway(conn, "gateway_2", 8002, "gw2:"+reqClientID)
			_ = conn.Close()
			return
		}
	}()

	cfg := Config{
		RouterHost:       "127.0.0.1",
		RouterPort:       routerPort,
		RouterMaxRetries: 5,
		RouterRetryDelay: 15 * time.Millisecond,
		ClientID:         "retry-client",
	}

	info, err := DiscoverGatewayWithContext(context.Background(), cfg)
	if err != nil {
		t.Fatalf("DiscoverGatewayWithContext failed after retries: %v", err)
	}
	if info.Host != "gateway_2" || info.Port != 8002 || info.ClientID != "gw2:retry-client" {
		t.Fatalf("Unexpected GatewayInfo after retry: %+v", info)
	}
	if atomic.LoadInt32(&attempts) < 3 {
		t.Fatalf("Expected at least 3 attempts, got %d", attempts)
	}
}

func TestDiscoverGatewayWithContext_MultiRouterFailoverAndEstimatedBytes(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Failed to start mock router 2: %v", err)
	}
	defer listener.Close()

	var receivedEstBytes uint64
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = external.ReadMsgType(conn)
		reqID, est, _ := external.ReadRouterRequestGatewayWithLoad(conn)
		atomic.StoreUint64(&receivedEstBytes, est)
		_ = external.WriteRouterResponseGateway(conn, "gateway_1", 8001, "gw1:"+reqID)
	}()

	// Router 1 (127.0.0.1:1) is dead, Router 2 (listener.Addr()) is alive
	cfg := Config{
		RouterHost:       "127.0.0.1:1," + listener.Addr().String(),
		RouterMaxRetries: 1,
		ClientID:         "multi-router-client",
		EstimatedBytes:   42000,
	}

	info, err := DiscoverGatewayWithContext(context.Background(), cfg)
	if err != nil {
		t.Fatalf("DiscoverGatewayWithContext across multiple routers failed: %v", err)
	}
	if info.ClientID != "gw1:multi-router-client" {
		t.Fatalf("unexpected ClientID %q", info.ClientID)
	}
	if got := atomic.LoadUint64(&receivedEstBytes); got != 42000 {
		t.Fatalf("router received EstimatedBytes=%d, want 42000", got)
	}
}

func TestGatewayAddrsHandlesExplicitPorts(t *testing.T) {
	addrs := gatewayAddrs(&GatewayInfo{
		Host: "gateway_1:8001, gateway_2 , gateway_3:8003",
		Port: 8000,
	})
	want := map[string]bool{
		"gateway_1:8001": true,
		"gateway_2:8000": true,
		"gateway_3:8003": true,
	}
	if len(addrs) != len(want) {
		t.Fatalf("got %v, want %d addresses", addrs, len(want))
	}
	for _, a := range addrs {
		if !want[a] {
			t.Fatalf("unexpected gateway addr %q in %v", a, addrs)
		}
	}
}

