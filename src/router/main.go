package main

import (
	"errors"
	"io"
	"log"
	"net"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"tp-wikimedia/common/messageprotocol/external"
	"tp-wikimedia/common/progress"
	"tp-wikimedia/common/ready"
	"tp-wikimedia/common/state"
)

func getEnvOrDefault(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}

func handleClient(conn net.Conn, lb *LoadBalancer) {
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))

	msgType, err := external.ReadMsgType(conn)
	if err != nil {
		if !errors.Is(err, io.EOF) {
			log.Printf("[Router] Error reading message type from %s: %v", conn.RemoteAddr(), err)
		}
		return
	}

	if msgType != external.MsgRouterRequestGateway {
		log.Printf("[Router] Unexpected message type from %s: expected %v, got %v",
			conn.RemoteAddr(), external.MsgRouterRequestGateway, msgType)
		return
	}

	requestedClientID, estimatedBytes, err := external.ReadRouterRequestGatewayWithLoad(conn)
	if err != nil {
		log.Printf("[Router] Error reading gateway request from %s: %v", conn.RemoteAddr(), err)
		return
	}
	progress.Enter()

	endpoint, assignedClientID, err := lb.AssignGatewayWithLoad(requestedClientID, estimatedBytes)
	if err != nil {
		progress.Leave()
		log.Printf("[Router] Failed to assign gateway for %s: %v", conn.RemoteAddr(), err)
		return
	}

	err = external.WriteRouterResponseGateway(conn, endpoint.Host, endpoint.Port, assignedClientID)
	if err != nil {
		progress.Leave()
		log.Printf("[Router] Failed to write gateway response to %s: %v", conn.RemoteAddr(), err)
		return
	}
	progress.Complete()

	log.Printf("[Router] Assigned client %s (estBytes=%d, from %s) -> Gateway %s:%d",
		assignedClientID, estimatedBytes, conn.RemoteAddr(), endpoint.Host, endpoint.Port)
}

func main() {
	progressServer, err := progress.StartFromEnv()
	if err != nil {
		log.Fatalf("[Router] Failed to start progress server: %v", err)
	}
	defer progressServer.Close()

	replicaID, err := strconv.Atoi(getEnvOrDefault("REPLICA_ID", "1"))
	if err != nil || replicaID <= 0 {
		replicaID = 1
	}
	port := getEnvOrDefault("ROUTER_PORT", "8000")
	gatewayHosts := getEnvOrDefault("GATEWAY_HOSTS", "gateway_1:8001,gateway_2:8002")

	endpoints, err := ParseGatewayList(gatewayHosts)
	if err != nil {
		log.Fatalf("[Router %d] Fatal configuration error: %v", replicaID, err)
	}

	lb, err := NewLoadBalancer(endpoints)
	if err != nil {
		log.Fatalf("[Router %d] Fatal load balancer initialization: %v", replicaID, err)
	}
	lb.SetReplicaID(replicaID)
	if err := lb.EnablePersistence(state.ResolveDir("router", replicaID)); err != nil {
		log.Printf("[Router %d] Warning: failed to initialize state persistence: %v", replicaID, err)
	}
	defer func() {
		if err := lb.Flush(); err != nil {
			log.Printf("[Router %d] Warning: failed to flush state on shutdown: %v", replicaID, err)
		}
	}()
	lb.SetLoadProbe(DialGatewayProbe)
	lb.SetHealthCheck(func(ep GatewayEndpoint) bool {
		conn, err := net.DialTimeout("tcp", net.JoinHostPort(ep.Host, strconv.FormatUint(uint64(ep.Port), 10)), 500*time.Millisecond)
		if err != nil {
			return false
		}
		_ = conn.Close()
		return true
	})

	addr := ":" + port
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatalf("[Router %d] Failed to listen on %s: %v", replicaID, addr, err)
	}
	defer listener.Close()
	ready.Mark()

	log.Printf("[Router %d] Signaling Server listening on TCP port %s with %d gateways configured (%s)",
		replicaID, port, len(endpoints), gatewayHosts)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	var wg sync.WaitGroup
	shutdownCh := make(chan struct{})

	go func() {
		<-sigCh
		log.Printf("[Router %d] Shutdown signal received. Closing listener...", replicaID)
		close(shutdownCh)
		_ = listener.Close()
	}()

	for {
		conn, err := listener.Accept()
		if err != nil {
			select {
			case <-shutdownCh:
				log.Printf("[Router %d] Listener stopped. Waiting for active handshakes...", replicaID)
				wg.Wait()
				log.Printf("[Router %d] Clean shutdown complete.", replicaID)
				return
			default:
				log.Printf("[Router %d] Accept error: %v", replicaID, err)
				continue
			}
		}

		wg.Add(1)
		go func(c net.Conn) {
			defer wg.Done()
			handleClient(c, lb)
		}(conn)
	}
}
