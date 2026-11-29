package main

import (
	"io"
	"net"
	"sync"
	"testing"

	"tp-wikimedia/common/messageprotocol/external"
	"tp-wikimedia/common/progress"
)

func TestParseGatewayList(t *testing.T) {
	raw := "gateway_1:8001, gateway_2:8002 , gateway_3"
	endpoints, err := ParseGatewayList(raw)
	if err != nil {
		t.Fatalf("ParseGatewayList failed: %v", err)
	}

	if len(endpoints) != 3 {
		t.Fatalf("Expected 3 endpoints, got %d", len(endpoints))
	}

	if endpoints[0].Host != "gateway_1" || endpoints[0].Port != 8001 {
		t.Errorf("Unexpected endpoint 0: %+v", endpoints[0])
	}
	if endpoints[1].Host != "gateway_2" || endpoints[1].Port != 8002 {
		t.Errorf("Unexpected endpoint 1: %+v", endpoints[1])
	}
	if endpoints[2].Host != "gateway_3" || endpoints[2].Port != 8000 {
		t.Errorf("Unexpected endpoint 2 (default port): %+v", endpoints[2])
	}
}

func TestLoadBalancer_RoundRobin(t *testing.T) {
	gateways := []GatewayEndpoint{
		{ID: "gw1", Host: "10.0.0.1", Port: 8001},
		{ID: "gw2", Host: "10.0.0.2", Port: 8002},
	}

	lb, err := NewLoadBalancer(gateways)
	if err != nil {
		t.Fatalf("NewLoadBalancer failed: %v", err)
	}

	gw1, cid1, err := lb.AssignGateway("client-A")
	if err != nil || gw1.ID != "gw1" || cid1 != "gw1:client-A" {
		t.Fatalf("Unexpected assignment 1: got (%s, %s, %v)", gw1.ID, cid1, err)
	}

	gw2, cid2, err := lb.AssignGateway("client-B")
	if err != nil || gw2.ID != "gw2" || cid2 != "gw2:client-B" {
		t.Fatalf("Unexpected assignment 2: got (%s, %s, %v)", gw2.ID, cid2, err)
	}

	gw3, cid3, err := lb.AssignGateway("client-C")
	if err != nil || gw3.ID != "gw1" || cid3 != "gw1:client-C" {
		t.Fatalf("Unexpected assignment 3 (wrap-around): got (%s, %s, %v)", gw3.ID, cid3, err)
	}
}

func TestLoadBalancer_AutoGenerateClientID(t *testing.T) {
	gateways := []GatewayEndpoint{
		{ID: "gw1", Host: "10.0.0.1", Port: 8001},
	}
	lb, _ := NewLoadBalancer(gateways)

	gw, cid, err := lb.AssignGateway("")
	if err != nil || gw.ID != "gw1" {
		t.Fatalf("AssignGateway failed: %v", err)
	}
	if len(cid) <= len("gw1:") {
		t.Fatalf("Expected auto-generated client ID with prefix, got %q", cid)
	}
}

func TestLoadBalancer_SkipsUnhealthyGatewayAndPreservesPrefixedID(t *testing.T) {
	gateways := []GatewayEndpoint{
		{ID: "gw1", Host: "10.0.0.1", Port: 8001},
		{ID: "gw2", Host: "10.0.0.2", Port: 8002},
	}
	lb, _ := NewLoadBalancer(gateways)
	// Simulate gw1 being down and gw2 being healthy
	lb.SetHealthCheck(func(ep GatewayEndpoint) bool {
		return ep.ID == "gw2"
	})

	// Initial assignment should skip gw1 and pick gw2
	gw, cid, err := lb.AssignGateway("client-1")
	if err != nil || gw.ID != "gw2" || cid != "gw2:client-1" {
		t.Fatalf("Expected healthy gw2 and gw2:client-1, got (%s, %s, %v)", gw.ID, cid, err)
	}

	// Reassignment for a client that originally belonged to gw1 must preserve "gw1:client-old"
	// while assigning healthy gw2
	gwReassigned, cidReassigned, err := lb.AssignGateway("gw1:client-old")
	if err != nil || gwReassigned.ID != "gw2" || cidReassigned != "gw1:client-old" {
		t.Fatalf("Expected failover to gw2 keeping id gw1:client-old, got (%s, %s, %v)", gwReassigned.ID, cidReassigned, err)
	}
}

func TestLoadBalancer_PersistenceRecoversCounter(t *testing.T) {
	dir := t.TempDir()
	gateways := []GatewayEndpoint{
		{ID: "gw1", Host: "10.0.0.1", Port: 8001},
		{ID: "gw2", Host: "10.0.0.2", Port: 8002},
	}

	lb1, _ := NewLoadBalancer(gateways)
	if err := lb1.EnablePersistence(dir); err != nil {
		t.Fatalf("EnablePersistence(lb1) failed: %v", err)
	}

	// Assign 1 client on lb1 -> picks gw1 (counter becomes 1 on disk)
	gw, _, err := lb1.AssignGateway("c1")
	if err != nil || gw.ID != "gw1" {
		t.Fatalf("Expected gw1 on first assignment, got %s (%v)", gw.ID, err)
	}

	// Simulate router restart: lb2 loads counter=1 from disk, so next assignment must pick gw2
	lb2, _ := NewLoadBalancer(gateways)
	if err := lb2.EnablePersistence(dir); err != nil {
		t.Fatalf("EnablePersistence(lb2) failed: %v", err)
	}
	gwNext, _, err := lb2.AssignGateway("c2")
	if err != nil || gwNext.ID != "gw2" {
		t.Fatalf("Expected recovered router to pick gw2 next, got %s (%v)", gwNext.ID, err)
	}
}

func TestLoadBalancer_TransactionalLeastWorkRemainingAcrossConcurrentRouters(t *testing.T) {
	gateways := []GatewayEndpoint{
		{ID: "gw1", Host: "10.0.0.1", Port: 8001},
		{ID: "gw2", Host: "10.0.0.2", Port: 8002},
	}

	// Simulate two Gateways with per-gateway transactional probe locks and reserved bytes
	type simGateway struct {
		mu             sync.Mutex
		remainingBytes uint64
		activeClients  uint32
	}
	simGWs := map[string]*simGateway{
		"gw1": {},
		"gw2": {},
	}

	probeFn := func(ep GatewayEndpoint) (*ProbeSession, error) {
		g := simGWs[ep.ID]
		// Acquire gateway's transactional probe lock!
		g.mu.Lock()
		var once sync.Once
		return &ProbeSession{
			Endpoint:       ep,
			RemainingBytes: g.remainingBytes,
			ActiveClients:  g.activeClients,
			Commit: func(_ string, estimatedBytes uint64) error {
				once.Do(func() {
					g.remainingBytes += estimatedBytes
					g.activeClients++
					g.mu.Unlock()
				})
				return nil
			},
			Release: func() {
				once.Do(func() {
					g.mu.Unlock()
				})
			},
		}, nil
	}

	// Two independent Router instances (replica 1 and replica 2)
	router1, _ := NewLoadBalancer(gateways)
	router1.SetReplicaID(1)
	router1.SetLoadProbe(probeFn)

	router2, _ := NewLoadBalancer(gateways)
	router2.SetReplicaID(2)
	router2.SetLoadProbe(probeFn)

	// Client A (heavy: 500 MB) and Client B (light: 50 MB) arrive simultaneously at Router 1 & Router 2
	var wg sync.WaitGroup
	var gwA, gwB GatewayEndpoint
	wg.Add(2)
	go func() {
		defer wg.Done()
		gwA, _, _ = router1.AssignGatewayWithLoad("clientA", 500*1024*1024)
	}()
	go func() {
		defer wg.Done()
		gwB, _, _ = router2.AssignGatewayWithLoad("clientB", 50*1024*1024)
	}()
	wg.Wait()

	if gwA.ID == gwB.ID {
		t.Fatalf("expected concurrent routers to assign different gateways, both picked %s", gwA.ID)
	}

	// Now Client C (100 MB) arrives: one gateway has 500 MB remaining and the other has 50 MB remaining.
	// Both Router 1 and Router 2 must pick the gateway with only 50 MB remaining!
	gwC, _, err := router1.AssignGatewayWithLoad("clientC", 100*1024*1024)
	if err != nil {
		t.Fatalf("AssignGatewayWithLoad(clientC) failed: %v", err)
	}
	if gwC.ID != gwB.ID {
		t.Fatalf("expected clientC to be assigned to lighter gateway %s (50 MB), got %s (500 MB)", gwB.ID, gwC.ID)
	}
}

// writeFailConn wraps a net.Conn whose every Write fails, to exercise the
// router's failed-response path without a real socket error.
type writeFailConn struct{ net.Conn }

func (c writeFailConn) Write(_ []byte) (int, error) { return 0, io.ErrClosedPipe }

func newProbeTestBalancer(t *testing.T) *LoadBalancer {
	t.Helper()
	lb, err := NewLoadBalancer([]GatewayEndpoint{{ID: "gw1", Host: "10.0.0.1", Port: 8001}})
	if err != nil {
		t.Fatalf("NewLoadBalancer failed: %v", err)
	}
	return lb
}

func TestHandleClientIncrementsProgressAfterSuccessfulAssignment(t *testing.T) {
	lb := newProbeTestBalancer(t)

	before := progress.Processed()
	clientConn, serverConn := net.Pipe()
	defer clientConn.Close()
	defer serverConn.Close()

	done := make(chan struct{})
	go func() {
		defer close(done)
		handleClient(serverConn, lb)
	}()

	if err := external.WriteRouterRequestGateway(clientConn, "client-1", 1024); err != nil {
		t.Fatalf("writing gateway request: %v", err)
	}
	msgType, err := external.ReadMsgType(clientConn)
	if err != nil || msgType != external.MsgRouterResponseGateway {
		t.Fatalf("response message type = %v, %v; want MsgRouterResponseGateway", msgType, err)
	}
	host, port, assignedID, err := external.ReadRouterResponseGateway(clientConn)
	if err != nil {
		t.Fatalf("reading gateway response: %v", err)
	}
	if host != "10.0.0.1" || port != 8001 || assignedID != "gw1:client-1" {
		t.Fatalf("response = (%s, %d, %s), want (10.0.0.1, 8001, gw1:client-1)", host, port, assignedID)
	}
	<-done

	if progress.Processed() != before+1 {
		t.Fatal("successful assignment response did not increment progress")
	}
}

func TestHandleClientDoesNotIncrementOnFailedResponseWrite(t *testing.T) {
	lb := newProbeTestBalancer(t)

	before := progress.Processed()
	clientConn, serverConn := net.Pipe()
	defer clientConn.Close()
	defer serverConn.Close()

	done := make(chan struct{})
	go func() {
		defer close(done)
		handleClient(writeFailConn{serverConn}, lb)
	}()

	if err := external.WriteRouterRequestGateway(clientConn, "client-1", 1024); err != nil {
		t.Fatalf("writing gateway request: %v", err)
	}
	<-done

	if progress.Processed() != before {
		t.Fatal("failed response write must not increment progress")
	}
}
