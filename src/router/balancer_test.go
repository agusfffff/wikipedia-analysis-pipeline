package main

import (
	"testing"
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
