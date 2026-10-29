package main

import (
	"context"
	"errors"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"tp-wikimedia/common/messageprotocol/external"
	"tp-wikimedia/common/model"
)

func TestClient_SendDataset_SuccessFlow(t *testing.T) {
	gatewayListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Failed to start mock gateway: %v", err)
	}
	defer gatewayListener.Close()

	_, portStr, _ := net.SplitHostPort(gatewayListener.Addr().String())
	gwPort, _ := strconv.Atoi(portStr)

	var receivedArticles []model.RawArticle
	var receivedClientID string
	var mu sync.Mutex
	var wg sync.WaitGroup
	wg.Add(1)

	go func() {
		defer wg.Done()
		conn, err := gatewayListener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()

		// 1. Handshake
		msgType, err := external.ReadMsgType(conn)
		if err != nil || msgType != external.MsgClientHandshake {
			t.Errorf("Expected MsgClientHandshake, got %v, err=%v", msgType, err)
			return
		}
		cid, err := external.ReadClientHandshake(conn)
		if err != nil {
			t.Errorf("ReadClientHandshake failed: %v", err)
			return
		}
		mu.Lock()
		receivedClientID = cid
		mu.Unlock()

		_ = external.WriteAck(conn)

		// 2. Batches
		for {
			mType, err := external.ReadMsgType(conn)
			if err != nil {
				t.Errorf("Error reading msgType: %v", err)
				return
			}

			if mType == external.MsgArticleBatch {
				arts, err := external.ReadArticleBatch(conn)
				if err != nil {
					t.Errorf("ReadArticleBatch failed: %v", err)
					return
				}
				mu.Lock()
				receivedArticles = append(receivedArticles, arts...)
				mu.Unlock()
				_ = external.WriteAck(conn)
			} else if mType == external.MsgEndOfRecords {
				_ = external.WriteAck(conn)
				break
			} else {
				t.Errorf("Unexpected message type: %v", mType)
				return
			}
		}
	}()

	csvReader := NewCSVReader(strings.NewReader(sampleCSVContent()))

	cfg := Config{
		RouterHost:  "", // Direct fallback to gateway
		GatewayHost: "127.0.0.1",
		GatewayPort: gwPort,
		ClientID:    "client-test-flow",
		BatchSize:   2,
	}

	client := NewClient(cfg, csvReader)
	if err := client.SendDataset(context.Background()); err != nil {
		t.Fatalf("SendDataset failed: %v", err)
	}

	wg.Wait()

	mu.Lock()
	defer mu.Unlock()

	if receivedClientID != "client-test-flow" {
		t.Errorf("Expected clientID client-test-flow, got %q", receivedClientID)
	}

	if len(receivedArticles) != 3 {
		t.Fatalf("Expected 3 articles received, got %d", len(receivedArticles))
	}

	if receivedArticles[0].Name != "Albert Einstein" || receivedArticles[1].Name != "Marie Curie" || receivedArticles[2].Name != "Isaac Newton" {
		t.Errorf("Received articles mismatch: %+v", receivedArticles)
	}
}

func TestClient_GatewayHandshakeRejected(t *testing.T) {
	gatewayListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Failed to start mock gateway: %v", err)
	}
	defer gatewayListener.Close()

	_, portStr, _ := net.SplitHostPort(gatewayListener.Addr().String())
	gwPort, _ := strconv.Atoi(portStr)

	go func() {
		conn, err := gatewayListener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()

		_, _ = external.ReadMsgType(conn)
		_, _ = external.ReadClientHandshake(conn)
		// Instead of ACK, send unexpected message type
		_ = external.WriteEndOfRecords(conn)
	}()

	csvReader := NewCSVReader(strings.NewReader(sampleCSVContent()))

	cfg := Config{
		GatewayHost: "127.0.0.1",
		GatewayPort: gwPort,
		ClientID:    "client-rejected",
		BatchSize:   2,
	}

	client := NewClient(cfg, csvReader)
	err = client.SendDataset(context.Background())
	if err == nil {
		t.Fatal("Expected error on rejected handshake, got nil")
	}
}

func TestClient_GatewayDisconnectsDuringBatch(t *testing.T) {
	gatewayListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Failed to start mock gateway: %v", err)
	}
	defer gatewayListener.Close()

	_, portStr, _ := net.SplitHostPort(gatewayListener.Addr().String())
	gwPort, _ := strconv.Atoi(portStr)

	go func() {
		conn, err := gatewayListener.Accept()
		if err != nil {
			return
		}

		// Acknowledge handshake
		_, _ = external.ReadMsgType(conn)
		_, _ = external.ReadClientHandshake(conn)
		_ = external.WriteAck(conn)

		// Close connection before reading batch
		_ = conn.Close()
	}()

	csvReader := NewCSVReader(strings.NewReader(sampleCSVContent()))

	cfg := Config{
		GatewayHost: "127.0.0.1",
		GatewayPort: gwPort,
		ClientID:    "client-disconnect",
		BatchSize:   2,
	}

	client := NewClient(cfg, csvReader)
	err = client.SendDataset(context.Background())
	if err == nil {
		t.Fatal("Expected error on disconnect during streaming, got nil")
	}
}

func TestClient_SendDataset_ContextCancellation(t *testing.T) {
	gatewayListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Failed to start mock gateway: %v", err)
	}
	defer gatewayListener.Close()

	_, portStr, _ := net.SplitHostPort(gatewayListener.Addr().String())
	gwPort, _ := strconv.Atoi(portStr)

	go func() {
		conn, err := gatewayListener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()

		_, _ = external.ReadMsgType(conn)
		_, _ = external.ReadClientHandshake(conn)
		_ = external.WriteAck(conn)

		// Hold reading batch to simulate slow processing
		time.Sleep(500 * time.Millisecond)
	}()

	csvReader := NewCSVReader(strings.NewReader(sampleCSVContent()))

	cfg := Config{
		GatewayHost: "127.0.0.1",
		GatewayPort: gwPort,
		ClientID:    "client-cancel",
		BatchSize:   2,
	}

	ctx, cancel := context.WithCancel(context.Background())
	// Cancel almost immediately
	cancel()

	client := NewClient(cfg, csvReader)
	err = client.SendDataset(ctx)
	if err == nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("Expected context.Canceled error, got %v", err)
	}
}
