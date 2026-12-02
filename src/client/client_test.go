package main

import (
	"bytes"
	"context"
	"encoding/csv"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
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

	var receivedClientID string
	var receivedArticles []model.RawArticle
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
				_, _ = external.ReadEndOfRecords(conn)
				_ = external.WriteAck(conn)
				_ = external.WriteEndOfClient(conn)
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

	client := NewClient(cfg, csvReader, nil)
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

	client := NewClient(cfg, csvReader, nil)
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

	client := NewClient(cfg, csvReader, nil)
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
	cancel()

	client := NewClient(cfg, csvReader, nil)
	err = client.SendDataset(ctx)
	if err == nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("Expected context.Canceled error, got %v", err)
	}
}

func TestClient_SendDataset_InterleavedResultsAndACKs(t *testing.T) {
	gatewayListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Failed to start mock gateway: %v", err)
	}
	defer gatewayListener.Close()

	_, portStr, _ := net.SplitHostPort(gatewayListener.Addr().String())
	gwPort, _ := strconv.Atoi(portStr)

	fakeImgBytes := []byte{0xFF, 0xD8, 0xFF, 0xE0, 0x10, 0x20}

	go func() {
		conn, err := gatewayListener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()

		// 1. Handshake
		_, _ = external.ReadMsgType(conn)
		_, _ = external.ReadClientHandshake(conn)
		_ = external.WriteAck(conn)

		// 2. Batch 1
		_, _ = external.ReadMsgType(conn)
		_, _ = external.ReadArticleBatch(conn)

		// Gateway sends Q1 result BEFORE sending batch ACK (concurrent streaming!)
		_ = external.WriteResultQ1(conn, &model.Q1Result{URL: "https://wiki/1", DateModified: "2020-01-01"})
		_ = external.WriteAck(conn)

		// 3. Batch 2
		_, _ = external.ReadMsgType(conn)
		_, _ = external.ReadArticleBatch(conn)

		// Gateway sends Q3 result BEFORE sending batch ACK
		_ = external.WriteResultQ3(conn, &model.Q3Result{Word: "concurrent"})
		_ = external.WriteAck(conn)

		// 4. EndOfRecords
		_, _ = external.ReadMsgType(conn)
		_, _ = external.ReadEndOfRecords(conn)
		_ = external.WriteAck(conn)

		// 5. Send remaining query results after EOF
		_ = external.WriteResultQ2(conn, &model.Q2Result{Name: "Alan Turing", URL: "https://wiki/turing", ImageBytes: fakeImgBytes})
		_ = external.WriteResultQ4Top(conn, []model.Q4Result{
			{Word: "distributed", Count: 100},
			{Word: "systems", Count: 90},
		})
		_ = external.WriteResultQ5(conn, &model.Q5Result{URL: "https://wiki/q5_article", WordCount: 550})

		// 6. Signal completion of queries and client
		_ = external.WriteEndOfQuery(conn, 1)
		_ = external.WriteEndOfQuery(conn, 2)
		_ = external.WriteEndOfQuery(conn, 3)
		_ = external.WriteEndOfQuery(conn, 4)
		_ = external.WriteEndOfQuery(conn, 5)
		_ = external.WriteEndOfClient(conn)
	}()

	tempOutputDir := t.TempDir()
	writer, err := NewResultWriter(tempOutputDir)
	if err != nil {
		t.Fatalf("Failed to create result writer: %v", err)
	}
	defer writer.Close()

	csvReader := NewCSVReader(strings.NewReader(sampleCSVContent()))

	cfg := Config{
		GatewayHost: "127.0.0.1",
		GatewayPort: gwPort,
		ClientID:    "client-interleaved",
		BatchSize:   2,
		OutputDir:   tempOutputDir,
	}

	client := NewClient(cfg, csvReader, writer)
	if err := client.SendDataset(context.Background()); err != nil {
		t.Fatalf("SendDataset failed: %v", err)
	}

	readCSV := func(filename string) [][]string {
		f, err := os.Open(filepath.Join(tempOutputDir, filename))
		if err != nil {
			t.Fatalf("Failed to open %s: %v", filename, err)
		}
		defer f.Close()
		records, err := csv.NewReader(f).ReadAll()
		if err != nil {
			t.Fatalf("Failed to parse %s: %v", filename, err)
		}
		return records
	}

	// Verify Q1
	q1 := readCSV("q1.csv")
	if len(q1) != 2 || q1[1][0] != "https://wiki/1" || q1[1][1] != "2020-01-01" {
		t.Errorf("Q1 result mismatch: %+v", q1)
	}

	// Verify Q2 and image
	q2 := readCSV("q2.csv")
	if len(q2) != 2 || q2[1][0] != "Alan Turing" || q2[1][1] != "https://wiki/turing" {
		t.Errorf("Q2 result mismatch: %+v", q2)
	}
	savedImgRelPath := q2[1][2]
	savedImgBytes, err := os.ReadFile(filepath.Join(tempOutputDir, savedImgRelPath))
	if err != nil || string(savedImgBytes) != string(fakeImgBytes) {
		t.Errorf("Q2 image bytes mismatch: %v", err)
	}

	// Verify Q3
	q3 := readCSV("q3.csv")
	if len(q3) != 2 || q3[1][0] != "concurrent" {
		t.Errorf("Q3 result mismatch: %+v", q3)
	}

	// Verify Q4
	q4 := readCSV("q4.csv")
	if len(q4) != 3 || q4[1][0] != "distributed" || q4[1][1] != "100" || q4[2][0] != "systems" || q4[2][1] != "90" {
		t.Errorf("Q4 result mismatch: %+v", q4)
	}

	// Verify Q5
	q5 := readCSV("q5.csv")
	if len(q5) != 2 || q5[1][0] != "https://wiki/5_article" && q5[1][0] != "https://wiki/q5_article" || q5[1][1] != "550" {
		t.Errorf("Q5 result mismatch: %+v", q5)
	}
}

func TestClient_GatewayDisconnectsWhileAwaitingResults(t *testing.T) {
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

		// 1. Handshake
		_, _ = external.ReadMsgType(conn)
		_, _ = external.ReadClientHandshake(conn)
		_ = external.WriteAck(conn)

		// 2. Batches
		for {
			mType, _ := external.ReadMsgType(conn)
			if mType == external.MsgArticleBatch {
				_, _ = external.ReadArticleBatch(conn)
				_ = external.WriteAck(conn)
			} else if mType == external.MsgEndOfRecords {
				_, _ = external.ReadEndOfRecords(conn)
				_ = external.WriteAck(conn)
				break
			}
		}

		// Gateway abruptly closes connection WITHOUT sending MsgEndOfClient
		_ = conn.Close()
	}()

	tempOutputDir := t.TempDir()
	writer, err := NewResultWriter(tempOutputDir)
	if err != nil {
		t.Fatalf("Failed to create result writer: %v", err)
	}
	defer writer.Close()

	csvReader := NewCSVReader(strings.NewReader(sampleCSVContent()))

	cfg := Config{
		GatewayHost: "127.0.0.1",
		GatewayPort: gwPort,
		ClientID:    "client-disconnect-results",
		BatchSize:   2,
		OutputDir:   tempOutputDir,
	}

	client := NewClient(cfg, csvReader, writer)
	err = client.Run(context.Background())
	if err == nil {
		t.Fatal("Expected error when gateway disconnects before EndOfClient, got nil")
	}
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("Expected io.ErrUnexpectedEOF error, got: %v", err)
	}
}

func TestClient_FailoverToAnotherGatewayDuringIngestion(t *testing.T) {
	gw1Listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Failed to start gw1: %v", err)
	}
	defer gw1Listener.Close()
	_, gw1PortStr, _ := net.SplitHostPort(gw1Listener.Addr().String())
	gw1Port, _ := strconv.Atoi(gw1PortStr)

	gw2Listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Failed to start gw2: %v", err)
	}
	defer gw2Listener.Close()
	_, gw2PortStr, _ := net.SplitHostPort(gw2Listener.Addr().String())
	gw2Port, _ := strconv.Atoi(gw2PortStr)

	routerListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Failed to start router: %v", err)
	}
	defer routerListener.Close()
	_, routerPortStr, _ := net.SplitHostPort(routerListener.Addr().String())
	routerPort, _ := strconv.Atoi(routerPortStr)

	// Mock router: first request -> gw1, second request -> gw2 (keeping assigned clientID)
	go func() {
		for i := 0; i < 2; i++ {
			conn, err := routerListener.Accept()
			if err != nil {
				return
			}
			_, _ = external.ReadMsgType(conn)
			reqID, _ := external.ReadRouterRequestGateway(conn)
			if i == 0 {
				_ = external.WriteRouterResponseGateway(conn, "127.0.0.1", uint32(gw1Port), "gw1:"+reqID)
			} else {
				_ = external.WriteRouterResponseGateway(conn, "127.0.0.1", uint32(gw2Port), reqID)
			}
			_ = conn.Close()
		}
	}()

	var mu sync.Mutex
	var receivedArticles []model.RawArticle
	var gw2ClientID string

	// Gateway 1: accepts batch 1, then crashes before acking batch 2
	go func() {
		conn, err := gw1Listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = external.ReadMsgType(conn)
		_, _ = external.ReadClientHandshake(conn)
		_ = external.WriteAck(conn)

		// Batch 1 succeeds
		_, _ = external.ReadMsgType(conn)
		arts1, _ := external.ReadArticleBatch(conn)
		mu.Lock()
		receivedArticles = append(receivedArticles, arts1...)
		mu.Unlock()
		_ = external.WriteAck(conn)

		// Batch 2 arrives -> Gateway 1 crashes before ACK!
		_, _ = external.ReadMsgType(conn)
		_, _ = external.ReadArticleBatch(conn)
		_ = conn.Close()
	}()

	// Gateway 2: receives failover connection, batch 2 retry, EndOfRecords, and sends EndOfClient
	go func() {
		conn, err := gw2Listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = external.ReadMsgType(conn)
		cid, _ := external.ReadClientHandshake(conn)
		mu.Lock()
		gw2ClientID = cid
		mu.Unlock()
		_ = external.WriteAck(conn)

		for {
			mType, err := external.ReadMsgType(conn)
			if err != nil {
				return
			}
			if mType == external.MsgArticleBatch {
				arts, _ := external.ReadArticleBatch(conn)
				mu.Lock()
				receivedArticles = append(receivedArticles, arts...)
				mu.Unlock()
				_ = external.WriteAck(conn)
			} else if mType == external.MsgEndOfRecords {
				_, _ = external.ReadEndOfRecords(conn)
				_ = external.WriteAck(conn)
				_ = external.WriteEndOfClient(conn)
				return
			}
		}
	}()

	csvReader := NewCSVReader(strings.NewReader(sampleCSVContent()))
	cfg := Config{
		RouterHost:          "127.0.0.1",
		RouterPort:          routerPort,
		ReconnectMaxRetries: 3,
		ReconnectRetryDelay: 15 * time.Millisecond,
		ClientID:            "failover-ingest",
		BatchSize:           2,
	}

	client := NewClient(cfg, csvReader, nil)
	if err := client.SendDataset(context.Background()); err != nil {
		t.Fatalf("SendDataset with gateway failover failed: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if gw2ClientID != "gw1:failover-ingest" {
		t.Fatalf("expected gw2 to receive preserved clientID gw1:failover-ingest, got %q", gw2ClientID)
	}
	if len(receivedArticles) != 3 {
		t.Fatalf("expected all 3 articles across gw1 and gw2, got %d", len(receivedArticles))
	}
}

func TestClient_FailoverToAnotherGatewayWhileAwaitingResults(t *testing.T) {
	gw1Listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Failed to start gw1: %v", err)
	}
	defer gw1Listener.Close()
	_, gw1PortStr, _ := net.SplitHostPort(gw1Listener.Addr().String())
	gw1Port, _ := strconv.Atoi(gw1PortStr)

	gw2Listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Failed to start gw2: %v", err)
	}
	defer gw2Listener.Close()
	_, gw2PortStr, _ := net.SplitHostPort(gw2Listener.Addr().String())
	gw2Port, _ := strconv.Atoi(gw2PortStr)

	routerListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Failed to start router: %v", err)
	}
	defer routerListener.Close()
	_, routerPortStr, _ := net.SplitHostPort(routerListener.Addr().String())
	routerPort, _ := strconv.Atoi(routerPortStr)

	go func() {
		for i := 0; i < 2; i++ {
			conn, err := routerListener.Accept()
			if err != nil {
				return
			}
			_, _ = external.ReadMsgType(conn)
			reqID, _ := external.ReadRouterRequestGateway(conn)
			if i == 0 {
				_ = external.WriteRouterResponseGateway(conn, "127.0.0.1", uint32(gw1Port), "gw1:"+reqID)
			} else {
				_ = external.WriteRouterResponseGateway(conn, "127.0.0.1", uint32(gw2Port), reqID)
			}
			_ = conn.Close()
		}
	}()

	// Gateway 1: completes all ingestion, sends Q1 result, then crashes before EndOfClient
	go func() {
		conn, err := gw1Listener.Accept()
		if err != nil {
			return
		}
		_, _ = external.ReadMsgType(conn)
		_, _ = external.ReadClientHandshake(conn)
		_ = external.WriteAck(conn)

		for {
			mType, _ := external.ReadMsgType(conn)
			if mType == external.MsgArticleBatch {
				_, _ = external.ReadArticleBatch(conn)
				_ = external.WriteAck(conn)
			} else if mType == external.MsgEndOfRecords {
				_, _ = external.ReadEndOfRecords(conn)
				_ = external.WriteAck(conn)
				break
			}
		}
		_ = external.WriteResultQ1(conn, &model.Q1Result{URL: "https://wiki/1", DateModified: "2020-01-01"})
		_ = conn.Close()
	}()

	// Gateway 2: receives reconnect + EndOfRecords, sends remaining Q3 result and EndOfClient
	go func() {
		conn, err := gw2Listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = external.ReadMsgType(conn)
		_, _ = external.ReadClientHandshake(conn)
		_ = external.WriteAck(conn)

		// Expect EndOfRecords on post-ingestion reconnect
		mType, _ := external.ReadMsgType(conn)
		if mType == external.MsgEndOfRecords {
			_, _ = external.ReadEndOfRecords(conn)
			_ = external.WriteAck(conn)
		}
		_ = external.WriteResultQ3(conn, &model.Q3Result{Word: "resilient"})
		_ = external.WriteEndOfClient(conn)
	}()

	tempOutputDir := t.TempDir()
	writer, err := NewResultWriter(tempOutputDir)
	if err != nil {
		t.Fatalf("Failed to create result writer: %v", err)
	}
	defer writer.Close()

	csvReader := NewCSVReader(strings.NewReader(sampleCSVContent()))
	cfg := Config{
		RouterHost:          "127.0.0.1",
		RouterPort:          routerPort,
		ReconnectMaxRetries: 3,
		ReconnectRetryDelay: 15 * time.Millisecond,
		ClientID:            "failover-results",
		BatchSize:           2,
		OutputDir:           tempOutputDir,
	}

	client := NewClient(cfg, csvReader, writer)
	if err := client.Run(context.Background()); err != nil {
		t.Fatalf("Client.Run with results failover failed: %v", err)
	}
}

func TestClient_DeduplicatesResultBatchAcrossGatewayFailover(t *testing.T) {
	gw1Listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Failed to start gw1: %v", err)
	}
	defer gw1Listener.Close()
	_, gw1PortStr, _ := net.SplitHostPort(gw1Listener.Addr().String())
	gw1Port, _ := strconv.Atoi(gw1PortStr)

	gw2Listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Failed to start gw2: %v", err)
	}
	defer gw2Listener.Close()
	_, gw2PortStr, _ := net.SplitHostPort(gw2Listener.Addr().String())
	gw2Port, _ := strconv.Atoi(gw2PortStr)

	routerListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Failed to start router: %v", err)
	}
	defer routerListener.Close()
	_, routerPortStr, _ := net.SplitHostPort(routerListener.Addr().String())
	routerPort, _ := strconv.Atoi(routerPortStr)

	go func() {
		for i := 0; i < 2; i++ {
			conn, err := routerListener.Accept()
			if err != nil {
				return
			}
			_, _ = external.ReadMsgType(conn)
			reqID, _ := external.ReadRouterRequestGateway(conn)
			if i == 0 {
				_ = external.WriteRouterResponseGateway(conn, "127.0.0.1", uint32(gw1Port), "gw1:"+reqID)
			} else {
				_ = external.WriteRouterResponseGateway(conn, "127.0.0.1", uint32(gw2Port), reqID)
			}
			_ = conn.Close()
		}
	}()

	var batch1Payload bytes.Buffer
	_ = external.WriteResultQ1(&batch1Payload, &model.Q1Result{URL: "https://wiki/1", DateModified: "2020-01-01"})

	// Gateway 1 sends (Q1, producer=1, seq=1) then crashes before ACK/sync
	go func() {
		conn, err := gw1Listener.Accept()
		if err != nil {
			return
		}
		_, _ = external.ReadMsgType(conn)
		_, _ = external.ReadClientHandshake(conn)
		_ = external.WriteAck(conn)
		for {
			mType, _ := external.ReadMsgType(conn)
			if mType == external.MsgArticleBatch {
				_, _ = external.ReadArticleBatch(conn)
				_ = external.WriteAck(conn)
			} else if mType == external.MsgEndOfRecords {
				_, _ = external.ReadEndOfRecords(conn)
				_ = external.WriteAck(conn)
				break
			}
		}
		_ = external.WriteResultBatch(conn, uint32(model.Query1), 1, 1, batch1Payload.Bytes())
		_ = conn.Close()
	}()

	// Gateway 2 re-sends duplicate (Q1, producer=1, seq=1) plus new (Q1, producer=1, seq=2)
	go func() {
		conn, err := gw2Listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = external.ReadMsgType(conn)
		_, _ = external.ReadClientHandshake(conn)
		_ = external.WriteAck(conn)
		mType, _ := external.ReadMsgType(conn)
		if mType == external.MsgEndOfRecords {
			_, _ = external.ReadEndOfRecords(conn)
			_ = external.WriteAck(conn)
		}
		_ = external.WriteResultBatch(conn, uint32(model.Query1), 1, 1, batch1Payload.Bytes())

		var batch2Payload bytes.Buffer
		_ = external.WriteResultQ1(&batch2Payload, &model.Q1Result{URL: "https://wiki/2", DateModified: "2020-01-02"})
		_ = external.WriteResultBatch(conn, uint32(model.Query1), 1, 2, batch2Payload.Bytes())
		_ = external.WriteEndOfClient(conn)
	}()

	tempOutputDir := t.TempDir()
	writer, err := NewResultWriter(tempOutputDir)
	if err != nil {
		t.Fatalf("Failed to create result writer: %v", err)
	}
	defer writer.Close()

	client := NewClient(Config{
		RouterHost:          "127.0.0.1",
		RouterPort:          routerPort,
		ReconnectMaxRetries: 3,
		ReconnectRetryDelay: 15 * time.Millisecond,
		ClientID:            "dedup-results",
		BatchSize:           2,
		OutputDir:           tempOutputDir,
	}, NewCSVReader(strings.NewReader(sampleCSVContent())), writer)

	if err := client.SendDataset(context.Background()); err != nil {
		t.Fatalf("SendDataset failed: %v", err)
	}

	f, err := os.Open(filepath.Join(tempOutputDir, "q1.csv"))
	if err != nil {
		t.Fatalf("Failed to open q1.csv: %v", err)
	}
	defer f.Close()
	rows, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatalf("Failed to read q1.csv: %v", err)
	}
	if len(rows) != 3 {
		t.Fatalf("expected header + 2 unique Q1 rows, got %d rows: %+v", len(rows), rows)
	}
}

func TestClient_QueryTimingTracking(t *testing.T) {
	c := NewClient(Config{}, nil, nil)
	base := time.Date(2026, 12, 2, 13, 0, 0, 0, time.UTC)
	c.markStarted(base)

	if d := c.markIngestionDone(base.Add(2500 * time.Millisecond)); d != 2500*time.Millisecond {
		t.Fatalf("ingestion duration = %v, want 2.5s", d)
	}

	elapsed3, first3 := c.recordQueryCompletion(3, base.Add(7*time.Second))
	if !first3 || elapsed3 != 7*time.Second {
		t.Fatalf("Q3 = (%v, %v), want (7s, true)", elapsed3, first3)
	}

	elapsed1, first1 := c.recordQueryCompletion(1, base.Add(4200*time.Millisecond))
	if !first1 || elapsed1 != 4200*time.Millisecond {
		t.Fatalf("Q1 = (%v, %v), want (4.2s, true)", elapsed1, first1)
	}

	// Duplicate EndOfQuery (e.g. after gateway failover) must preserve original timing.
	dupElapsed, firstDup := c.recordQueryCompletion(1, base.Add(12*time.Second))
	if firstDup || dupElapsed != 4200*time.Millisecond {
		t.Fatalf("duplicate Q1 = (%v, %v), want (4.2s, false)", dupElapsed, firstDup)
	}

	summary := c.formatTimingSummary("client-42", base.Add(9*time.Second))
	if !strings.Contains(summary, "total: 9s, ingestion: 2.5s") {
		t.Errorf("summary missing total/ingestion: %s", summary)
	}
	idxQ1 := strings.Index(summary, "Q1: 4.2s (completed at 13:00:04.200)")
	idxQ3 := strings.Index(summary, "Q3: 7s (completed at 13:00:07.000)")
	if idxQ1 < 0 || idxQ3 < 0 || idxQ1 >= idxQ3 {
		t.Errorf("summary missing ordered Q1/Q3 lines:\n%s", summary)
	}
}


