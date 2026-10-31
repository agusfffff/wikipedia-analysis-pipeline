package main

import (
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

