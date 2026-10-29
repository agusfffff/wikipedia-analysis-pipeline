package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"time"

	"tp-wikimedia/common/messageprotocol/external"
)

// Client coordinates discovering the Gateway and streaming article datasets.
type Client struct {
	cfg    Config
	reader DatasetReader
}

// NewClient creates a new Client instance.
func NewClient(cfg Config, reader DatasetReader) *Client {
	return &Client{
		cfg:    cfg,
		reader: reader,
	}
}

// SendDataset connects to the Gateway (via Router discovery or direct fallback)
// and streams the dataset batches with stop-and-wait ACKs until MsgEndOfRecords.
// It respects context cancellation for graceful shutdown.
func (c *Client) SendDataset(ctx context.Context) error {
	// 1. Discover assigned Gateway
	gwInfo, err := DiscoverGateway(c.cfg)
	if err != nil {
		return fmt.Errorf("gateway discovery failed: %w", err)
	}
	log.Printf("[Client] Discovered Gateway %s:%d (Assigned ID: %s)", gwInfo.Host, gwInfo.Port, gwInfo.ClientID)

	// 2. Connect to Gateway
	conn, err := c.connectGateway(ctx, gwInfo)
	if err != nil {
		return fmt.Errorf("failed to connect to gateway: %w", err)
	}
	defer conn.Close()

	// 3. Stream dataset batches
	if err := c.streamDataset(ctx, conn); err != nil {
		return fmt.Errorf("streaming dataset failed: %w", err)
	}

	log.Printf("[Client] Successfully finished streaming dataset for client %s", gwInfo.ClientID)
	return nil
}

func (c *Client) connectGateway(ctx context.Context, gwInfo *GatewayInfo) (net.Conn, error) {
	gwAddr := fmt.Sprintf("%s:%d", gwInfo.Host, gwInfo.Port)
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "tcp", gwAddr)
	if err != nil {
		return nil, fmt.Errorf("failed to dial gateway at %s: %w", gwAddr, err)
	}

	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))

	// Send initial handshake with assigned clientID
	if err := external.WriteClientHandshake(conn, gwInfo.ClientID); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("failed to send handshake to gateway: %w", err)
	}

	// Expect MsgAck in response
	msgType, err := external.ReadMsgType(conn)
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("failed to read handshake response from gateway: %w", err)
	}
	if msgType != external.MsgAck {
		_ = conn.Close()
		return nil, fmt.Errorf("gateway rejected handshake, expected ACK but got %v", msgType)
	}

	_ = conn.SetDeadline(time.Time{})
	log.Printf("[Client] Handshake acknowledged by Gateway for client %s", gwInfo.ClientID)
	return conn, nil
}

func (c *Client) streamDataset(ctx context.Context, conn net.Conn) error {
	batchCount := 0
	totalArticles := 0

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		batch, err := c.reader.ReadBatch(c.cfg.BatchSize)
		if err != nil && !errors.Is(err, io.EOF) {
			return fmt.Errorf("error reading batch from dataset: %w", err)
		}

		if len(batch) > 0 {
			batchCount++
			totalArticles += len(batch)

			// Send article batch
			if err := external.WriteArticleBatch(conn, batch); err != nil {
				return fmt.Errorf("failed to send batch %d to gateway: %w", batchCount, err)
			}

			// Await ACK for backpressure / stop-and-wait
			msgType, err := external.ReadMsgType(conn)
			if err != nil {
				return fmt.Errorf("failed to read ACK for batch %d: %w", batchCount, err)
			}
			if msgType != external.MsgAck {
				return fmt.Errorf("expected ACK for batch %d, got %v", batchCount, msgType)
			}
		}

		if errors.Is(err, io.EOF) {
			break
		}
	}

	log.Printf("[Client] Sent %d articles in %d batches. Sending EndOfRecords...", totalArticles, batchCount)

	// Send EndOfRecords
	if err := external.WriteEndOfRecords(conn); err != nil {
		return fmt.Errorf("failed to send EndOfRecords to gateway: %w", err)
	}

	// Expect final ACK for EndOfRecords
	msgType, err := external.ReadMsgType(conn)
	if err != nil {
		return fmt.Errorf("failed to read ACK for EndOfRecords: %w", err)
	}
	if msgType != external.MsgAck {
		return fmt.Errorf("expected ACK for EndOfRecords, got %v", msgType)
	}

	log.Printf("[Client] EndOfRecords acknowledged by Gateway")
	return nil
}
