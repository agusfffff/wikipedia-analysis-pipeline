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

// Client coordinates discovering the Gateway, streaming article datasets,
// and receiving query results concurrently over a full-duplex TCP connection.
type Client struct {
	cfg    Config
	reader DatasetReader
	writer *ResultWriter
}

// NewClient creates a new Client instance.
func NewClient(cfg Config, reader DatasetReader, writer *ResultWriter) *Client {
	return &Client{
		cfg:    cfg,
		reader: reader,
		writer: writer,
	}
}

// Run starts the full client lifecycle: discovering the assigned Gateway,
// streaming the dataset batches with backpressure, and receiving and saving
// all query results until completion.
func (c *Client) Run(ctx context.Context) error {
	return c.SendDataset(ctx)
}

// SendDataset connects to the Gateway (via Router discovery or direct fallback),
// initiates a background reader loop for ACKs and query results, streams dataset batches,
// and awaits completion of all queries (MsgEndOfClient) or context cancellation.
func (c *Client) SendDataset(ctx context.Context) error {
	// 1. Discover assigned Gateway
	gwInfo, err := DiscoverGateway(c.cfg)
	if err != nil {
		return fmt.Errorf("gateway discovery failed: %w", err)
	}
	log.Printf("[Client] Discovered Gateway %s:%d (Assigned ID: %s)", gwInfo.Host, gwInfo.Port, gwInfo.ClientID)

	// 2. Connect to one of the gateways, retrying while they boot
	var conn net.Conn
	for attempt := 1; ; attempt++ {
		conn, err = dialAnyGateway(ctx, gatewayAddrs(gwInfo))
		if err == nil {
			break
		}
		if attempt >= 30 {
			return fmt.Errorf("failed to connect to any gateway (%v): %w", gwInfo.Host, err)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("failed to connect to any gateway: %w", ctx.Err())
		case <-time.After(2 * time.Second):
		}
	}
	defer conn.Close()

	ackCh := make(chan struct{}, 1)
	errCh := make(chan error, 1)

	// 3. Start background receiver loop for incoming ACKs and query results
	go c.receiveLoop(ctx, conn, ackCh, errCh)

	// 4. Send initial handshake with assigned clientID
	if err := external.WriteClientHandshake(conn, gwInfo.ClientID); err != nil {
		return fmt.Errorf("failed to send handshake to gateway: %w", err)
	}
	if err := c.waitAck(ctx, ackCh, errCh); err != nil {
		return fmt.Errorf("handshake failed: %w", err)
	}
	log.Printf("[Client] Handshake acknowledged by Gateway for client %s", gwInfo.ClientID)

	// 5. Stream dataset batches with stop-and-wait ACKs
	if err := c.streamDataset(ctx, conn, ackCh, errCh); err != nil {
		return fmt.Errorf("streaming dataset failed: %w", err)
	}
	log.Printf("[Client] Finished streaming dataset for client %s. Awaiting query results...", gwInfo.ClientID)

	// 6. Await query results until receiveLoop finishes (EndOfClient, clean EOF, or error)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-errCh:
		if err != nil {
			return fmt.Errorf("error during query results reception: %w", err)
		}
	}

	if c.writer != nil {
		c.writer.Flush()
	}

	log.Printf("[Client] Successfully completed all operations for client %s", gwInfo.ClientID)
	return nil
}

func (c *Client) waitAck(ctx context.Context, ackCh <-chan struct{}, errCh <-chan error) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-errCh:
		if err != nil {
			return fmt.Errorf("gateway error: %w", err)
		}
		return errors.New("gateway closed connection unexpectedly while waiting for ACK")
	case <-ackCh:
		return nil
	}
}

func (c *Client) streamDataset(ctx context.Context, conn net.Conn, ackCh <-chan struct{}, errCh <-chan error) error {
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
			if err := c.waitAck(ctx, ackCh, errCh); err != nil {
				return fmt.Errorf("error waiting ACK for batch %d: %w", batchCount, err)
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
	if err := c.waitAck(ctx, ackCh, errCh); err != nil {
		return fmt.Errorf("error waiting ACK for EndOfRecords: %w", err)
	}

	log.Printf("[Client] EndOfRecords acknowledged by Gateway")
	return nil
}

func (c *Client) receiveLoop(ctx context.Context, conn net.Conn, ackCh chan<- struct{}, errCh chan<- error) {
	var loopErr error
	var endOfClientReceived bool

	defer func() {
		errCh <- loopErr
	}()

	for {
		msgType, err := external.ReadMsgType(conn)
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			if errors.Is(err, io.EOF) {
				if !endOfClientReceived && c.writer != nil {
					loopErr = fmt.Errorf("gateway disconnected before sending EndOfClient: %w", io.ErrUnexpectedEOF)
				}
				return
			}
			loopErr = fmt.Errorf("error reading message from gateway: %w", err)
			return
		}

		switch msgType {
		case external.MsgAck:
			select {
			case ackCh <- struct{}{}:
			case <-ctx.Done():
				loopErr = ctx.Err()
				return
			}

		case external.MsgResultQ1:
			res, err := external.ReadResultQ1(conn)
			if err != nil {
				loopErr = fmt.Errorf("failed to read Q1 result: %w", err)
				return
			}
			if c.writer != nil {
				if err := c.writer.WriteQ1(res); err != nil {
					loopErr = fmt.Errorf("failed to write Q1 result: %w", err)
					return
				}
			}

		case external.MsgResultQ2:
			res, err := external.ReadResultQ2(conn)
			if err != nil {
				loopErr = fmt.Errorf("failed to read Q2 result: %w", err)
				return
			}
			if c.writer != nil {
				if err := c.writer.WriteQ2(res); err != nil {
					loopErr = fmt.Errorf("failed to write Q2 result: %w", err)
					return
				}
			}

		case external.MsgResultQ3:
			res, err := external.ReadResultQ3(conn)
			if err != nil {
				loopErr = fmt.Errorf("failed to read Q3 result: %w", err)
				return
			}
			if c.writer != nil {
				if err := c.writer.WriteQ3(res); err != nil {
					loopErr = fmt.Errorf("failed to write Q3 result: %w", err)
					return
				}
			}

		case external.MsgResultQ4:
			res, err := external.ReadResultQ4(conn)
			if err != nil {
				loopErr = fmt.Errorf("failed to read Q4 result: %w", err)
				return
			}
			if c.writer != nil {
				if err := c.writer.WriteQ4(res); err != nil {
					loopErr = fmt.Errorf("failed to write Q4 result: %w", err)
					return
				}
			}

		case external.MsgResultQ4Top:
			items, err := external.ReadResultQ4Top(conn)
			if err != nil {
				loopErr = fmt.Errorf("failed to read Q4Top results: %w", err)
				return
			}
			if c.writer != nil {
				if err := c.writer.WriteQ4Top(items); err != nil {
					loopErr = fmt.Errorf("failed to write Q4Top results: %w", err)
					return
				}
			}

		case external.MsgResultQ5:
			res, err := external.ReadResultQ5(conn)
			if err != nil {
				loopErr = fmt.Errorf("failed to read Q5 result: %w", err)
				return
			}
			if c.writer != nil {
				if err := c.writer.WriteQ5(res); err != nil {
					loopErr = fmt.Errorf("failed to write Q5 result: %w", err)
					return
				}
			}

		case external.MsgEndOfQuery:
			queryID, err := external.ReadEndOfQuery(conn)
			if err != nil {
				loopErr = fmt.Errorf("failed to read EndOfQuery: %w", err)
				return
			}
			log.Printf("[Client] Query %d completed", queryID)
			if c.writer != nil {
				c.writer.Flush()
			}

		case external.MsgEndOfClient:
			log.Printf("[Client] All queries completed (MsgEndOfClient received)")
			endOfClientReceived = true
			if c.writer != nil {
				c.writer.Flush()
			}
			return

		default:
			loopErr = fmt.Errorf("unexpected message type %v received from gateway", msgType)
			return
		}
	}
}
