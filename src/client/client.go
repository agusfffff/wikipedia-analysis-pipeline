package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"time"

	"tp-wikimedia/common/messageprotocol/external"
	"tp-wikimedia/common/model"
)

const (
	defaultReconnectMaxRetries = 30
	defaultReconnectRetryDelay = 2 * time.Second
)

type gatewayConn struct {
	conn  net.Conn
	ackCh chan struct{}
	errCh chan error
}

func (g *gatewayConn) close() {
	if g != nil && g.conn != nil {
		_ = g.conn.Close()
	}
}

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

func (c *Client) failoverEnabled() bool {
	return c.cfg.RouterHost != "" || c.cfg.ReconnectMaxRetries > 0
}

func (c *Client) reconnectSettings() (int, time.Duration) {
	maxRetries := c.cfg.ReconnectMaxRetries
	if maxRetries <= 0 {
		maxRetries = defaultReconnectMaxRetries
	}
	retryDelay := c.cfg.ReconnectRetryDelay
	if retryDelay <= 0 {
		retryDelay = defaultReconnectRetryDelay
	}
	return maxRetries, retryDelay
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
	if c.cfg.EstimatedBytes == 0 && c.reader != nil {
		if sr, ok := c.reader.(interface{ EstimatedBytes() uint64 }); ok {
			c.cfg.EstimatedBytes = sr.EstimatedBytes()
		}
	}

	// 1. Discover initial Gateway
	gwInfo, err := DiscoverGatewayWithContext(ctx, c.cfg)
	if err != nil {
		return fmt.Errorf("gateway discovery failed: %w", err)
	}
	log.Printf("[Client] Discovered Gateway %s:%d (Assigned ID: %s)", gwInfo.Host, gwInfo.Port, gwInfo.ClientID)

	// 2. Connect to Gateway and complete initial handshake
	gw, err := c.connectInitialGateway(ctx, gwInfo)
	if err != nil {
		return err
	}
	defer func() {
		gw.close()
	}()

	// 3. Stream dataset batches with stop-and-wait ACKs and automatic gateway failover
	gw, err = c.streamDataset(ctx, gwInfo, gw)
	if err != nil {
		return fmt.Errorf("streaming dataset failed: %w", err)
	}
	log.Printf("[Client] Finished streaming dataset for client %s. Awaiting query results...", gwInfo.ClientID)

	// 4. Await query results until receiveLoop finishes (EndOfClient), failing over to
	// another gateway if the current gateway disconnects before sending EndOfClient.
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-gw.errCh:
			if err == nil {
				if c.writer != nil {
					c.writer.Flush()
				}
				log.Printf("[Client] Successfully completed all operations for client %s", gwInfo.ClientID)
				return nil
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if !c.failoverEnabled() {
				return fmt.Errorf("error during query results reception: %w", err)
			}
			log.Printf("[Client] Gateway connection lost while awaiting results for %s (%v). Failing over...", gwInfo.ClientID, err)
			gw.close()
			gw, err = c.reconnectGateway(ctx, gwInfo, true)
			if err != nil {
				return fmt.Errorf("error during query results reception: %w", err)
			}
		}
	}
}

func (c *Client) connectInitialGateway(ctx context.Context, gwInfo *GatewayInfo) (*gatewayConn, error) {
	var conn net.Conn
	var err error
	for attempt := 1; ; attempt++ {
		conn, err = dialAnyGateway(ctx, gatewayAddrs(gwInfo))
		if err == nil {
			break
		}
		// If Router is configured and the initially assigned gateway is unreachable,
		// ask the Router for another healthy gateway while keeping the same ClientID.
		if c.cfg.RouterHost != "" && attempt%2 == 0 {
			rediscoverCfg := c.cfg
			rediscoverCfg.ClientID = gwInfo.ClientID
			if nextInfo, rErr := DiscoverGatewayWithContext(ctx, rediscoverCfg); rErr == nil {
				*gwInfo = *nextInfo
			}
		}
		if attempt >= 30 {
			return nil, fmt.Errorf("failed to connect to any gateway (%v): %w", gwInfo.Host, err)
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("failed to connect to any gateway: %w", ctx.Err())
		case <-time.After(2 * time.Second):
		}
	}

	gw, err := c.startGatewaySession(ctx, conn, gwInfo.ClientID, false)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	log.Printf("[Client] Handshake acknowledged by Gateway for client %s", gwInfo.ClientID)
	return gw, nil
}

func (c *Client) startGatewaySession(ctx context.Context, conn net.Conn, clientID string, afterIngestion bool) (*gatewayConn, error) {
	ackCh := make(chan struct{}, 1)
	errCh := make(chan error, 1)

	go c.receiveLoop(ctx, conn, ackCh, errCh)

	if err := external.WriteClientHandshake(conn, clientID); err != nil {
		return nil, fmt.Errorf("failed to send handshake to gateway: %w", err)
	}
	if err := c.waitAck(ctx, ackCh, errCh); err != nil {
		return nil, fmt.Errorf("handshake failed: %w", err)
	}

	if afterIngestion {
		// Inform the failover gateway that dataset ingestion is already complete so it
		// transitions directly into streaming the remaining query results.
		if err := external.WriteEndOfRecords(conn); err != nil {
			return nil, fmt.Errorf("failed to send EndOfRecords on reconnect: %w", err)
		}
		if err := c.waitAck(ctx, ackCh, errCh); err != nil {
			return nil, fmt.Errorf("error waiting ACK for EndOfRecords on reconnect: %w", err)
		}
	}

	return &gatewayConn{
		conn:  conn,
		ackCh: ackCh,
		errCh: errCh,
	}, nil
}

func (c *Client) reconnectGateway(ctx context.Context, gwInfo *GatewayInfo, afterIngestion bool) (*gatewayConn, error) {
	maxRetries, retryDelay := c.reconnectSettings()
	var lastErr error

	for attempt := 1; attempt <= maxRetries; attempt++ {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}

		if c.cfg.RouterHost != "" {
			rediscoverCfg := c.cfg
			rediscoverCfg.ClientID = gwInfo.ClientID
			nextInfo, err := DiscoverGatewayWithContext(ctx, rediscoverCfg)
			if err != nil {
				lastErr = err
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-time.After(retryDelay):
				}
				continue
			}
			*gwInfo = *nextInfo
		}

		conn, err := dialAnyGateway(ctx, gatewayAddrs(gwInfo))
		if err != nil {
			lastErr = err
		} else {
			gw, hErr := c.startGatewaySession(ctx, conn, gwInfo.ClientID, afterIngestion)
			if hErr == nil {
				log.Printf("[Client] Reconnected client %s to Gateway %s:%d (attempt %d)", gwInfo.ClientID, gwInfo.Host, gwInfo.Port, attempt)
				return gw, nil
			}
			_ = conn.Close()
			lastErr = hErr
		}

		if attempt >= maxRetries {
			break
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(retryDelay):
		}
	}
	return nil, fmt.Errorf("reconnect to gateway failed after %d attempts: %w", maxRetries, lastErr)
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

type rawBatchResult struct {
	batch     []model.RawArticle
	diskBytes uint64
	err       error
}

func (c *Client) streamDataset(ctx context.Context, gwInfo *GatewayInfo, gw *gatewayConn) (*gatewayConn, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	batchCount := 0
	totalArticles := 0

	// Prefetch channel with capacity 1: concurrently reads and decompresses the next batch
	// from disk while the current batch is being sent and waiting for ACK from the Gateway.
	prefetchCh := make(chan rawBatchResult, 1)

	go func() {
		defer close(prefetchCh)
		for {
			select {
			case <-ctx.Done():
				return
			default:
			}

			batch, err := c.reader.ReadBatch(c.cfg.BatchSize)
			if err != nil && !errors.Is(err, io.EOF) {
				select {
				case prefetchCh <- rawBatchResult{err: err}:
				case <-ctx.Done():
				}
				return
			}

			if len(batch) > 0 {
				var diskBytes uint64
				if pr, ok := c.reader.(interface{ LastBatchDiskBytes() uint64 }); ok {
					diskBytes = pr.LastBatchDiskBytes()
				}
				select {
				case prefetchCh <- rawBatchResult{batch: batch, diskBytes: diskBytes}:
				case <-ctx.Done():
					return
				}
			}

			if errors.Is(err, io.EOF) {
				return
			}
		}
	}()

	for item := range prefetchCh {
		if item.err != nil {
			return gw, fmt.Errorf("error reading batch from dataset: %w", item.err)
		}
		batch := item.batch
		batchCount++
		totalArticles += len(batch)

		for {
			err := external.WriteArticleBatch(gw.conn, batch, item.diskBytes)
			if err == nil {
				err = c.waitAck(ctx, gw.ackCh, gw.errCh)
			}
			if err == nil {
				break
			}
			if ctx.Err() != nil {
				return gw, ctx.Err()
			}
			if !c.failoverEnabled() {
				return gw, fmt.Errorf("error sending/waiting ACK for batch %d: %w", batchCount, err)
			}
			log.Printf("[Client] Gateway connection lost on batch %d for %s (%v). Failing over...", batchCount, gwInfo.ClientID, err)
			gw.close()
			var rErr error
			gw, rErr = c.reconnectGateway(ctx, gwInfo, false)
			if rErr != nil {
				return gw, fmt.Errorf("error waiting ACK for batch %d: %w", batchCount, rErr)
			}
		}

		if batchCount%200 == 0 {
			log.Printf("[Client] Progress: sent %d articles in %d batches...", totalArticles, batchCount)
		}
	}

	log.Printf("[Client] Sent %d articles in %d batches. Sending EndOfRecords...", totalArticles, batchCount)

	for {
		err := external.WriteEndOfRecords(gw.conn)
		if err == nil {
			err = c.waitAck(ctx, gw.ackCh, gw.errCh)
		}
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			return gw, ctx.Err()
		}
		if !c.failoverEnabled() {
			return gw, fmt.Errorf("error waiting ACK for EndOfRecords: %w", err)
		}
		log.Printf("[Client] Gateway connection lost on EndOfRecords for %s (%v). Failing over...", gwInfo.ClientID, err)
		gw.close()
		var rErr error
		gw, rErr = c.reconnectGateway(ctx, gwInfo, false)
		if rErr != nil {
			return gw, fmt.Errorf("error waiting ACK for EndOfRecords: %w", rErr)
		}
	}

	log.Printf("[Client] EndOfRecords acknowledged by Gateway")
	return gw, nil
}

func (c *Client) receiveLoop(ctx context.Context, conn net.Conn, ackCh chan<- struct{}, errCh chan<- error) {
	var loopErr error
	var endOfClientReceived bool

	defer func() {
		errCh <- loopErr
	}()

	reader := bufio.NewReaderSize(conn, 128*1024)

	for {
		msgType, err := external.ReadMsgType(reader)
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			if errors.Is(err, io.EOF) {
				if !endOfClientReceived {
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
			res, err := external.ReadResultQ1(reader)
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
			res, err := external.ReadResultQ2(reader)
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
			res, err := external.ReadResultQ3(reader)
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
			res, err := external.ReadResultQ4(reader)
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
			items, err := external.ReadResultQ4Top(reader)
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
			res, err := external.ReadResultQ5(reader)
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
			queryID, err := external.ReadEndOfQuery(reader)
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
