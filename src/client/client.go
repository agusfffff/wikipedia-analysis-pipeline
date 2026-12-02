package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"sort"
	"strings"
	"sync"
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

type queryTiming struct {
	completedAt time.Time
	elapsed     time.Duration
}

// Client coordinates discovering the Gateway, streaming article datasets,
// and receiving query results concurrently over a full-duplex TCP connection.
type Client struct {
	cfg               Config
	reader            DatasetReader
	writer            *ResultWriter
	seenResultMu      sync.Mutex
	seenResultBatches map[uint64]map[uint32]struct{}
	timingMu          sync.Mutex
	startedAt         time.Time
	ingestionDoneAt   time.Time
	queryTimings      map[uint32]queryTiming
}

// NewClient creates a new Client instance.
func NewClient(cfg Config, reader DatasetReader, writer *ResultWriter) *Client {
	return &Client{
		cfg:               cfg,
		reader:            reader,
		writer:            writer,
		seenResultBatches: make(map[uint64]map[uint32]struct{}),
		queryTimings:      make(map[uint32]queryTiming),
	}
}

func formatDuration(d time.Duration) string {
	if d < 0 {
		d = 0
	}
	return d.Round(time.Millisecond).String()
}

func (c *Client) markStarted(at time.Time) {
	c.timingMu.Lock()
	defer c.timingMu.Unlock()
	c.startedAt = at
	c.ingestionDoneAt = time.Time{}
	c.queryTimings = make(map[uint32]queryTiming)
}

func (c *Client) markIngestionDone(at time.Time) time.Duration {
	c.timingMu.Lock()
	defer c.timingMu.Unlock()
	if c.startedAt.IsZero() {
		c.startedAt = at
	}
	c.ingestionDoneAt = at
	return at.Sub(c.startedAt)
}

func (c *Client) recordQueryCompletion(queryID uint32, at time.Time) (time.Duration, bool) {
	c.timingMu.Lock()
	defer c.timingMu.Unlock()
	if c.queryTimings == nil {
		c.queryTimings = make(map[uint32]queryTiming)
	}
	if prev, exists := c.queryTimings[queryID]; exists {
		return prev.elapsed, false
	}
	if c.startedAt.IsZero() {
		c.startedAt = at
	}
	elapsed := at.Sub(c.startedAt)
	if elapsed < 0 {
		elapsed = 0
	}
	c.queryTimings[queryID] = queryTiming{
		completedAt: at,
		elapsed:     elapsed,
	}
	return elapsed, true
}

func (c *Client) formatTimingSummary(clientID string, finishedAt time.Time) string {
	c.timingMu.Lock()
	defer c.timingMu.Unlock()

	var total time.Duration
	if !c.startedAt.IsZero() {
		total = finishedAt.Sub(c.startedAt)
	}
	var ingestion time.Duration
	if !c.startedAt.IsZero() && !c.ingestionDoneAt.IsZero() {
		ingestion = c.ingestionDoneAt.Sub(c.startedAt)
	}

	ids := make([]int, 0, len(c.queryTimings))
	for qid := range c.queryTimings {
		ids = append(ids, int(qid))
	}
	sort.Ints(ids)

	var sb strings.Builder
	fmt.Fprintf(&sb, "[Client] Query duration summary for client %s (total: %s, ingestion: %s):",
		clientID, formatDuration(total), formatDuration(ingestion))
	for _, qid := range ids {
		t := c.queryTimings[uint32(qid)]
		fmt.Fprintf(&sb, "\n  Q%d: %s (completed at %s)",
			qid, formatDuration(t.elapsed), t.completedAt.Format("15:04:05.000"))
	}
	return sb.String()
}

// markResultBatchSeen returns true if (queryID, producerID, seqNum) has not been
// seen before (recording it), or false if it is a duplicate redelivery.
func (c *Client) markResultBatchSeen(queryID, producerID, seqNum uint32) bool {
	if seqNum == 0 {
		return true
	}
	key := (uint64(queryID) << 32) | uint64(producerID)
	c.seenResultMu.Lock()
	defer c.seenResultMu.Unlock()
	if c.seenResultBatches == nil {
		c.seenResultBatches = make(map[uint64]map[uint32]struct{})
	}
	if _, dup := c.seenResultBatches[key][seqNum]; dup {
		return false
	}
	if c.seenResultBatches[key] == nil {
		c.seenResultBatches[key] = make(map[uint32]struct{})
	}
	c.seenResultBatches[key][seqNum] = struct{}{}
	return true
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

func (c *Client) remainingBytes(consumedBytes uint64, afterIngestion bool) uint64 {
	if afterIngestion || consumedBytes >= c.cfg.EstimatedBytes {
		return 0
	}
	return c.cfg.EstimatedBytes - consumedBytes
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
	c.markStarted(time.Now())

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
	var sentBatches uint32
	gw, sentBatches, err = c.streamDataset(ctx, gwInfo, gw)
	if err != nil {
		return fmt.Errorf("streaming dataset failed: %w", err)
	}
	ingestionDur := c.markIngestionDone(time.Now())
	log.Printf("[Client] Finished streaming dataset for client %s (ingestion: %s). Awaiting query results...", gwInfo.ClientID, formatDuration(ingestionDur))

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
				log.Print(c.formatTimingSummary(gwInfo.ClientID, time.Now()))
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
			gw, err = c.reconnectGateway(ctx, gwInfo, 0, true, sentBatches)
			if err != nil {
				return fmt.Errorf("error during query results reception: %w", err)
			}
		}
	}
}

func (c *Client) rediscoverGateway(ctx context.Context, gwInfo *GatewayInfo, remainingBytes uint64) error {
	if c.cfg.RouterHost == "" {
		return nil
	}
	rediscoverCfg := c.cfg
	rediscoverCfg.ClientID = gwInfo.ClientID
	rediscoverCfg.EstimatedBytes = remainingBytes
	nextInfo, err := DiscoverGatewayWithContext(ctx, rediscoverCfg)
	if err != nil {
		return err
	}
	*gwInfo = *nextInfo
	return nil
}

func (c *Client) connectInitialGateway(ctx context.Context, gwInfo *GatewayInfo) (*gatewayConn, error) {
	var conn net.Conn
	var err error
	for attempt := 1; ; attempt++ {
		conn, err = dialAnyGateway(ctx, gatewayAddrs(gwInfo))
		if err == nil {
			break
		}
		if attempt%2 == 0 {
			_ = c.rediscoverGateway(ctx, gwInfo, c.cfg.EstimatedBytes)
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

	gw, err := c.startGatewaySession(ctx, conn, gwInfo.ClientID, false, 0)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	log.Printf("[Client] Handshake acknowledged by Gateway for client %s", gwInfo.ClientID)
	return gw, nil
}

func (c *Client) startGatewaySession(ctx context.Context, conn net.Conn, clientID string, afterIngestion bool, sentBatches uint32) (*gatewayConn, error) {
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
		if err := external.WriteEndOfRecords(conn, sentBatches); err != nil {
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

func (c *Client) reconnectGateway(ctx context.Context, gwInfo *GatewayInfo, remainingBytes uint64, afterIngestion bool, sentBatches uint32) (*gatewayConn, error) {
	maxRetries, retryDelay := c.reconnectSettings()
	var lastErr error

	for attempt := 1; attempt <= maxRetries; attempt++ {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}

		if err := c.rediscoverGateway(ctx, gwInfo, remainingBytes); err != nil {
			lastErr = err
		} else if conn, err := dialAnyGateway(ctx, gatewayAddrs(gwInfo)); err != nil {
			lastErr = err
		} else {
			gw, hErr := c.startGatewaySession(ctx, conn, gwInfo.ClientID, afterIngestion, sentBatches)
			if hErr == nil {
				log.Printf("[Client] Reconnected client %s to Gateway %s:%d (attempt %d, remainingBytes=%d)",
					gwInfo.ClientID, gwInfo.Host, gwInfo.Port, attempt, remainingBytes)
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

func (c *Client) sendWithFailover(
	ctx context.Context,
	gwInfo *GatewayInfo,
	gw *gatewayConn,
	remainingBytes uint64,
	opDesc string,
	writeFn func(net.Conn) error,
) (*gatewayConn, error) {
	for {
		err := writeFn(gw.conn)
		if err == nil {
			err = c.waitAck(ctx, gw.ackCh, gw.errCh)
		}
		if err == nil {
			return gw, nil
		}
		if ctx.Err() != nil {
			return gw, ctx.Err()
		}
		if !c.failoverEnabled() {
			return gw, fmt.Errorf("error waiting ACK for %s: %w", opDesc, err)
		}
		log.Printf("[Client] Gateway connection lost on %s for %s (%v). Failing over...", opDesc, gwInfo.ClientID, err)
		gw.close()
		var rErr error
		gw, rErr = c.reconnectGateway(ctx, gwInfo, remainingBytes, false, 0)
		if rErr != nil {
			return gw, fmt.Errorf("error waiting ACK for %s: %w", opDesc, rErr)
		}
	}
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

func (c *Client) streamDataset(ctx context.Context, gwInfo *GatewayInfo, gw *gatewayConn) (*gatewayConn, uint32, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	batchCount := 0
	totalArticles := 0
	var consumedBytes uint64

	// Prefetch channel with capacity 1: concurrently reads and decompresses the next batch
	// from disk while the current batch is being sent and waiting for ACK from the Gateway.
	prefetchCh := make(chan rawBatchResult, 1)
	var prefetchWG sync.WaitGroup
	prefetchWG.Add(1)

	go func() {
		defer prefetchWG.Done()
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
	defer func() {
		cancel()
		for range prefetchCh {
		}
		prefetchWG.Wait()
	}()

	for item := range prefetchCh {
		if item.err != nil {
			return gw, uint32(batchCount), fmt.Errorf("error reading batch from dataset: %w", item.err)
		}
		batch := item.batch
		batchCount++
		totalArticles += len(batch)

		var err error
		gw, err = c.sendWithFailover(
			ctx,
			gwInfo,
			gw,
			c.remainingBytes(consumedBytes, false),
			fmt.Sprintf("batch %d", batchCount),
			func(conn net.Conn) error {
				return external.WriteArticleBatchWithSeq(conn, uint32(batchCount), batch, item.diskBytes)
			},
		)
		if err != nil {
			return gw, uint32(batchCount), err
		}
		consumedBytes += item.diskBytes

		if batchCount%200 == 0 {
			log.Printf("[Client] Progress: sent %d articles in %d batches...", totalArticles, batchCount)
		}
	}

	log.Printf("[Client] Sent %d articles in %d batches. Sending EndOfRecords...", totalArticles, batchCount)

	var err error
	gw, err = c.sendWithFailover(ctx, gwInfo, gw, 0, "EndOfRecords", func(conn net.Conn) error {
		return external.WriteEndOfRecords(conn, uint32(batchCount))
	})
	if err != nil {
		return gw, uint32(batchCount), err
	}

	log.Printf("[Client] EndOfRecords acknowledged by Gateway")
	return gw, uint32(batchCount), nil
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

		case external.MsgResultBatch:
			queryID, producerID, seqNum, payload, err := external.ReadResultBatch(reader)
			if err != nil {
				loopErr = fmt.Errorf("failed to read result batch: %w", err)
				return
			}
			if !c.markResultBatchSeen(queryID, producerID, seqNum) {
				continue
			}
			pr := bytes.NewReader(payload)
			for pr.Len() > 0 {
				innerType, err := external.ReadMsgType(pr)
				if err != nil {
					loopErr = fmt.Errorf("failed to read inner result type: %w", err)
					return
				}
				if err := c.dispatchResultPacket(innerType, pr); err != nil {
					loopErr = err
					return
				}
			}

		case external.MsgResultQ1, external.MsgResultQ2, external.MsgResultQ3, external.MsgResultQ4, external.MsgResultQ4Top, external.MsgResultQ5:
			if err := c.dispatchResultPacket(msgType, reader); err != nil {
				loopErr = err
				return
			}

		case external.MsgEndOfQuery:
			queryID, err := external.ReadEndOfQuery(reader)
			if err != nil {
				loopErr = fmt.Errorf("failed to read EndOfQuery: %w", err)
				return
			}
			now := time.Now()
			if elapsed, first := c.recordQueryCompletion(queryID, now); first {
				log.Printf("[Client] Query %d completed at %s (duration: %s)", queryID, now.Format("15:04:05.000"), formatDuration(elapsed))
			}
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

func (c *Client) dispatchResultPacket(msgType external.MsgType, reader io.Reader) error {
	switch msgType {
	case external.MsgResultQ1:
		res, err := external.ReadResultQ1(reader)
		if err != nil {
			return fmt.Errorf("failed to read Q1 result: %w", err)
		}
		if c.writer != nil {
			if err := c.writer.WriteQ1(res); err != nil {
				return fmt.Errorf("failed to write Q1 result: %w", err)
			}
		}

	case external.MsgResultQ2:
		res, err := external.ReadResultQ2(reader)
		if err != nil {
			return fmt.Errorf("failed to read Q2 result: %w", err)
		}
		if c.writer != nil {
			if err := c.writer.WriteQ2(res); err != nil {
				return fmt.Errorf("failed to write Q2 result: %w", err)
			}
		}

	case external.MsgResultQ3:
		res, err := external.ReadResultQ3(reader)
		if err != nil {
			return fmt.Errorf("failed to read Q3 result: %w", err)
		}
		if c.writer != nil {
			if err := c.writer.WriteQ3(res); err != nil {
				return fmt.Errorf("failed to write Q3 result: %w", err)
			}
		}

	case external.MsgResultQ4:
		res, err := external.ReadResultQ4(reader)
		if err != nil {
			return fmt.Errorf("failed to read Q4 result: %w", err)
		}
		if c.writer != nil {
			if err := c.writer.WriteQ4(res); err != nil {
				return fmt.Errorf("failed to write Q4 result: %w", err)
			}
		}

	case external.MsgResultQ4Top:
		items, err := external.ReadResultQ4Top(reader)
		if err != nil {
			return fmt.Errorf("failed to read Q4Top results: %w", err)
		}
		if c.writer != nil {
			if err := c.writer.WriteQ4Top(items); err != nil {
				return fmt.Errorf("failed to write Q4Top results: %w", err)
			}
		}

	case external.MsgResultQ5:
		res, err := external.ReadResultQ5(reader)
		if err != nil {
			return fmt.Errorf("failed to read Q5 result: %w", err)
		}
		if c.writer != nil {
			if err := c.writer.WriteQ5(res); err != nil {
				return fmt.Errorf("failed to write Q5 result: %w", err)
			}
		}

	default:
		return fmt.Errorf("unexpected result message type %v", msgType)
	}
	return nil
}
