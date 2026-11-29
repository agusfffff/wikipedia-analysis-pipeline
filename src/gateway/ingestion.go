package main

import (
	"errors"
	"fmt"
	"io"
	"log"
	"strconv"

	"tp-wikimedia/common/messageprotocol/external"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/model"
	"tp-wikimedia/common/progress"
)

// IngestionHandler handles the incoming article stream from a client session.
type IngestionHandler struct {
	publisher      middleware.Middleware
	sourceID       string
	sessionManager *SessionManager
	parserQuantity int
}

// NewIngestionHandler creates a new IngestionHandler instance. sourceID
// identifies this gateway in the EOF it forwards (for upstream deduplication
// at the parser stage).
func NewIngestionHandler(publisher middleware.Middleware, sourceID string, sm ...*SessionManager) *IngestionHandler {
	var mgr *SessionManager
	if len(sm) > 0 {
		mgr = sm[0]
	}
	return &IngestionHandler{publisher: publisher, sourceID: sourceID, sessionManager: mgr, parserQuantity: 1}
}

// SetParserQuantity configures how many parser replicas exist so batches and EOFs
// are deterministically routed to each parser's exclusive queue.
func (h *IngestionHandler) SetParserQuantity(n int) {
	if n > 0 {
		h.parserQuantity = n
	}
}

// HandleClientIngestion reads raw article batches from the client, transforms them
// from 19 fields to 7 columns, publishes them to RabbitMQ, and returns ACKs.
// It terminates when MsgEndOfRecords is received and forwarded as an EOF message
// announcing the total amount of batches published.
func (h *IngestionHandler) HandleClientIngestion(session *ClientSession, alreadySent int) error {
	session.EnsureSentBatchesAtLeast(uint32(alreadySent))
	defer func() {
		if h.sessionManager != nil {
			h.sessionManager.SyncSession(session)
		}
	}()

	reader := io.Reader(session.Conn)
	if session.Reader != nil {
		reader = session.Reader
	}

	for {
		if session.IsDraining() {
			return io.EOF
		}

		msgType, err := external.ReadMsgType(reader)
		if err != nil {
			if errors.Is(err, io.EOF) || session.IsDraining() {
				log.Printf("[Gateway] Client %s closed/drained before EndOfRecords (sentBatches=%d)", session.ID, session.SentBatches())
				return io.EOF
			}
			return fmt.Errorf("error reading message type from client %s: %w", session.ID, err)
		}

		if !session.BeginBatch() {
			log.Printf("[Gateway] Client %s drained at batch boundary (sentBatches=%d)", session.ID, session.SentBatches())
			return io.EOF
		}

		switch msgType {
		case external.MsgArticleBatch:
			rawArticles, batchDiskBytes, batchSeq, err := external.ReadArticleBatchWithSeq(reader)
			if err != nil {
				session.EndBatch()
				return fmt.Errorf("error reading article batch from client %s: %w", session.ID, err)
			}
			err = h.ProcessBatchWithSeq(session, rawArticles, batchSeq, batchDiskBytes)
			session.EndBatch()
			if err != nil {
				return err
			}

		case external.MsgEndOfRecords:
			clientTotal, err := external.ReadEndOfRecords(reader)
			if err != nil {
				session.EndBatch()
				return fmt.Errorf("error reading EndOfRecords from client %s: %w", session.ID, err)
			}
			session.EnsureSentBatchesAtLeast(clientTotal)
			progress.Enter()

			if !session.IsIngestionDone() {
				totalSent := session.SentBatches()
				log.Printf("[Gateway] Received EndOfRecords from client %s (totalSent=%d). Forwarding EOF to pipeline...", session.ID, totalSent)

				// Use a deterministic sourceID per client so parser deduplicates if re-sent
				eofSource := "gateway:" + session.ID
				nParsers := h.parserQuantity
				if nParsers <= 0 {
					nParsers = 1
				}
				base := totalSent / uint32(nParsers)
				rem := totalSent % uint32(nParsers)
				for r := 1; r <= nParsers; r++ {
					expectedForR := base
					if uint32(r) <= rem {
						expectedForR++
					}
					eofMsg, err := inner.SerializeArticlesEOF(session.ID, eofSource, expectedForR)
					if err != nil {
						session.EndBatch()
						progress.Leave()
						return fmt.Errorf("error serializing EOF message for client %s: %w", session.ID, err)
					}
					if err := h.publisher.SendWithKey(*eofMsg, strconv.Itoa(r)); err != nil {
						session.EndBatch()
						progress.Leave()
						return fmt.Errorf("error publishing EOF batch for client %s: %w", session.ID, err)
					}
				}
				session.MarkIngestionDone()
				if h.sessionManager != nil {
					h.sessionManager.SyncSession(session)
				}
			}

			// Send ACK for EndOfRecords to confirm pipeline handoff
			err = session.WriteSafe(external.WriteAck)
			session.EndBatch()
			if err != nil {
				progress.Leave()
				return fmt.Errorf("error sending ACK for EndOfRecords to client %s: %w", session.ID, err)
			}
			progress.Complete()

			return nil

		default:
			session.EndBatch()
			return fmt.Errorf("unexpected message type %v during ingestion for client %s", msgType, session.ID)
		}
	}
}

// ProcessBatch projects raw articles to pipeline format, publishes to RabbitMQ, and returns an ACK to the client.
func (h *IngestionHandler) ProcessBatch(session *ClientSession, rawArticles []model.RawArticle, batchDiskBytes ...uint64) error {
	return h.ProcessBatchWithSeq(session, rawArticles, 0, batchDiskBytes...)
}

// ProcessBatchWithSeq projects raw articles with their client batchSeq, publishes to RabbitMQ, and returns an ACK.
func (h *IngestionHandler) ProcessBatchWithSeq(session *ClientSession, rawArticles []model.RawArticle, batchSeq uint32, batchDiskBytes ...uint64) error {
	progress.Enter()
	articles := make([]model.Article, len(rawArticles))
	for i := range rawArticles {
		articles[i] = rawArticles[i].ToArticle()
	}

	innerMsg, err := inner.SerializeArticlesBatch(session.ID, articles, false, batchSeq)
	if err != nil {
		progress.Leave()
		return fmt.Errorf("error serializing article batch for client %s: %w", session.ID, err)
	}

	target := 1
	if h.parserQuantity > 1 && batchSeq > 0 {
		target = int((batchSeq-1)%uint32(h.parserQuantity)) + 1
	}
	if err := h.publisher.SendWithKey(*innerMsg, strconv.Itoa(target)); err != nil {
		progress.Leave()
		return fmt.Errorf("error publishing article batch for client %s: %w", session.ID, err)
	}

	if _, shouldSync := session.RecordBatchSentBy(h.sourceID, batchDiskBytes...); shouldSync && h.sessionManager != nil {
		h.sessionManager.SyncSession(session)
	}

	if err := session.WriteSafe(external.WriteAck); err != nil {
		progress.Leave()
		return fmt.Errorf("error sending ACK to client %s: %w", session.ID, err)
	}
	progress.Complete()
	return nil
}
