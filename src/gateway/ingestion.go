package main

import (
	"errors"
	"fmt"
	"io"
	"log"

	"tp-wikimedia/common/messageprotocol/external"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/model"
)

// IngestionHandler handles the incoming article stream from a client session.
type IngestionHandler struct {
	publisher      middleware.Middleware
	sourceID       string
	sessionManager *SessionManager
}

// NewIngestionHandler creates a new IngestionHandler instance. sourceID
// identifies this gateway in the EOF it forwards (for upstream deduplication
// at the parser stage).
func NewIngestionHandler(publisher middleware.Middleware, sourceID string, sm ...*SessionManager) *IngestionHandler {
	var mgr *SessionManager
	if len(sm) > 0 {
		mgr = sm[0]
	}
	return &IngestionHandler{publisher: publisher, sourceID: sourceID, sessionManager: mgr}
}

// HandleClientIngestion reads raw article batches from the client, transforms them
// from 19 fields to 7 columns, publishes them to RabbitMQ, and returns ACKs.
// It terminates when MsgEndOfRecords is received and forwarded as an EOF message
// announcing the total amount of batches published.
func (h *IngestionHandler) HandleClientIngestion(session *ClientSession, alreadySent int) error {
	if uint32(alreadySent) > session.SentBatches() {
		session.queriesMu.Lock()
		if uint32(alreadySent) > session.sentBatches {
			session.sentBatches = uint32(alreadySent)
		}
		session.queriesMu.Unlock()
	}

	reader := io.Reader(session.Conn)
	if session.Reader != nil {
		reader = session.Reader
	}

	for {
		if session.IsDraining() {
			if h.sessionManager != nil {
				h.sessionManager.SyncSession(session)
			}
			return io.EOF
		}

		msgType, err := external.ReadMsgType(reader)
		if err != nil {
			if errors.Is(err, io.EOF) || session.IsDraining() {
				log.Printf("[Gateway] Client %s closed/drained before EndOfRecords (sentBatches=%d)", session.ID, session.SentBatches())
				if h.sessionManager != nil {
					h.sessionManager.SyncSession(session)
				}
				return io.EOF
			}
			if h.sessionManager != nil {
				h.sessionManager.SyncSession(session)
			}
			return fmt.Errorf("error reading message type from client %s: %w", session.ID, err)
		}

		if !session.BeginBatch() {
			if h.sessionManager != nil {
				h.sessionManager.SyncSession(session)
			}
			return io.EOF
		}

		switch msgType {
		case external.MsgArticleBatch:
			rawArticles, batchDiskBytes, err := external.ReadArticleBatchWithProgress(reader)
			if err != nil {
				session.EndBatch()
				return fmt.Errorf("error reading article batch from client %s: %w", session.ID, err)
			}
			err = h.ProcessBatch(session, rawArticles, batchDiskBytes)
			session.EndBatch()
			if err != nil {
				return err
			}

		case external.MsgEndOfRecords:
			totalSent := session.SentBatches()
			log.Printf("[Gateway] Received EndOfRecords from client %s (totalSent=%d). Forwarding EOF to pipeline...", session.ID, totalSent)

			if !session.IsIngestionDone() {
				// Use a deterministic sourceID per client so parser deduplicates if re-sent
				eofSource := "gateway:" + session.ID
				eofMsg, err := inner.SerializeArticlesEOF(session.ID, eofSource, totalSent)
				if err != nil {
					session.EndBatch()
					return fmt.Errorf("error serializing EOF message for client %s: %w", session.ID, err)
				}

				if err := h.publisher.Send(*eofMsg); err != nil {
					session.EndBatch()
					return fmt.Errorf("error publishing EOF batch for client %s: %w", session.ID, err)
				}
				session.MarkIngestionDone()
				if h.sessionManager != nil {
					h.sessionManager.SyncSession(session)
				}
			}

			// Send ACK for EndOfRecords to confirm pipeline handoff
			err := session.WriteSafe(external.WriteAck)
			session.EndBatch()
			if err != nil {
				return fmt.Errorf("error sending ACK for EndOfRecords to client %s: %w", session.ID, err)
			}

			return nil

		default:
			session.EndBatch()
			return fmt.Errorf("unexpected message type %v during ingestion for client %s", msgType, session.ID)
		}
	}
}

// ProcessBatch projects raw articles to pipeline format, publishes to RabbitMQ, and returns an ACK to the client.
func (h *IngestionHandler) ProcessBatch(session *ClientSession, rawArticles []model.RawArticle, batchDiskBytes ...uint64) error {
	articles := make([]model.Article, len(rawArticles))
	for i := range rawArticles {
		articles[i] = rawArticles[i].ToArticle()
	}

	innerMsg, err := inner.SerializeArticlesBatch(session.ID, articles, false)
	if err != nil {
		return fmt.Errorf("error serializing article batch for client %s: %w", session.ID, err)
	}

	if err := h.publisher.Send(*innerMsg); err != nil {
		return fmt.Errorf("error publishing article batch for client %s: %w", session.ID, err)
	}

	if _, shouldSync := session.RecordBatchSent(batchDiskBytes...); shouldSync && h.sessionManager != nil {
		h.sessionManager.SyncSession(session)
	}

	if err := session.WriteSafe(external.WriteAck); err != nil {
		return fmt.Errorf("error sending ACK to client %s: %w", session.ID, err)
	}
	return nil
}
