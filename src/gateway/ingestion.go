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
	publisher middleware.Middleware
}

// NewIngestionHandler creates a new IngestionHandler instance.
func NewIngestionHandler(publisher middleware.Middleware) *IngestionHandler {
	return &IngestionHandler{publisher: publisher}
}

// HandleClientIngestion reads raw article batches from the client, transforms them
// from 19 fields to 7 columns, publishes them to RabbitMQ, and returns ACKs.
// It terminates when MsgEndOfRecords is received and forwarded as an EOF batch.
func (h *IngestionHandler) HandleClientIngestion(session *ClientSession) error {
	for {
		msgType, err := external.ReadMsgType(session.Conn)
		if err != nil {
			if errors.Is(err, io.EOF) {
				log.Printf("[Gateway] Client %s closed connection before EndOfRecords", session.ID)
				return err
			}
			return fmt.Errorf("error reading message type from client %s: %w", session.ID, err)
		}

		switch msgType {
		case external.MsgArticleBatch:
			rawArticles, err := external.ReadArticleBatch(session.Conn)
			if err != nil {
				return fmt.Errorf("error reading article batch from client %s: %w", session.ID, err)
			}
			if err := h.ProcessBatch(session, rawArticles); err != nil {
				return err
			}

		case external.MsgEndOfRecords:
			log.Printf("[Gateway] Received EndOfRecords from client %s. Forwarding EOF to pipeline...", session.ID)

			// Forward EOF batch to RabbitMQ
			eofMsg, err := inner.SerializeArticlesBatch(session.ID, nil, true)
			if err != nil {
				return fmt.Errorf("error serializing EOF batch for client %s: %w", session.ID, err)
			}

			if err := h.publisher.Send(*eofMsg); err != nil {
				return fmt.Errorf("error publishing EOF batch for client %s: %w", session.ID, err)
			}

			// Send ACK for EndOfRecords to confirm pipeline handoff
			if err := session.WriteSafe(external.WriteAck); err != nil {
				return fmt.Errorf("error sending ACK for EndOfRecords to client %s: %w", session.ID, err)
			}

			return nil

		default:
			return fmt.Errorf("unexpected message type %v during ingestion for client %s", msgType, session.ID)
		}
	}
}

// ProcessBatch projects raw articles to pipeline format, publishes to RabbitMQ, and returns an ACK to the client.
func (h *IngestionHandler) ProcessBatch(session *ClientSession, rawArticles []model.RawArticle) error {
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

	if err := session.WriteSafe(external.WriteAck); err != nil {
		return fmt.Errorf("error sending ACK to client %s: %w", session.ID, err)
	}
	return nil
}

