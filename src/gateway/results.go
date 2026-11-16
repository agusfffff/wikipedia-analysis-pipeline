package main

import (
	"fmt"
	"io"
	"log"

	"tp-wikimedia/common/messageprotocol/external"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/model"
)

// ResultHandler routes query results from RabbitMQ to client TCP sockets.
type ResultHandler struct {
	sessionManager *SessionManager
}

// NewResultHandler creates a new ResultHandler instance.
func NewResultHandler(sm *SessionManager) *ResultHandler {
	return &ResultHandler{sessionManager: sm}
}

// ProcessResultMessage deserializes a query result from RabbitMQ and forwards it to the client.
func (h *ResultHandler) ProcessResultMessage(msg middleware.Message) error {
	clientID, queryID, isEnd, payload, err := inner.DeserializeQueryResult(&msg)
	if err != nil {
		return fmt.Errorf("error deserializing query result message: %w", err)
	}

	session, exists := h.sessionManager.Get(clientID)
	if !exists {
		return fmt.Errorf("client session %s is not active; requeueing result", clientID)
	}

	if isEnd {
		replicaID, total, err := inner.DeserializeQueryEnd(&msg)
		if err != nil {
			return fmt.Errorf("error deserializing query end: %w", err)
		}
		return h.handleQueryEnd(session, queryID, replicaID, total)
	}

	if len(payload) == 0 {
		return nil
	}

	// Direct passthrough of result bytes to the client socket
	err = session.WriteSafe(func(w io.Writer) error {
		_, writeErr := w.Write([]byte(payload))
		return writeErr
	})
	if err != nil {
		log.Printf("[Gateway] Failed to stream result to %s: %v. Removing session.", session.ID, err)
		h.sessionManager.Remove(session.ID)
		return err
	}

	return nil
}

func (h *ResultHandler) handleQueryEnd(session *ClientSession, queryID model.QueryID, replicaID, total int) error {
	alreadyCompleted, queryDone, allDone := session.CheckReplicaEnd(queryID, replicaID, total)
	if alreadyCompleted {
		return nil
	}

	if queryDone {
		// Deliver EndOfQuery (and EndOfClient if all 5 completed) to the client socket
		// BEFORE committing state and acking the RabbitMQ message, so a broken socket
		// requeues the triggering QueryEnd for the reconnected gateway.
		err := session.WriteSafe(func(w io.Writer) error {
			if err := external.WriteEndOfQuery(w, uint32(queryID)); err != nil {
				return err
			}
			if allDone {
				log.Printf("[Gateway] All 5 queries completed for client %s. Sending EndOfClient...", session.ID)
				return external.WriteEndOfClient(w)
			}
			return nil
		})
		if err != nil {
			h.sessionManager.Remove(session.ID)
			return err
		}
	}

	session.MarkReplicaEnded(queryID, replicaID, total)
	if h.sessionManager != nil {
		h.sessionManager.SyncSession(session)
	}

	if allDone {
		go func(s *ClientSession) {
			s.DeleteResultsQueue()
			h.sessionManager.Remove(s.ID)
		}(session)
	}

	return nil
}

// StartConsumingResults starts listening for query results using the unified middleware interface.
func (h *ResultHandler) StartConsumingResults(consumer middleware.Middleware) error {
	return consumer.StartConsuming(func(msg middleware.Message, ack func(), nack func()) {
		if err := h.ProcessResultMessage(msg); err != nil {
			log.Printf("[Gateway] Error processing result message: %v", err)
			nack()
			return
		}
		ack()
	})
}
