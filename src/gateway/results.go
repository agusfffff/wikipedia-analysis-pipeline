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
	onAbort        func(string)
}

// NewResultHandler creates a new ResultHandler instance.
func NewResultHandler(sm *SessionManager) *ResultHandler {
	return &ResultHandler{sessionManager: sm}
}

// SetAbortHandler registers a callback invoked when a socket write fails on a
// non-draining session (meaning the client itself disconnected).
func (h *ResultHandler) SetAbortHandler(fn func(string)) {
	h.onAbort = fn
}

// ProcessResultMessage deserializes a query result from RabbitMQ and forwards it to the client.
func (h *ResultHandler) ProcessResultMessage(msg middleware.Message) error {
	clientID, queryID, producerID, seqNum, isEnd, payload, err := inner.DeserializeQueryResultWithSeq(&msg)
	if err != nil {
		return fmt.Errorf("error deserializing query result message: %w", err)
	}

	session, exists := h.sessionManager.Get(clientID)
	if !exists {
		if h.sessionManager.IsAborted(clientID) || h.sessionManager.IsFinished(clientID) {
			return nil
		}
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

	if session.IsResultBatchDelivered(queryID, producerID, seqNum) {
		return nil
	}

	err = session.WriteSafe(func(w io.Writer) error {
		if seqNum > 0 {
			return external.WriteResultBatch(w, uint32(queryID), uint32(producerID), seqNum, []byte(payload))
		}
		// Unsequenced legacy payload passthrough
		_, writeErr := w.Write([]byte(payload))
		return writeErr
	})
	if err != nil {
		log.Printf("[Gateway] Failed to stream result to %s: %v. Removing session.", session.ID, err)
		if h.onAbort != nil && !session.AllQueriesCompleted() && !session.IsDraining() {
			h.onAbort(session.ID)
		} else {
			h.sessionManager.Remove(session.ID)
		}
		return err
	}

	if seqNum > 0 {
		session.MarkResultBatchDelivered(queryID, producerID, seqNum)
		if h.sessionManager != nil {
			h.sessionManager.SyncSession(session)
		}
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
			if h.onAbort != nil && !session.AllQueriesCompleted() && !session.IsDraining() {
				h.onAbort(session.ID)
			} else {
				h.sessionManager.Remove(session.ID)
			}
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
