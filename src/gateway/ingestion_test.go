package main

import (
	"net"
	"testing"

	"tp-wikimedia/common/messageprotocol/external"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware/middlewaretest"
	"tp-wikimedia/common/model"
	"tp-wikimedia/common/progress"
)

func newIngestionPipe(t *testing.T) (*middlewaretest.FakeMiddleware, *ClientSession, net.Conn) {
	t.Helper()
	publisher := middlewaretest.New()
	clientConn, serverConn := net.Pipe()
	t.Cleanup(func() {
		_ = clientConn.Close()
		_ = serverConn.Close()
	})
	return publisher, NewClientSession("gw1:c1", serverConn), clientConn
}

// readClientAck consumes the ACK the gateway writes after processing a batch or EOF.
func readClientAck(t *testing.T, conn net.Conn) {
	t.Helper()
	msgType, err := external.ReadMsgType(conn)
	if err != nil {
		t.Fatalf("reading client ACK: %v", err)
	}
	if msgType != external.MsgAck {
		t.Fatalf("message type = %v, want MsgAck", msgType)
	}
}

func TestIngestionBatchAckIncrementsProgress(t *testing.T) {
	publisher, session, clientConn := newIngestionPipe(t)
	handler := NewIngestionHandler(publisher, "gw1")

	before := progress.Processed()
	ackCh := make(chan struct{})
	go func() {
		defer close(ackCh)
		readClientAck(t, clientConn)
	}()

	raw := []model.RawArticle{{URL: "https://wiki/1", Name: "Article One"}}
	if err := handler.ProcessBatch(session, raw, 100); err != nil {
		t.Fatalf("ProcessBatch failed: %v", err)
	}
	<-ackCh

	if progress.Processed() != before+1 {
		t.Fatal("successful batch did not increment progress")
	}
	if sent := publisher.GetSent(); len(sent) != 1 {
		t.Fatalf("published batches = %d, want 1", len(sent))
	}
}

func TestIngestionBatchFailedPublishDoesNotIncrement(t *testing.T) {
	publisher, session, _ := newIngestionPipe(t)
	publisher.FailSends(1)
	handler := NewIngestionHandler(publisher, "gw1")

	before := progress.Processed()
	raw := []model.RawArticle{{URL: "https://wiki/1", Name: "Article One"}}
	if err := handler.ProcessBatch(session, raw, 100); err == nil {
		t.Fatal("expected publish failure, got nil")
	}
	if progress.Processed() != before {
		t.Fatal("failed publish must not increment progress")
	}
}

func TestIngestionBatchFailedClientWriteDoesNotIncrement(t *testing.T) {
	publisher, session, clientConn := newIngestionPipe(t)
	_ = clientConn.Close() // every gateway -> client write now fails
	handler := NewIngestionHandler(publisher, "gw1")

	before := progress.Processed()
	raw := []model.RawArticle{{URL: "https://wiki/1", Name: "Article One"}}
	if err := handler.ProcessBatch(session, raw, 100); err == nil {
		t.Fatal("expected client write failure, got nil")
	}
	if progress.Processed() != before {
		t.Fatal("failed client write must not increment progress")
	}
	if sent := publisher.GetSent(); len(sent) != 1 {
		t.Fatalf("published batches = %d, want 1 (publish precedes the ACK)", len(sent))
	}
}

func TestIngestionEOFAckIncrementsProgress(t *testing.T) {
	publisher, session, clientConn := newIngestionPipe(t)
	handler := NewIngestionHandler(publisher, "gw1")

	before := progress.Processed()
	ackCh := make(chan struct{})
	go func() {
		defer close(ackCh)
		readClientAck(t, clientConn)
	}()

	writeErr := make(chan error, 1)
	go func() {
		writeErr <- external.WriteEndOfRecords(clientConn, 0)
	}()

	if err := handler.HandleClientIngestion(session, 0); err != nil {
		t.Fatalf("HandleClientIngestion failed: %v", err)
	}
	if err := <-writeErr; err != nil {
		t.Fatalf("writing EndOfRecords: %v", err)
	}
	<-ackCh

	if progress.Processed() != before+1 {
		t.Fatal("successful EOF did not increment progress")
	}
	if sent := publisher.GetSent(); len(sent) != 1 {
		t.Fatalf("published EOFs = %d, want 1", len(sent))
	}
}

func TestIngestionEOFFailedPublishDoesNotIncrement(t *testing.T) {
	publisher, session, clientConn := newIngestionPipe(t)
	publisher.FailSends(1)
	handler := NewIngestionHandler(publisher, "gw1")

	before := progress.Processed()
	writeErr := make(chan error, 1)
	go func() {
		writeErr <- external.WriteEndOfRecords(clientConn, 0)
	}()

	if err := handler.HandleClientIngestion(session, 0); err == nil {
		t.Fatal("expected EOF publish failure, got nil")
	}
	if err := <-writeErr; err != nil {
		t.Fatalf("writing EndOfRecords: %v", err)
	}
	if progress.Processed() != before {
		t.Fatal("failed EOF publish must not increment progress")
	}
}

func TestIngestionEOFUsesAuthoritativeClientTotal(t *testing.T) {
	publisher, session, clientConn := newIngestionPipe(t)
	handler := NewIngestionHandler(publisher, "gw2")
	handler.SetParserQuantity(3)

	// Simulate gateway failover double-counting: gw1 counted 3, gw2 counted 3 (sum=6),
	// while the client actually only sent 5 distinct batches (batch 3 was retried).
	for range 3 {
		session.RecordBatchSentBy("gw1", 100)
		session.RecordBatchSentBy("gw2", 100)
	}
	if session.SentBatches() != 6 {
		t.Fatalf("setup SentBatches = %d, want 6", session.SentBatches())
	}

	ackCh := make(chan struct{})
	go func() {
		defer close(ackCh)
		readClientAck(t, clientConn)
	}()

	writeErr := make(chan error, 1)
	go func() {
		writeErr <- external.WriteEndOfRecords(clientConn, 5)
	}()

	if err := handler.HandleClientIngestion(session, int(session.SentBatches())); err != nil {
		t.Fatalf("HandleClientIngestion failed: %v", err)
	}
	if err := <-writeErr; err != nil {
		t.Fatalf("writing EndOfRecords: %v", err)
	}
	<-ackCh

	sent := publisher.GetSent()
	if len(sent) != 3 {
		t.Fatalf("published EOFs = %d, want 3", len(sent))
	}
	var totalExpected uint32
	for _, s := range sent {
		_, _, isEOF, expected, _, err := inner.DeserializeArticlesBatch(&s.Msg)
		if err != nil || !isEOF {
			t.Fatalf("DeserializeArticlesBatch failed: isEOF=%v err=%v", isEOF, err)
		}
		totalExpected += expected
	}
	if totalExpected != 5 {
		t.Fatalf("sum of parser expected batches = %d, want authoritative clientTotal 5", totalExpected)
	}
}
