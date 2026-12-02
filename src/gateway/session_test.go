package main

import (
	"bytes"
	"net"
	"testing"

	"tp-wikimedia/common/messageprotocol/external"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
	"tp-wikimedia/common/model"
)

func TestQueryCompletesOnlyWhenEveryReplicaEnded(t *testing.T) {
	s := NewClientSession("c1", nil)

	if done, _ := s.MarkReplicaEnded(model.Query1, 1, 2); done {
		t.Fatal("query completed with 1 of 2 replicas ended")
	}
	if done, _ := s.MarkReplicaEnded(model.Query1, 2, 2); !done {
		t.Fatal("query not completed with 2 of 2 replicas ended")
	}
}

func TestRepeatedEndOfAReplicaCountsOnce(t *testing.T) {
	s := NewClientSession("c1", nil)

	s.MarkReplicaEnded(model.Query1, 1, 2)
	if done, _ := s.MarkReplicaEnded(model.Query1, 1, 2); done {
		t.Fatal("query completed with the same replica ending twice")
	}
}

func TestAllDoneAfterTheFiveQueries(t *testing.T) {
	s := NewClientSession("c1", nil)

	var allDone bool
	for q := model.Query1; q <= model.Query5; q++ {
		_, allDone = s.MarkReplicaEnded(q, 1, 1)
	}
	if !allDone {
		t.Fatal("allDone = false after the 5 queries completed")
	}
}

func TestResultHandlerRequeuesWhenClientNotConnected(t *testing.T) {
	sm := NewSessionManager()
	rh := NewResultHandler(sm)

	msg, err := inner.SerializeQueryResult("gw1:client_1", model.Query1, false, "payload")
	if err != nil {
		t.Fatalf("SerializeQueryResult failed: %v", err)
	}

	if err := rh.ProcessResultMessage(*msg); err == nil {
		t.Fatal("expected error (nack/requeue) when client session is not connected, got nil")
	}
}

func TestSessionClosePreservesQueueWhileDeleteRemovesIt(t *testing.T) {
	fakeConsumer := middlewaretest.New()
	s := NewClientSession("gw1:client_1", nil)
	s.SetResultsConsumer(fakeConsumer)

	// Normal Close (e.g., on gateway shutdown/disconnect) must not delete the queue
	if err := s.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if fakeConsumer.IsDeleted() {
		t.Fatal("Close() deleted the per-client results queue, want preserved for failover")
	}

	fakeConsumer2 := middlewaretest.New()
	s2 := NewClientSession("gw1:client_2", nil)
	s2.SetResultsConsumer(fakeConsumer2)
	s2.DeleteResultsQueue()
	if !fakeConsumer2.IsDeleted() {
		t.Fatal("DeleteResultsQueue() did not delete the per-client results queue")
	}

	fakeConsumer3 := middlewaretest.New()
	s3 := NewClientSession("gw1:client_3", nil)
	s3.SetResultsConsumer(fakeConsumer3)
	for _, q := range []model.QueryID{model.Query1, model.Query2, model.Query3, model.Query4, model.Query5} {
		s3.MarkReplicaEnded(q, 1, 1)
	}
	if err := s3.Close(); err != nil {
		t.Fatalf("Close after completion failed: %v", err)
	}
	if !fakeConsumer3.IsDeleted() {
		t.Fatal("Close() after AllQueriesCompleted() did not delete the per-client results queue")
	}
}

func TestSessionManagerPersistenceAndCrossGatewaySync(t *testing.T) {
	dir1 := t.TempDir()
	dir2 := t.TempDir()
	controlBus := middlewaretest.New()

	// Gateway 1 records 15 batches and replica 1 of 2 for Query1, then syncs
	sm1 := NewSessionManager()
	if err := sm1.EnablePersistence(dir1, controlBus); err != nil {
		t.Fatalf("EnablePersistence(sm1) failed: %v", err)
	}
	s1 := sm1.Register("gw1:c1", nil)
	for range 15 {
		s1.RecordBatchSent()
	}
	s1.MarkReplicaEnded(model.Query1, 1, 2)
	sm1.SyncSession(s1)

	// Verify Gateway 1 can recover from its own disk after restart
	sm1Recovered := NewSessionManager()
	if err := sm1Recovered.EnablePersistence(dir1, nil); err != nil {
		t.Fatalf("EnablePersistence(sm1Recovered) failed: %v", err)
	}
	s1Rec := sm1Recovered.Register("gw1:c1", nil)
	if s1Rec.SentBatches() != 15 {
		t.Fatalf("recovered SentBatches = %d, want 15", s1Rec.SentBatches())
	}

	// Verify Gateway 2 receives the broadcast over gateway_control and seamlessly
	// continues counting from replica 2 of 2 when the client fails over to Gateway 2
	sent := controlBus.GetSent()
	if len(sent) != 1 {
		t.Fatalf("expected 1 control broadcast, got %d", len(sent))
	}
	snap, err := DeserializeSessionSync(sent[0].Msg)
	if err != nil {
		t.Fatalf("DeserializeSessionSync failed: %v", err)
	}

	sm2 := NewSessionManager()
	if err := sm2.EnablePersistence(dir2, nil); err != nil {
		t.Fatalf("EnablePersistence(sm2) failed: %v", err)
	}
	sm2.ApplyRemoteSync(snap)

	// Client connects to Gateway 2 with same clientID "gw1:c1"
	s2 := sm2.Register("gw1:c1", nil)
	if s2.SentBatches() != 15 {
		t.Fatalf("failover session SentBatches = %d, want 15", s2.SentBatches())
	}
	// Now replica 2 of 2 for Query1 arrives at Gateway 2 -> Query1 must complete!
	queryDone, _ := s2.MarkReplicaEnded(model.Query1, 2, 2)
	if !queryDone {
		t.Fatal("expected Query1 to complete on Gateway 2 after receiving replica 2 of 2")
	}
}

func TestSessionManagerReservationAndRemainingLoad(t *testing.T) {
	sm := NewSessionManager()

	// 1. Router commits a 1000-byte reservation for gw1:c1 before client connects
	sm.ReserveClient("gw1:c1", 1000)
	rem, active := sm.RemainingLoad()
	if rem != 1000 || active != 1 {
		t.Fatalf("after ReserveClient: RemainingLoad = (%d, %d), want (1000, 1)", rem, active)
	}

	// 2. Client connects and sends a 400-byte batch -> remaining drops to 600
	s := sm.Register("gw1:c1", nil)
	s.RecordBatchSent(400)
	rem, active = sm.RemainingLoad()
	if rem != 600 || active != 1 {
		t.Fatalf("after 400-byte batch: RemainingLoad = (%d, %d), want (600, 1)", rem, active)
	}

	// 3. Client finishes ingestion -> remaining bytes drops to 0
	s.MarkIngestionDone()
	rem, active = sm.RemainingLoad()
	if rem != 0 || active != 1 {
		t.Fatalf("after MarkIngestionDone: RemainingLoad = (%d, %d), want (0, 1)", rem, active)
	}
}

func TestResultHandlerDeduplicatesSequencedResultBatchesAcrossFailover(t *testing.T) {
	controlBus := middlewaretest.New()
	sm1 := NewSessionManager()
	_ = sm1.EnablePersistence(t.TempDir(), controlBus)
	rh1 := NewResultHandler(sm1)

	c1, s1Conn := net.Pipe()
	defer c1.Close()
	defer s1Conn.Close()

	var payloadBuf bytes.Buffer
	_ = external.WriteResultQ1(&payloadBuf, &model.Q1Result{URL: "https://wiki/1", DateModified: "2020-01-01"})

	msg, err := inner.SerializeQueryResultWithSeq("gw1:c1", model.Query1, 2, 5, false, payloadBuf.String())
	if err != nil {
		t.Fatalf("SerializeQueryResultWithSeq failed: %v", err)
	}

	sm1.Register("gw1:c1", s1Conn)

	readErrCh := make(chan error, 1)
	go func() {
		mt, err := external.ReadMsgType(c1)
		if err != nil || mt != external.MsgResultBatch {
			readErrCh <- err
			return
		}
		qid, pid, seq, _, err := external.ReadResultBatch(c1)
		if err != nil || qid != uint32(model.Query1) || pid != 2 || seq != 5 {
			readErrCh <- err
			return
		}
		readErrCh <- nil
	}()

	// First delivery writes MsgResultBatch and broadcasts sync
	if err := rh1.ProcessResultMessage(*msg); err != nil {
		t.Fatalf("first ProcessResultMessage failed: %v", err)
	}
	if err := <-readErrCh; err != nil {
		t.Fatalf("client pipe read failed: %v", err)
	}

	// Duplicate delivery on same gateway is skipped without writing to socket
	if err := rh1.ProcessResultMessage(*msg); err != nil {
		t.Fatalf("duplicate ProcessResultMessage failed: %v", err)
	}

	// Simulate failover to Gateway 2 receiving the control sync
	sent := controlBus.GetSent()
	if len(sent) == 0 {
		t.Fatal("expected gateway_control sync after result batch delivery")
	}
	snap, err := DeserializeSessionSync(sent[len(sent)-1].Msg)
	if err != nil {
		t.Fatalf("DeserializeSessionSync failed: %v", err)
	}

	sm2 := NewSessionManager()
	_ = sm2.EnablePersistence(t.TempDir(), nil)
	sm2.ApplyRemoteSync(snap)
	rh2 := NewResultHandler(sm2)

	c2, s2Conn := net.Pipe()
	defer c2.Close()
	defer s2Conn.Close()
	sm2.Register("gw1:c1", s2Conn)

	// Redelivery on Gateway 2 must also be skipped without writing to s2Conn!
	if err := rh2.ProcessResultMessage(*msg); err != nil {
		t.Fatalf("failover duplicate ProcessResultMessage failed: %v", err)
	}
}

func TestAbortClientBroadcastsToAllParsersAndDropsState(t *testing.T) {
	articlesProd := middlewaretest.New()
	resultsCons := middlewaretest.New()
	controlBus := middlewaretest.New()

	srv := NewServerWithFactory(Config{
		GatewayID:      "gw1",
		ParserQuantity: 3,
	}, articlesProd, func(_ string) (middleware.Middleware, error) {
		return resultsCons, nil
	})
	dir := t.TempDir()
	if err := srv.sessionManager.EnablePersistence(dir, controlBus); err != nil {
		t.Fatalf("EnablePersistence failed: %v", err)
	}

	cConn, sConn := net.Pipe()
	defer cConn.Close()
	defer sConn.Close()

	sess := srv.sessionManager.Register("gw1:c_abort", sConn)
	sess.SetResultsConsumer(resultsCons)
	srv.sessionManager.SyncSession(sess)

	// AbortClient must delete results queue, drop disk state, broadcast sync, and send MsgClientAbort to 1..3
	srv.AbortClient("gw1:c_abort")

	if !resultsCons.IsDeleted() {
		t.Fatal("expected results consumer queue to be deleted on abort")
	}
	if _, ok := srv.sessionManager.Get("gw1:c_abort"); ok {
		t.Fatal("expected aborted session to be removed")
	}
	if !srv.sessionManager.IsAborted("gw1:c_abort") {
		t.Fatal("expected IsAborted to be true")
	}

	sent := articlesProd.GetSent()
	if len(sent) != 3 {
		t.Fatalf("expected 3 MsgClientAbort messages (one per parser), got %d", len(sent))
	}
	for i, s := range sent {
		if s.Key != string(rune('1'+i)) {
			t.Fatalf("expected routing key %d, got %q", i+1, s.Key)
		}
		cid, err := inner.DeserializeClientAbort(&s.Msg)
		if err != nil || cid != "gw1:c_abort" {
			t.Fatalf("unexpected ClientAbort payload: cid=%q err=%v", cid, err)
		}
	}

	// Second call is a no-op (idempotent)
	srv.AbortClient("gw1:c_abort")
	if len(articlesProd.GetSent()) != 3 {
		t.Fatalf("expected idempotent AbortClient, got %d messages", len(articlesProd.GetSent()))
	}

	// Stray result message for aborted client should be discarded (nil error, acked)
	resMsg, err := inner.SerializeQueryResult("gw1:c_abort", model.Query1, false, "late-payload")
	if err != nil {
		t.Fatalf("SerializeQueryResult failed: %v", err)
	}
	if err := srv.resultHandler.ProcessResultMessage(*resMsg); err != nil {
		t.Fatalf("expected nil (discard) for aborted client result, got %v", err)
	}
}

func TestSupersededSessionDisconnectDoesNotAbortLiveSession(t *testing.T) {
	articlesProd := middlewaretest.New()
	resultsCons1 := middlewaretest.New()
	resultsCons2 := middlewaretest.New()
	var call int
	srv := NewServerWithFactory(Config{
		GatewayID:      "gw1",
		ParserQuantity: 2,
	}, articlesProd, func(_ string) (middleware.Middleware, error) {
		call++
		if call == 1 {
			return resultsCons1, nil
		}
		return resultsCons2, nil
	})

	c1, s1 := net.Pipe()
	defer c1.Close()
	defer s1.Close()

	done1 := make(chan struct{})
	go func() {
		defer close(done1)
		srv.handleClient(s1)
	}()

	if err := external.WriteClientHandshake(c1, "gw1:c_reconn"); err != nil {
		t.Fatalf("handshake 1 failed: %v", err)
	}
	if msgType, err := external.ReadMsgType(c1); err != nil || msgType != external.MsgAck {
		t.Fatalf("handshake 1 ack: type=%v err=%v", msgType, err)
	}

	// Second connection with the same clientID supersedes session 1
	c2, s2 := net.Pipe()
	defer c2.Close()
	defer s2.Close()

	done2 := make(chan struct{})
	go func() {
		defer close(done2)
		srv.handleClient(s2)
	}()

	if err := external.WriteClientHandshake(c2, "gw1:c_reconn"); err != nil {
		t.Fatalf("handshake 2 failed: %v", err)
	}
	if msgType, err := external.ReadMsgType(c2); err != nil || msgType != external.MsgAck {
		t.Fatalf("handshake 2 ack: type=%v err=%v", msgType, err)
	}

	// Wait for superseded handler 1 to finish its cleanup path
	<-done1

	if srv.sessionManager.IsAborted("gw1:c_reconn") {
		t.Fatal("superseded session disconnect wrongly aborted live reconnected client")
	}
	if _, ok := srv.sessionManager.Get("gw1:c_reconn"); !ok {
		t.Fatal("live reconnected session was wrongly removed")
	}
	if len(articlesProd.GetSent()) != 0 {
		t.Fatalf("expected 0 ClientAbort messages, got %d", len(articlesProd.GetSent()))
	}

	// Clean up handler 2
	srv.Shutdown()
	_ = c2.Close()
	<-done2
}

func TestFinishedClientFailoverReceivesEndOfClientAndIgnoresStaleSync(t *testing.T) {
	sm := NewSessionManager()
	if err := sm.EnablePersistence(t.TempDir(), nil); err != nil {
		t.Fatalf("EnablePersistence failed: %v", err)
	}

	// Peer gateway broadcasts Finished=true
	sm.ApplyRemoteSync(PersistedSession{
		ClientID: "gw1:c_done",
		Finished: true,
	})
	if !sm.IsFinished("gw1:c_done") {
		t.Fatal("expected IsFinished to be true after remote Finished sync")
	}

	// Stale/duplicated intermediate sync (Finished=false) must NOT resurrect history
	sm.ApplyRemoteSync(PersistedSession{
		ClientID:    "gw1:c_done",
		SentBatches: 10,
		Finished:    false,
	})

	// Reconnecting client must immediately see AllQueriesCompleted()==true
	sess := sm.Register("gw1:c_done", nil)
	if !sess.AllQueriesCompleted() {
		t.Fatal("expected reconnecting finished client to have AllQueriesCompleted()==true")
	}

	// Late duplicate result after session removal must be discarded (nil error)
	sm.Remove("gw1:c_done")
	rh := NewResultHandler(sm)
	resMsg, err := inner.SerializeQueryResult("gw1:c_done", model.Query1, false, "late-dup")
	if err != nil {
		t.Fatalf("SerializeQueryResult failed: %v", err)
	}
	if err := rh.ProcessResultMessage(*resMsg); err != nil {
		t.Fatalf("expected nil (discard) for late result of finished client, got %v", err)
	}
}
