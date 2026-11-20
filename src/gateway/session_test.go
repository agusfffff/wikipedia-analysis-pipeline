package main

import (
	"testing"

	"tp-wikimedia/common/messageprotocol/inner"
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
