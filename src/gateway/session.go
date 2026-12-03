package main

import (
	"bufio"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"tp-wikimedia/common/binio"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/model"
	"tp-wikimedia/common/state"
)

// sessionFlushEvery is how many sent batches trigger persisting the session.
const sessionFlushEvery uint32 = 1

// PersistedSession holds the serializable progress of a client session across
// gateway restarts and cross-gateway failovers.
type PersistedSession struct {
	ClientID                string
	SentBatches             uint32
	BatchesByGateway        map[string]uint32
	EstimatedBytes          uint64
	ProcessedBytes          uint64
	ProcessedBytesByGateway map[string]uint64
	IngestionDone           bool
	Finished                bool
	Aborted                 bool
	CompletedQueries        map[model.QueryID]bool
	EndedReplicas           map[model.QueryID]map[int]bool
	DeliveredResultBatches  map[uint64]map[uint32]bool
}

func newPersistedSession(clientID string) PersistedSession {
	return PersistedSession{
		ClientID:                clientID,
		BatchesByGateway:        make(map[string]uint32),
		ProcessedBytesByGateway: make(map[string]uint64),
		CompletedQueries:        make(map[model.QueryID]bool),
		EndedReplicas:           make(map[model.QueryID]map[int]bool),
		DeliveredResultBatches:  make(map[uint64]map[uint32]bool),
	}
}

// Clone returns a deep copy of p.
func (p PersistedSession) Clone() PersistedSession {
	out := newPersistedSession(p.ClientID)
	out.Merge(p)
	return out
}

// Merge monotonically merges other into p using per-gateway G-Counters so concurrent
// or delayed syncs across failovers never lose batch or byte increments.
func (p *PersistedSession) Merge(other PersistedSession) {
	if other.ClientID != "" {
		p.ClientID = other.ClientID
	}
	if p.BatchesByGateway == nil {
		p.BatchesByGateway = make(map[string]uint32, len(other.BatchesByGateway))
	}
	for gw, count := range other.BatchesByGateway {
		if count > p.BatchesByGateway[gw] {
			p.BatchesByGateway[gw] = count
		}
	}
	var sumBatches uint32
	for _, count := range p.BatchesByGateway {
		sumBatches += count
	}
	if other.SentBatches > p.SentBatches {
		p.SentBatches = other.SentBatches
	}
	if sumBatches > p.SentBatches {
		p.SentBatches = sumBatches
	}

	if other.EstimatedBytes > p.EstimatedBytes {
		p.EstimatedBytes = other.EstimatedBytes
	}

	if p.ProcessedBytesByGateway == nil {
		p.ProcessedBytesByGateway = make(map[string]uint64, len(other.ProcessedBytesByGateway))
	}
	for gw, b := range other.ProcessedBytesByGateway {
		if b > p.ProcessedBytesByGateway[gw] {
			p.ProcessedBytesByGateway[gw] = b
		}
	}
	var sumBytes uint64
	for _, b := range p.ProcessedBytesByGateway {
		sumBytes += b
	}
	if other.ProcessedBytes > p.ProcessedBytes {
		p.ProcessedBytes = other.ProcessedBytes
	}
	if sumBytes > p.ProcessedBytes {
		p.ProcessedBytes = sumBytes
	}

	if other.IngestionDone {
		p.IngestionDone = true
	}
	if other.Finished {
		p.Finished = true
	}
	if other.Aborted {
		p.Aborted = true
	}
	if p.CompletedQueries == nil {
		p.CompletedQueries = make(map[model.QueryID]bool, len(other.CompletedQueries))
	}
	for qid, done := range other.CompletedQueries {
		if done {
			p.CompletedQueries[qid] = true
		}
	}
	if p.EndedReplicas == nil {
		p.EndedReplicas = make(map[model.QueryID]map[int]bool, len(other.EndedReplicas))
	}
	for qid, reps := range other.EndedReplicas {
		if p.EndedReplicas[qid] == nil {
			p.EndedReplicas[qid] = make(map[int]bool, len(reps))
		}
		for r, v := range reps {
			if v {
				p.EndedReplicas[qid][r] = true
			}
		}
	}
	if p.DeliveredResultBatches == nil {
		p.DeliveredResultBatches = make(map[uint64]map[uint32]bool, len(other.DeliveredResultBatches))
	}
	for prodKey, seqs := range other.DeliveredResultBatches {
		if p.DeliveredResultBatches[prodKey] == nil {
			p.DeliveredResultBatches[prodKey] = make(map[uint32]bool, len(seqs))
		}
		for seq, v := range seqs {
			if v {
				p.DeliveredResultBatches[prodKey][seq] = true
			}
		}
	}
}

func encodePersistedSession(w *state.Writer, p PersistedSession) {
	w.WriteString(p.ClientID)
	w.WriteUint32(p.SentBatches)
	w.WriteUint64(p.EstimatedBytes)
	w.WriteUint64(p.ProcessedBytes)
	w.WriteBool(p.IngestionDone)
	w.WriteBool(p.Finished)
	w.WriteBool(p.Aborted)

	w.WriteUint32(uint32(len(p.CompletedQueries)))
	for qid, done := range p.CompletedQueries {
		w.WriteUint32(uint32(qid))
		w.WriteBool(done)
	}

	w.WriteUint32(uint32(len(p.EndedReplicas)))
	for qid, reps := range p.EndedReplicas {
		w.WriteUint32(uint32(qid))
		w.WriteMapIntBool(reps)
	}

	w.WriteMapStringUint32(p.BatchesByGateway)
	w.WriteUint32(uint32(len(p.ProcessedBytesByGateway)))
	for gw, b := range p.ProcessedBytesByGateway {
		w.WriteString(gw)
		w.WriteUint64(b)
	}
	w.WriteUint32(uint32(len(p.DeliveredResultBatches)))
	for prodKey, seqs := range p.DeliveredResultBatches {
		w.WriteUint64(prodKey)
		w.WriteUint32(uint32(len(seqs)))
		for seq, v := range seqs {
			if v {
				w.WriteUint32(seq)
			}
		}
	}
}

func decodePersistedSession(r *state.Reader) PersistedSession {
	p := newPersistedSession(r.ReadString())
	p.SentBatches = r.ReadUint32()
	p.EstimatedBytes = r.ReadUint64()
	p.ProcessedBytes = r.ReadUint64()
	p.IngestionDone = r.ReadBool()
	p.Finished = r.ReadBool()
	p.Aborted = r.ReadBool()

	for range r.ReadCount() {
		qid := model.QueryID(r.ReadUint32())
		p.CompletedQueries[qid] = r.ReadBool()
	}
	for range r.ReadCount() {
		qid := model.QueryID(r.ReadUint32())
		p.EndedReplicas[qid] = r.ReadMapIntBool()
	}
	p.BatchesByGateway = r.ReadMapStringUint32()
	nBytes := r.ReadCount()
	p.ProcessedBytesByGateway = make(map[string]uint64, nBytes)
	for range nBytes {
		gw := r.ReadString()
		p.ProcessedBytesByGateway[gw] = r.ReadUint64()
	}
	nDelivered := r.ReadCount()
	p.DeliveredResultBatches = make(map[uint64]map[uint32]bool, nDelivered)
	for range nDelivered {
		prodKey := r.ReadUint64()
		nSeqs := r.ReadCount()
		seqs := make(map[uint32]bool, nSeqs)
		for range nSeqs {
			seqs[r.ReadUint32()] = true
		}
		p.DeliveredResultBatches[prodKey] = seqs
	}
	return p
}

// SerializeSessionSync encodes a PersistedSession into a RabbitMQ control message.
func SerializeSessionSync(p PersistedSession) middleware.Message {
	w := binio.NewWriter()
	encodePersistedSession(w, p)
	return middleware.Message{Body: string(w.Bytes())}
}

// DeserializeSessionSync decodes a PersistedSession from a RabbitMQ control message.
func DeserializeSessionSync(msg middleware.Message) (PersistedSession, error) {
	r := binio.NewReader([]byte(msg.Body))
	p := decodePersistedSession(r)
	return p, r.Err()
}

// ClientSession manages the state and concurrent socket access for a connected client.
type ClientSession struct {
	ID              string
	Conn            net.Conn
	Reader          *bufio.Reader
	resultsConsumer middleware.Middleware
	writeMu         sync.Mutex
	queriesMu       sync.Mutex
	state           PersistedSession
	dirtyBatches    uint32
	done            chan struct{}
	finishedCh      chan struct{}
	finishedOnce    sync.Once
	draining        bool
	inBatch         bool
	closed          atomic.Bool
}

// NewClientSession creates a new session for a connected client socket.
func NewClientSession(clientID string, conn net.Conn, r ...*bufio.Reader) *ClientSession {
	var reader *bufio.Reader
	if len(r) > 0 && r[0] != nil {
		reader = r[0]
	} else if conn != nil {
		reader = bufio.NewReaderSize(conn, 128*1024)
	}
	return &ClientSession{
		ID:         clientID,
		Conn:       conn,
		Reader:     reader,
		state:      newPersistedSession(clientID),
		done:       make(chan struct{}),
		finishedCh: make(chan struct{}),
	}
}

// WriteSafe executes a thread-safe write to the client's TCP socket.
func (s *ClientSession) WriteSafe(writeFn func(w io.Writer) error) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	return writeFn(s.Conn)
}

// SentBatches returns the number of article batches published for this client so far.
func (s *ClientSession) SentBatches() uint32 {
	s.queriesMu.Lock()
	defer s.queriesMu.Unlock()
	return s.state.SentBatches
}

// EnsureSentBatchesAtLeast updates SentBatches if n exceeds the current count.
func (s *ClientSession) EnsureSentBatchesAtLeast(n uint32) {
	s.queriesMu.Lock()
	defer s.queriesMu.Unlock()
	if n > s.state.SentBatches {
		s.state.SentBatches = n
	}
}

// RecordBatchSent increments the count of published article batches, adds batchBytes
// to ProcessedBytes, and reports whether a periodic state sync should be flushed.
func (s *ClientSession) RecordBatchSent(batchBytes ...uint64) (total uint32, shouldSync bool) {
	return s.RecordBatchSentBy("", batchBytes...)
}

// RecordBatchSentBy increments this gateway replica's entry in the session's per-gateway
// G-Counter (BatchesByGateway[gatewayID]) and updates total SentBatches and ProcessedBytes.
func (s *ClientSession) RecordBatchSentBy(gatewayID string, batchBytes ...uint64) (total uint32, shouldSync bool) {
	if gatewayID == "" {
		gatewayID = "_default"
	}
	s.queriesMu.Lock()
	defer s.queriesMu.Unlock()

	if s.state.BatchesByGateway == nil {
		s.state.BatchesByGateway = make(map[string]uint32)
	}
	s.state.BatchesByGateway[gatewayID]++
	var sumBatches uint32
	for _, c := range s.state.BatchesByGateway {
		sumBatches += c
	}
	s.state.SentBatches++
	if sumBatches > s.state.SentBatches {
		s.state.SentBatches = sumBatches
	}

	if len(batchBytes) > 0 && batchBytes[0] > 0 {
		if s.state.ProcessedBytesByGateway == nil {
			s.state.ProcessedBytesByGateway = make(map[string]uint64)
		}
		s.state.ProcessedBytesByGateway[gatewayID] += batchBytes[0]
		var sumBytes uint64
		for _, b := range s.state.ProcessedBytesByGateway {
			sumBytes += b
		}
		s.state.ProcessedBytes += batchBytes[0]
		if sumBytes > s.state.ProcessedBytes {
			s.state.ProcessedBytes = sumBytes
		}
	}

	s.dirtyBatches++
	if s.dirtyBatches >= sessionFlushEvery {
		s.dirtyBatches = 0
		return s.state.SentBatches, true
	}
	return s.state.SentBatches, false
}

// RemainingBytes returns the estimated remaining ingestion volume in bytes for this session.
func (s *ClientSession) RemainingBytes() uint64 {
	s.queriesMu.Lock()
	defer s.queriesMu.Unlock()
	if s.state.IngestionDone || s.state.Finished {
		return 0
	}
	if s.state.EstimatedBytes > s.state.ProcessedBytes {
		return s.state.EstimatedBytes - s.state.ProcessedBytes
	}
	if s.state.EstimatedBytes > 0 {
		return 1
	}
	return 0
}

// MarkIngestionDone marks that all article batches and the pipeline EOF were sent.
func (s *ClientSession) MarkIngestionDone() {
	s.queriesMu.Lock()
	defer s.queriesMu.Unlock()
	s.state.IngestionDone = true
	s.dirtyBatches = 0
}

// IsIngestionDone reports whether the client already completed ingestion.
func (s *ClientSession) IsIngestionDone() bool {
	s.queriesMu.Lock()
	defer s.queriesMu.Unlock()
	return s.state.IngestionDone
}

// AllQueriesCompleted reports whether all 5 queries have already completed for this session.
func (s *ClientSession) AllQueriesCompleted() bool {
	s.queriesMu.Lock()
	defer s.queriesMu.Unlock()
	return s.state.Finished || len(s.state.CompletedQueries) >= 5
}

func resultBatchKey(qid model.QueryID, producerID int) uint64 {
	return (uint64(uint32(qid)) << 32) | uint64(uint32(producerID))
}

// IsResultBatchDelivered reports whether (qid, producerID, seqNum) has already
// been written to the client socket and persisted/replicated.
func (s *ClientSession) IsResultBatchDelivered(qid model.QueryID, producerID int, seqNum uint32) bool {
	if seqNum == 0 {
		return false
	}
	key := resultBatchKey(qid, producerID)
	s.queriesMu.Lock()
	defer s.queriesMu.Unlock()
	return s.state.DeliveredResultBatches[key][seqNum]
}

// MarkResultBatchDelivered records that (qid, producerID, seqNum) has been delivered
// to the client socket so duplicate redeliveries across gateways are skipped.
func (s *ClientSession) MarkResultBatchDelivered(qid model.QueryID, producerID int, seqNum uint32) {
	if seqNum == 0 {
		return
	}
	key := resultBatchKey(qid, producerID)
	s.queriesMu.Lock()
	defer s.queriesMu.Unlock()
	if s.state.DeliveredResultBatches == nil {
		s.state.DeliveredResultBatches = make(map[uint64]map[uint32]bool)
	}
	if s.state.DeliveredResultBatches[key] == nil {
		s.state.DeliveredResultBatches[key] = make(map[uint32]bool)
	}
	s.state.DeliveredResultBatches[key][seqNum] = true
}

// BeginBatch marks that an ingestion message is actively being read/processed so
// a graceful shutdown waits for its ACK before interrupting the connection.
func (s *ClientSession) BeginBatch() bool {
	s.queriesMu.Lock()
	defer s.queriesMu.Unlock()
	if s.draining || s.closed.Load() {
		return false
	}
	s.inBatch = true
	return true
}

// EndBatch marks the completion of the current ingestion message and, if a graceful
// drain was requested while the batch was in flight, unblocks the next read.
func (s *ClientSession) EndBatch() {
	s.queriesMu.Lock()
	s.inBatch = false
	draining := s.draining
	conn := s.Conn
	s.queriesMu.Unlock()

	if draining && conn != nil {
		_ = conn.SetReadDeadline(time.Now())
	}
}

// IsDraining reports whether graceful shutdown has been initiated for this session.
func (s *ClientSession) IsDraining() bool {
	s.queriesMu.Lock()
	defer s.queriesMu.Unlock()
	return s.draining
}

// StartDrain initiates a clean exit at the next batch boundary: if no batch is
// currently in flight, it immediately unblocks any pending socket read and stops
// the results consumer without deleting the client's results queue.
func (s *ClientSession) StartDrain() {
	s.queriesMu.Lock()
	s.draining = true
	inBatch := s.inBatch
	conn := s.Conn
	s.queriesMu.Unlock()

	if !inBatch && conn != nil {
		_ = conn.SetReadDeadline(time.Now())
	}
	s.writeMu.Lock()
	c := s.resultsConsumer
	s.writeMu.Unlock()
	if c != nil {
		_ = c.StopConsuming()
	}
}

// CheckReplicaEnd evaluates the effect of replicaID ending for qid without mutating
// state yet, so the caller can first deliver EndOfQuery/EndOfClient over the socket
// and only commit if the socket write succeeds.
func (s *ClientSession) CheckReplicaEnd(qid model.QueryID, replicaID, total int) (alreadyCompleted, queryDone, allDone bool) {
	s.queriesMu.Lock()
	defer s.queriesMu.Unlock()

	if s.state.CompletedQueries[qid] {
		return true, false, len(s.state.CompletedQueries) >= 5
	}
	endedCount := len(s.state.EndedReplicas[qid])
	if s.state.EndedReplicas[qid] == nil || !s.state.EndedReplicas[qid][replicaID] {
		endedCount++
	}
	if endedCount < total {
		return false, false, false
	}
	return false, true, len(s.state.CompletedQueries)+1 >= 5
}

// MarkReplicaEnded registers that one of the total replicas producing a query
// finished it. The query completes once every replica ended; queryDone is true
// only on that call. allDone reports if all 5 queries are done.
func (s *ClientSession) MarkReplicaEnded(qid model.QueryID, replicaID, total int) (queryDone, allDone bool) {
	s.queriesMu.Lock()
	defer s.queriesMu.Unlock()

	if s.state.CompletedQueries[qid] {
		return false, len(s.state.CompletedQueries) >= 5
	}
	if s.state.EndedReplicas[qid] == nil {
		s.state.EndedReplicas[qid] = make(map[int]bool)
	}
	s.state.EndedReplicas[qid][replicaID] = true
	if len(s.state.EndedReplicas[qid]) < total {
		return false, false
	}

	s.state.CompletedQueries[qid] = true
	if len(s.state.CompletedQueries) >= 5 {
		s.state.Finished = true
	}
	return true, s.state.Finished
}

// Snapshot returns a deep copy of the session's persistent state.
func (s *ClientSession) Snapshot() PersistedSession {
	s.queriesMu.Lock()
	defer s.queriesMu.Unlock()
	return s.state.Clone()
}

// CompletedCount returns the number of queries that have completed for this client.
func (s *ClientSession) CompletedCount() int {
	s.queriesMu.Lock()
	defer s.queriesMu.Unlock()
	return len(s.state.CompletedQueries)
}

// SetResultsConsumer attaches the per-client RabbitMQ results consumer to this session.
func (s *ClientSession) SetResultsConsumer(c middleware.Middleware) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	s.resultsConsumer = c
}

// DeleteResultsQueue stops consuming and deletes the per-client results queue in RabbitMQ
// once all 5 queries have been delivered to the client.
func (s *ClientSession) DeleteResultsQueue() {
	s.writeMu.Lock()
	c := s.resultsConsumer
	s.resultsConsumer = nil
	s.writeMu.Unlock()

	if c != nil {
		_ = c.StopConsuming()
		_ = c.Delete()
		_ = c.Close()
	}
}

// Close closes the client's TCP socket and stops its results consumer.
// If all queries have already completed, it also deletes the per-client results
// queue so a concurrent client disconnect cannot leave an orphaned queue behind;
// otherwise the queue is preserved for reconnection or failover.
func (s *ClientSession) Close() error {
	s.writeMu.Lock()
	if s.closed.Swap(true) {
		s.writeMu.Unlock()
		return nil
	}
	c := s.resultsConsumer
	s.resultsConsumer = nil
	conn := s.Conn
	close(s.done)
	s.writeMu.Unlock()

	if c != nil {
		_ = c.StopConsuming()
		if s.AllQueriesCompleted() {
			_ = c.Delete()
		}
		_ = c.Close()
	}
	if conn != nil {
		return conn.Close()
	}
	return nil
}

// Done returns a channel that is closed when the session is closed.
func (s *ClientSession) Done() <-chan struct{} {
	return s.done
}

// NotifyRemoteFinished signals that a peer gateway reported this client as finished.
func (s *ClientSession) NotifyRemoteFinished() {
	s.finishedOnce.Do(func() {
		close(s.finishedCh)
	})
}

// RemoteFinished returns a channel closed when a peer gateway reports this client finished.
func (s *ClientSession) RemoteFinished() <-chan struct{} {
	return s.finishedCh
}
